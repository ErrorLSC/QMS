using System.Globalization;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.Fcl;
using QMS.Core.Freight;
using QMS.Core.Route;

namespace QMS.Core.Network;

/// <summary>
/// A row of PLANNED_TRANSFERS: what a warehouse is to be sent of an item in a week, due in the week <paramref name="DueWeek"/>
/// after the as-of's (0: now) and sent in <paramref name="ShipWeek"/>, earlier where it shares a truck. <paramref name="Carrier"/>:
/// <see cref="Transfers.TruckOnly"/> (long goods, what a truck has to go for), <see cref="Transfers.OnTruck"/> (it goes
/// along), <see cref="Transfers.Parcel"/>, or <see cref="Transfers.TooLong"/>, counted to the longest truck though its bed is shorter. The week's trucks (how many, and which: "10 t + 2 t"), what they can carry, and the
/// kilograms, litres and freight are all the warehouse is sent that week, the same in each of its lines; null, as the
/// carrier, beyond the weeks the trucks are planned for. <paramref name="LengthM"/>: of long goods, where it is known.
/// </summary>
public sealed record PlannedTransfer(
    string ITEMNUM, string FromWarehouse, string ToWarehouse, long DueWeek, long ShipWeek, DateOnly ShipWeekStart, long Quantity, double Kg, double Litres,
    long? WeekTrucks, double? WeekKg, double? WeekLitres, double? WeekFreight, DateOnly CalcDate,
    string? Carrier = null, double? LengthM = null, string? Trucks = null, double? TrucksKg = null, double? TrucksLitres = null);

/// <summary>
/// A row of TRANSFER_OPEN_ORDERS: a transfer order placed and not sent yet, cargo of the trucks to <paramref name="ToWarehouse"/>
/// as the lines to be sent are (<see cref="PlannedTransfer"/>). <paramref name="State"/>: <see cref="Transfers.SendNow"/>, ordered and
/// so due now; <see cref="Transfers.Settled"/>, in the week agreed (<see cref="Decisions.LoadingAgreement"/>); <see cref="Transfers.Held"/>,
/// on no truck as agreed. The week's trucks, kilograms and freight are as in its lines'; null, with the carrier, where it is
/// held or the week is past those trucks are planned for.
/// </summary>
public sealed record OpenTransfer(
    string PONUM, string POLINE, string ITEMNUM, string FromWarehouse, string ToWarehouse, double Quantity, double Kg, double Litres, DateOnly POEntryDate,
    string State, long? ShipWeek, DateOnly? ShipWeekStart, string? Carrier, long? WeekTrucks, string? Trucks, double? WeekKg, double? WeekFreight, DateOnly CalcDate);

/// <summary>
/// The transfers between the warehouses of the network (<see cref="SupplyLane"/>): what each needs sent, week by week, and so
/// what the warehouse that sends it needs itself.
/// </summary>
/// <remarks>
/// <para>
/// Level by level, the last warehouses first (distribution requirements planning). A warehouse's need is MRP's own, projected
/// over the planning horizon as the consolidation projects its sailings (<see cref="Consolidation.Project"/>): the forecast
/// over the lane's lead time and the safety stock, less what is there and on order. What it is to be sent is demand of its
/// source in the week it is due, beside the source's own customers': known as it is planned, not guessed from past orders,
/// which come in lumps. So the past transfer orders are no demand of the source's statistics (<see cref="Storage.Sources.Lines()"/>).
/// </para>
/// <para>
/// A transfer order placed and not sent is on order at the one end and allocated at the other: it is planned no more, but it
/// is cargo of the trucks (TRANSFER_OPEN_ORDERS), now, as it is due, or in the week agreed, or on none where it is held.
/// </para>
/// <para>
/// The trucks of the coming <see cref="TruckWeeks"/> weeks are <see cref="TruckPlans"/>'s. Long goods (those that never fly,
/// <see cref="Cargo"/>) are too long for parcels: a truck whose bed takes them goes for them, and what else it has room for
/// rides along for nothing. What is due later leaves up to <see cref="MostEarly"/> weeks earlier where a truck goes, at the
/// cost of holding it. No more: what lies at the source can still go to anyone, what lies at a branch is sold there or not at
/// all. A truck to fill makes no demand: the source needs the goods in the week they are due, and sends them earlier if it has them.
/// </para>
/// </remarks>
public static class Transfers
{
    public const string Name = "PLANNED_TRANSFERS";

    public static readonly string[] Key = ["ITEMNUM", "ToWarehouse", "DueWeek"];

    public const string TruckOnly = "Truck only", OnTruck = "Truck", Parcel = "Parcel", TooLong = "Too long";

    /// <summary>The transfer orders placed and not sent: TRANSFER_OPEN_ORDERS (<see cref="OpenTransfer"/>).</summary>
    public const string OpenName = "TRANSFER_OPEN_ORDERS";

    public static readonly string[] OpenKey = ["PONUM", "POLINE"];

    /// <summary>The states of a transfer order placed: to send now, in the week agreed, held.</summary>
    public const string SendNow = "Send now", Settled = "Settled", Held = "Held";

    /// <summary>The weeks trucks are planned for: what is due later is sent when it is due.</summary>
    public const int TruckWeeks = 8;

    /// <summary>The weeks a transfer may leave before it is due.</summary>
    public const int MostEarly = 2;

    /// <summary>The transfers, those to send now as orders of the warehouses they go to, and the transfer orders placed and not sent.</summary>
    public sealed record Result(IReadOnlyList<PlannedTransfer> Lines, IReadOnlyList<SmartOrder> Orders, IReadOnlyList<OpenTransfer>? Open = null);

    /// <summary>The transfer orders placed and not sent of the network: open at the warehouse sent to, from its source's internal vendor.</summary>
    public static List<OpenLine> Placed(IReadOnlyList<SupplyLane> network, IEnumerable<OpenLine> open)
    {
        HashSet<(string, string)> lanes = [.. network.Select(l => (l.VendorCode, l.ToWarehouse))];
        return [.. open.Where(o => o.RemainingQty > 0 && o.InTransitQty == 0 && lanes.Contains((o.VendorCode, o.Warehouse)))];
    }

    private sealed record Described(string ITEMNUM, string? IDESC);

    private sealed record Arriving(string ITEMNUM, string Warehouse, int Week, double Quantity);

    /// <summary>The lane an item comes to a warehouse by: that from the warehouse that keeps it.</summary>
    /// <exception cref="InvalidOperationException">Two that supply a warehouse keep the same item.</exception>
    public static Dictionary<(string ITEMNUM, string Warehouse), SupplyLane> Laned(IReadOnlyList<SupplyLane> network, IQueryable<WarehouseItem> items)
    {
        HashSet<(string, string)> kept = [.. items.Select(i => new ItemPlace(i.ITEMNUM, i.Warehouse)).ToList().Select(i => (i.ITEMNUM, i.Warehouse))];
        ILookup<(string, string), SupplyLane> lanes = (from l in network from k in kept where k.Item2 == l.ToWarehouse && kept.Contains((k.Item1, l.FromWarehouse)) select (Key: k, Lane: l)).ToLookup(x => x.Key, x => x.Lane);
        if (lanes.FirstOrDefault(g => g.Count() > 1) is { } twice)
            throw new InvalidOperationException($"{SupplyLanes.Table}: item {twice.Key.Item1} at warehouse {twice.Key.Item2} is supplied from {string.Join(" and ", twice.Select(l => l.FromWarehouse))}: one source an item.");
        return lanes.ToDictionary(g => g.Key, g => g.Single());
    }

    /// <summary>
    /// The trucks to charter to a warehouse: the planners' tariffs' from any warehouse to it; where they have none, the common
    /// sizes at estimated prices, and the lane is shown as without a tariff (<see cref="Freight.FreightUse"/>).
    /// </summary>
    public static IReadOnlyList<TruckType> TrucksTo(string warehouse, FreightBook? freight) =>
        freight?.UnitsOf(FreightModes.Truck, new(FreightNode.Warehouse, FreightNode.Any), new(FreightNode.Warehouse, warehouse)) is { Count: > 0 } units
            ? [.. units.Select(u => new TruckType(u.Unit, u.Kg, u.Litres, u.LengthM ?? 0, u.Price))]
            : TruckType.Common;

    /// <summary>
    /// What a parcel by a lane costs, as the freight tariffs say; where they say nothing, nothing is known of it: such parcels
    /// are costed at nothing, and the lane is shown as without a tariff (<see cref="Freight.FreightUse"/>).
    /// </summary>
    public static ParcelRate Parcels(SupplyLane lane, FreightBook? freight) =>
        freight?.Rate(FreightModes.Courier, new(FreightNode.Warehouse, lane.FromWarehouse), new(FreightNode.Warehouse, lane.ToWarehouse)) is FreightRate rate
            ? new(rate.Base, rate.PerTon)
            : new(0, 0);

    /// <param name="net">The demand of every warehouse's own customers.</param>
    /// <param name="laned">The items that come by a lane (<see cref="Laned"/>).</param>
    /// <param name="freight">The freight tariffs of the day: the trucks to each warehouse and the lanes' parcels (<see cref="TrucksTo"/>, <see cref="Parcels"/>).</param>
    /// <param name="placed">The transfer orders placed and not sent (<see cref="Placed"/>), which load the trucks too.</param>
    /// <param name="agreed">The loadings agreed of PO lines: of a transfer order, the week it goes in, or that it is held.</param>
    public static Result Of(
        IReadOnlyList<SupplyLane> network, Dictionary<(string ITEMNUM, string Warehouse), SupplyLane> laned, MrpData data, NetForecast net, DateOnly asOf, MrpParams? mrp, int horizon,
        Holding? holding = null, FreightBook? freight = null, IReadOnlyList<OpenLine>? placed = null, IReadOnlyList<Decisions.LoadingAgreement>? agreed = null)
    {
        DateOnly monday = WeeklyDemand.MondayOf(asOf);
        // Agreed for a week not past, or held; one whose week has passed with the order not sent counts no more.
        Dictionary<(string, string), DateOnly?> settled = (agreed ?? []).Where(a => a.ShipWeekStart is not DateOnly w || w >= monday).ToDictionary(a => (a.PONUM, a.POLINE), a => a.ShipWeekStart);
        List<OpenTransfer> open = [];
        Dictionary<string, double?> lengths = data.Goods!.Select(g => new Described(g.ITEMNUM, g.IDESC)).ToList().DistinctBy(g => g.ITEMNUM).ToDictionary(g => g.ITEMNUM, g => Cargo.LengthOf(g.IDESC));
        Dictionary<string, ItemCargo> goods = Cargo.Of(data.Goods!, data.Cargo ?? CargoRules.None).ToList().ToDictionary(g => g.ITEMNUM);
        ILookup<(string, string), (int Week, double Quantity)> coming = (
            from e in data.Etas
            group e.InTransitQty by new { e.ITEMNUM, e.Warehouse, Week = e.ETA_Date < monday ? 0 : (e.ETA_Date.DayNumber - monday.DayNumber) / 7 } into g
            select new Arriving(g.Key.ITEMNUM, g.Key.Warehouse, g.Key.Week, g.Sum())).ToList().ToLookup(e => (e.ITEMNUM, e.Warehouse), e => (e.Week, e.Quantity));
        List<DemandClass> classes = data.Classes.ToList();

        List<PlannedTransfer> all = [];
        List<SmartOrder> orders = [];
        foreach (IReadOnlyList<SupplyLane> level in SupplyLanes.Levels(network))
        {
            HashSet<string> to = [.. level.Select(l => l.ToWarehouse)];
            List<DemandClass> here = [.. classes.Where(c => to.Contains(c.Warehouse) && laned.ContainsKey((c.ITEMNUM, c.Warehouse)))];
            if (here.Count == 0) continue;
            // What the warehouses of the levels before are sent is demand of these.
            using DataFrame planned = net.With(all).Planned.ToDataFrame();
            Dictionary<(string, string), long> days = SmartMrp.PlannedLeads(here.Select(c => new ItemPlace(c.ITEMNUM, c.Warehouse)).AsPolarsQueryable(), SmartMrp.Masters(data)).ToList()
                .Where(l => l.LeadDays != null).ToDictionary(l => (l.ITEMNUM, l.Warehouse), l => l.LeadDays!.Value);
            IQueryable<OrderLead> leads = days.Select(l => new OrderLead(l.Key.Item1, l.Key.Item2, l.Value, RouteSimulation.WeeksOf(l.Value), laned[l.Key].TransportMode)).AsPolarsQueryable();
            List<MrpOrder> needs = Mrp.Orders(
                data.Lines, data.Replacements, here.AsPolarsQueryable(), planned.AsQueryable<ForecastWeek>(), data.Safeties, data.Descriptions, data.Orderings, data.Stock, leads,
                SmartMrp.Algorithm, asOf, mrp).ToList();
            ILookup<ItemPlace, double> weeks = DemandForecast.ByItem(planned.AsQueryable<ForecastWeek>());

            foreach (IGrouping<string, SupplyLane> lanes in level.GroupBy(l => l.ToWarehouse))
            {
                // What comes from each of its sources shares the trucks: their goods are loaded together.
                SupplyLane[] sources = [.. lanes];
                IReadOnlyList<TruckType> trucksTo = TrucksTo(lanes.Key, freight);
                double longest = trucksTo.Max(t => t.LengthM);
                List<MrpOrder> items = [.. needs.Where(n => n.Warehouse == lanes.Key).OrderBy(n => n.ITEMNUM, StringComparer.Ordinal)];
                var lines = (
                    from n in items
                    let forecast = weeks[new ItemPlace(n.ITEMNUM, n.Warehouse)].ToArray()
                    from o in Consolidation.Project(n.AvailableStock + n.InTransitStock, n.FinalSafetyStock, forecast, RouteSimulation.WeeksOf(n.WLEAD), n.MOQ, horizon, n.RecommendedQty, mrp: mrp)
                    let cargo = goods.GetValueOrDefault(n.ITEMNUM)
                    let length = cargo?.SeaOnly == true ? lengths.GetValueOrDefault(n.ITEMNUM) : null
                    select (Item: n, Due: o.Due, Quantity: o.Quantity, Length: length, Cargo: new TruckCargo(
                        o.Quantity * (cargo?.GrossKg ?? 0), o.Quantity * (cargo?.Litres ?? 0), o.Quantity * (cargo?.Cost ?? 0), o.Due, Array.IndexOf(sources, laned[(n.ITEMNUM, n.Warehouse)]),
                        cargo?.SeaOnly == true, length))).ToList();
                int trucks = Math.Min(TruckWeeks, horizon);
                var near = lines.Where(l => l.Due < trucks).ToList();
                // The orders placed to it: due now, or in the week agreed; held, on no truck.
                var placedHere = (
                    from o in placed ?? []
                    where o.Warehouse == lanes.Key && Array.FindIndex(sources, s => s.VendorCode == o.VendorCode) >= 0
                    let source = Array.FindIndex(sources, s => s.VendorCode == o.VendorCode)
                    let held = settled.TryGetValue((o.PONUM, o.POLINE), out DateOnly? w) && w == null
                    let week = settled.GetValueOrDefault((o.PONUM, o.POLINE)) is DateOnly start ? Consolidation.WeekOf(start, asOf) : 0
                    let cargo = goods.GetValueOrDefault(o.ITEMNUM)
                    let length = cargo?.SeaOnly == true ? lengths.GetValueOrDefault(o.ITEMNUM) : null
                    orderby o.PONUM, o.POLINE
                    select (Order: o, Source: source, Held: held, Week: week, State: held ? Held : settled.ContainsKey((o.PONUM, o.POLINE)) ? Settled : SendNow, Length: length,
                        Cargo: new TruckCargo(o.RemainingQty * (cargo?.GrossKg ?? 0), o.RemainingQty * (cargo?.Litres ?? 0), o.RemainingQty * (cargo?.Cost ?? 0), week, source,
                            cargo?.SeaOnly == true, length, week))).ToList();
                var loaded = placedHere.Where(o => !o.Held && o.Week < trucks).ToList();
                TruckPlan plan = TruckPlans.Solve([.. near.Select(l => l.Cargo), .. loaded.Select(o => o.Cargo)], trucks, [.. sources.Select(l => Parcels(l, freight))], trucksTo,
                    (holding ?? new()) with { MaxEarlyWeeks = MostEarly });
                Dictionary<int, TruckWeek> sent = plan.Weeks.ToDictionary(w => w.Week);
                for (int i = 0; i < placedHere.Count; i++)
                {
                    var o = placedHere[i];
                    int at = loaded.IndexOf(o);
                    (int Week, bool OnTruck)? way = at < 0 ? null : plan.Lines[near.Count + at];
                    TruckWeek? week = way is { } x ? sent[x.Week] : null;
                    string? carrier = way is not { } y ? null : o.Cargo.Long ? o.Length > longest ? TooLong : TruckOnly : y.OnTruck ? OnTruck : Parcel;
                    long? ship = way?.Week ?? (o.Held ? null : o.Week);
                    open.Add(new(o.Order.PONUM, o.Order.POLINE, o.Order.ITEMNUM, sources[o.Source].FromWarehouse, lanes.Key, o.Order.RemainingQty, o.Cargo.Kg, o.Cargo.Litres, o.Order.POEntryDate,
                        o.State, ship, ship is long s ? monday.AddDays(7 * (int)s) : null, carrier, week?.Trucks.Count, week == null ? null : Named(week.Trucks), week?.Kg, week?.Freight, asOf));
                }
                PlannedTransfer Row(MrpOrder n, int due, int ship, long quantity, TruckCargo cargo, double? length, string? carrier)
                {
                    TruckWeek? week = carrier == null ? null : sent[ship];
                    return new(n.ITEMNUM, sources[cargo.Source].FromWarehouse, lanes.Key, due, ship, monday.AddDays(7 * ship), quantity, cargo.Kg, cargo.Litres, week?.Trucks.Count, week?.Kg, week?.Litres, week?.Freight, asOf,
                        carrier, length, week == null ? null : Named(week.Trucks), week?.Trucks.Sum(t => t.Kg), week?.Trucks.Sum(t => t.Litres));
                }
                List<(MrpOrder Item, PlannedTransfer Line)> rows =
                [
                    .. near.Select((l, i) => (l.Item, Row(l.Item, l.Due, plan.Lines[i].Week, l.Quantity, l.Cargo, l.Length, l.Cargo.Long ? l.Length > longest ? TooLong : TruckOnly : plan.Lines[i].OnTruck ? OnTruck : Parcel))),
                    .. lines.Where(l => l.Due >= trucks).Select(l => (l.Item, Row(l.Item, l.Due, l.Due, l.Quantity, l.Cargo, l.Length, null))),
                ];
                all.AddRange(rows.Select(r => r.Line));
                orders.AddRange(rows.Where(r => r.Line.ShipWeek == 0).GroupBy(r => r.Item.ITEMNUM).Select(g =>
                {
                    MrpOrder n = g.First().Item;
                    SupplyLane lane = laned[(n.ITEMNUM, n.Warehouse)];
                    DateOnly arrives = asOf.AddDays((int)n.WLEAD);
                    DateOnly? need = Needed(n, weeks[new ItemPlace(n.ITEMNUM, n.Warehouse)].ToArray(), coming[(n.ITEMNUM, n.Warehouse)], horizon) is int w ? monday.AddDays(7 * w) : null;
                    return new SmartOrder(
                        n.ITEMNUM, n.Warehouse, lane.VendorCode, lane.TransportMode, SmartMrp.Transfer, g.Sum(r => r.Line.Quantity), n.WLEAD, arrives, need,
                        need == null || arrives < need.Value.AddDays(7) ? "Y" : "N", null, n.RecommendedQty > 0 ? n.OrderReason : "Fills the truck", n.DemandType, n.ActivityLevel, n.AvailableStock,
                        n.InTransitStock, n.FinalSafetyStock, n.Forecast_within_LT, n.NetRequirement, n.MOQ, n.ITEMDESC, n.CXPPLC, asOf, $"transferred from warehouse {lane.FromWarehouse}");
                }));
            }
        }
        return new([.. all.OrderBy(t => t.ToWarehouse, StringComparer.Ordinal).ThenBy(t => t.ShipWeek).ThenBy(t => t.ITEMNUM, StringComparer.Ordinal).ThenBy(t => t.DueWeek)],
            [.. orders.OrderBy(o => o.Warehouse, StringComparer.Ordinal).ThenBy(o => o.ITEMNUM, StringComparer.Ordinal)],
            [.. open.OrderBy(o => o.ToWarehouse, StringComparer.Ordinal).ThenBy(o => o.PONUM, StringComparer.Ordinal).ThenBy(o => o.POLINE, StringComparer.Ordinal)]);
    }

    /// <summary>The trucks of a week by name, the largest first: "10 t + 2 × 4 t"; none: "".</summary>
    private static string Named(IReadOnlyList<TruckType> trucks) =>
        string.Join(" + ", trucks.GroupBy(t => t).OrderByDescending(g => g.Key.Kg).Select(g => g.Count() == 1 ? g.Key.Name : $"{g.Count().ToString(CultureInfo.InvariantCulture)} × {g.Key.Name}"));

    /// <summary>The first week the stock falls below the safety stock, what is on order coming and the forecast going; null: none.</summary>
    private static int? Needed(MrpOrder item, double[] forecast, IEnumerable<(int Week, double Quantity)> coming, int horizon)
    {
        ILookup<int, double> arrives = coming.ToLookup(c => c.Week, c => c.Quantity);
        double stock = item.AvailableStock;
        for (int w = 0; w <= horizon; w++)
        {
            stock += arrives[w].Sum() - (w >= 1 && w <= forecast.Length ? forecast[w - 1] : 0);
            if (stock < item.FinalSafetyStock) return w;
        }
        return null;
    }
}
