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
/// A transfer order placed and not sent is on order at the one end and allocated at the other: it is planned no more.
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

    /// <summary>The weeks trucks are planned for: what is due later is sent when it is due.</summary>
    public const int TruckWeeks = 8;

    /// <summary>The weeks a transfer may leave before it is due.</summary>
    public const int MostEarly = 2;

    /// <summary>The transfers, and those to send now as orders of the warehouses they go to.</summary>
    public sealed record Result(IReadOnlyList<PlannedTransfer> Lines, IReadOnlyList<SmartOrder> Orders);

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

    /// <summary>The trucks to charter to a warehouse: the planners' tariffs' from any warehouse to it, else <paramref name="fleet"/>.</summary>
    public static IReadOnlyList<TruckType> TrucksTo(string warehouse, IReadOnlyList<TruckType> fleet, FreightBook? freight) =>
        freight?.UnitsOf(FreightModes.Truck, new(FreightNode.Warehouse, FreightNode.Any), new(FreightNode.Warehouse, warehouse)) is { Count: > 0 } units
            ? [.. units.Select(u => new TruckType(u.Unit, u.Kg, u.Litres, u.LengthM ?? 0, u.Price))]
            : fleet;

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
    /// <param name="fleet">The trucks there are to charter; null: <see cref="TruckType.Common"/>.</param>
    /// <param name="freight">The freight tariffs of the day: a warehouse's trucks, where it has them, in the place of <paramref name="fleet"/>, and the lanes' parcels.</param>
    public static Result Of(
        IReadOnlyList<SupplyLane> network, Dictionary<(string ITEMNUM, string Warehouse), SupplyLane> laned, MrpData data, NetForecast net, DateOnly asOf, MrpParams? mrp, int horizon,
        IReadOnlyList<TruckType>? fleet = null, Holding? holding = null, FreightBook? freight = null)
    {
        DateOnly monday = WeeklyDemand.MondayOf(asOf);
        fleet ??= TruckType.Common;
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
                IReadOnlyList<TruckType> trucksTo = TrucksTo(lanes.Key, fleet, freight);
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
                TruckPlan plan = TruckPlans.Solve([.. near.Select(l => l.Cargo)], trucks, [.. sources.Select(l => Parcels(l, freight))], trucksTo, (holding ?? new()) with { MaxEarlyWeeks = MostEarly });
                Dictionary<int, TruckWeek> sent = plan.Weeks.ToDictionary(w => w.Week);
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
            [.. orders.OrderBy(o => o.Warehouse, StringComparer.Ordinal).ThenBy(o => o.ITEMNUM, StringComparer.Ordinal)]);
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
