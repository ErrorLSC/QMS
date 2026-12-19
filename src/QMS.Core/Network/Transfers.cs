using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.Fcl;
using QMS.Core.Route;

namespace QMS.Core.Network;

/// <summary>
/// A row of PLANNED_TRANSFERS: what a warehouse is to be sent of an item in a week, due in the week <paramref name="DueWeek"/>
/// after the as-of's (0: now) and sent in <paramref name="ShipWeek"/>, earlier where it shares a truck. The week's trucks (0:
/// parcels), kilograms, litres and freight are all the lane sends that week, the same in each of its lines; null beyond the
/// weeks the trucks are planned for.
/// </summary>
public sealed record PlannedTransfer(
    string ITEMNUM, string FromWarehouse, string ToWarehouse, long DueWeek, long ShipWeek, DateOnly ShipWeekStart, long Quantity, double Kg, double Litres,
    long? WeekTrucks, double? WeekKg, double? WeekLitres, double? WeekFreight, DateOnly CalcDate);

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
/// The trucks of the coming <see cref="TruckWeeks"/> weeks are the containers' model (<see cref="LotSizing"/>): a parcel is an
/// LCL shipment, a truck a box; what is due later leaves up to <see cref="MostEarly"/> weeks earlier where it fills one, at the
/// cost of holding it. No more: what lies at the source can still go to anyone, what lies at a branch is sold there or not at
/// all. A truck to fill makes no demand: the source needs the goods in the week they are due, and sends them earlier if it has them.
/// </para>
/// </remarks>
public static class Transfers
{
    public const string Name = "PLANNED_TRANSFERS";

    public static readonly string[] Key = ["ITEMNUM", "ToWarehouse", "DueWeek"];

    /// <summary>The weeks trucks are planned for: what is due later is sent when it is due.</summary>
    public const int TruckWeeks = 8;

    /// <summary>The weeks a transfer may leave before it is due.</summary>
    public const int MostEarly = 2;

    /// <summary>The transfers, and those to send now as orders of the warehouses they go to.</summary>
    public sealed record Result(IReadOnlyList<PlannedTransfer> Lines, IReadOnlyList<SmartOrder> Orders);

    private sealed record Arriving(string ITEMNUM, string Warehouse, int Week, double Quantity);

    /// <summary>Whether an item comes to a warehouse by its lane: where the warehouse it comes from keeps the item.</summary>
    public static HashSet<(string ITEMNUM, string Warehouse)> Laned(IReadOnlyList<SupplyLane> network, IQueryable<WarehouseItem> items)
    {
        HashSet<(string, string)> kept = [.. items.Select(i => new ItemPlace(i.ITEMNUM, i.Warehouse)).ToList().Select(i => (i.ITEMNUM, i.Warehouse))];
        return [.. from l in network from k in kept where k.Item2 == l.ToWarehouse && kept.Contains((k.Item1, l.FromWarehouse)) select k];
    }

    /// <param name="net">The demand of every warehouse's own customers.</param>
    /// <param name="laned">The items that come by a lane (<see cref="Laned"/>).</param>
    public static Result Of(
        IReadOnlyList<SupplyLane> network, HashSet<(string ITEMNUM, string Warehouse)> laned, MrpData data, NetForecast net, DateOnly asOf, MrpParams? mrp, int horizon, Holding? holding = null)
    {
        DateOnly monday = WeeklyDemand.MondayOf(asOf);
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
            Dictionary<string, SupplyLane> to = level.ToDictionary(l => l.ToWarehouse);
            List<DemandClass> here = [.. classes.Where(c => to.ContainsKey(c.Warehouse) && laned.Contains((c.ITEMNUM, c.Warehouse)))];
            if (here.Count == 0) continue;
            // What the warehouses of the levels before are sent is demand of these.
            using DataFrame planned = net.With(all).Planned.ToDataFrame();
            Dictionary<(string, string), long> days = SmartMrp.PlannedLeads(here.Select(c => new ItemPlace(c.ITEMNUM, c.Warehouse)).AsPolarsQueryable(), SmartMrp.Masters(data)).ToList()
                .Where(l => l.LeadDays != null).ToDictionary(l => (l.ITEMNUM, l.Warehouse), l => l.LeadDays!.Value);
            IQueryable<OrderLead> leads = days.Select(l => new OrderLead(l.Key.Item1, l.Key.Item2, l.Value, RouteSimulation.WeeksOf(l.Value), to[l.Key.Item2].TransportMode)).AsPolarsQueryable();
            List<MrpOrder> needs = Mrp.Orders(
                data.Lines, data.Replacements, here.AsPolarsQueryable(), planned.AsQueryable<ForecastWeek>(), data.Safeties, data.Descriptions, data.Orderings, data.Stock, leads,
                SmartMrp.Algorithm, asOf, mrp).ToList();
            ILookup<ItemPlace, double> weeks = DemandForecast.ByItem(planned.AsQueryable<ForecastWeek>());

            foreach (SupplyLane lane in level)
            {
                List<MrpOrder> items = [.. needs.Where(n => n.Warehouse == lane.ToWarehouse).OrderBy(n => n.ITEMNUM, StringComparer.Ordinal)];
                var lines = (
                    from n in items
                    let forecast = weeks[new ItemPlace(n.ITEMNUM, n.Warehouse)].ToArray()
                    from o in Consolidation.Project(n.AvailableStock + n.InTransitStock, n.FinalSafetyStock, forecast, RouteSimulation.WeeksOf(n.WLEAD), n.MOQ, horizon, n.RecommendedQty, mrp: mrp)
                    let cargo = goods.GetValueOrDefault(n.ITEMNUM)
                    select (Item: n, o.Due, o.Quantity, Kg: o.Quantity * (cargo?.GrossKg ?? 0), Litres: o.Quantity * (cargo?.Litres ?? 0), Value: o.Quantity * (cargo?.Cost ?? 0))).ToList();
                int trucks = Math.Min(TruckWeeks, horizon);
                var near = lines.Where(l => l.Due < trucks).ToList();
                LotPlan plan = LotSizing.SolveByDue([.. near.Select((l, i) => new CargoLine($"{i}", l.Kg, l.Litres, l.Value, l.Due))], trucks, lane.Charges, (holding ?? new()) with { MaxEarlyWeeks = MostEarly }, seconds: 30);
                Dictionary<int, ShipWeek> sent = plan.Weeks.ToDictionary(w => w.Week);
                PlannedTransfer Row(MrpOrder n, int due, int ship, long quantity, double kg, double litres)
                {
                    ShipWeek? week = due < trucks ? sent.GetValueOrDefault(ship) : null;
                    return new(n.ITEMNUM, lane.FromWarehouse, lane.ToWarehouse, due, ship, monday.AddDays(7 * ship), quantity, kg, litres, week?.Boxes, week?.Kg, week?.Litres, week?.Freight, asOf);
                }
                List<(MrpOrder Item, PlannedTransfer Line)> rows =
                [
                    .. near.Select((l, i) => (l.Item, Row(l.Item, l.Due, plan.LineWeeks[i], l.Quantity, l.Kg, l.Litres))),
                    .. lines.Where(l => l.Due >= trucks).Select(l => (l.Item, Row(l.Item, l.Due, l.Due, l.Quantity, l.Kg, l.Litres))),
                ];
                all.AddRange(rows.Select(r => r.Line));
                orders.AddRange(rows.Where(r => r.Line.ShipWeek == 0).GroupBy(r => r.Item.ITEMNUM).Select(g =>
                {
                    MrpOrder n = g.First().Item;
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
