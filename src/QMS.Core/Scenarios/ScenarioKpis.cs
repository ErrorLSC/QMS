using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.Planning;
using QMS.Core.Storage;

namespace QMS.Core.Scenarios;

/// <summary>A figure of a plan: what it measures (<paramref name="Kpi"/>), of which part, and its value.</summary>
public sealed record KpiRow(string Kpi, string Part, double Value);

/// <summary>A figure of main's plan and the scenario's side by side.</summary>
public sealed record KpiComparison(string Kpi, string Part, double Main, double Scenario)
{
    public double Change => Scenario - Main;
}

/// <summary>
/// The figures a scenario is judged by against the published plan, both of one day: what is ordered (yen at the item's
/// cost, by plan; kilograms by mode), what the consolidation ships (containers, freight), the safety stock's value, and the
/// stock projected some weeks on.
/// </summary>
/// <remarks>
/// Values are at the item's cost (IIM.ISCST), the same for both: a scenario never changes the cost. Kilograms are gross,
/// by the side's own weights (a scenario may change them). The projected stock adds the planned orders by their arrival to what
/// INVENTORY_PLAN holds (the open POs' ETAs in, the forecast out): the inventory plan alone leaves them out, and then would
/// not show what a scenario's orders do.
/// </remarks>
public static class ScenarioKpis
{
    public const string ForecastValue = "Forecast value, 4 weeks", OrderValue = "Order value", OrderKg = "Order kg", Containers = "Containers", Freight = "Freight", SafetyValue = "Safety stock value",
        ProjectedValue = "Projected stock value", All = "all", Now = "now", Horizon = "horizon";

    /// <summary>The weeks on at whose end the stock is projected: the end of the plan calendar's 4th and 8th week.</summary>
    public static readonly IReadOnlyList<int> Weeks = [4, 8];

    private sealed record OrderLine(string ITEMNUM, string Warehouse, string TransportMode, string Plan, long OrderQty, DateOnly ArrivalDate);

    private sealed record Shipped(string VendorCode, long ShipWeek, long? WeekContainers, double? WeekFreight, long OrderWeek);

    private sealed record Loaded(string VendorCode, long? ShipWeek, long? WeekContainers, double? WeekFreight);

    private sealed record Foreseen(string ITEMNUM, double Forecast_monthly);

    private sealed record Safety(string ITEMNUM, string Warehouse, double FinalSafetyStock);

    private sealed record Weight(string ITEMNUM, double GrossKg);

    private sealed record Move(string ITEMNUM, string Warehouse, DateOnly BucketEnd, double QtyChange);

    private sealed record CalendarWeek(DateOnly WeekEnd);

    /// <summary>
    /// The figures of <paramref name="day"/>'s plan on <paramref name="branch"/> (main, or a scenario's, which reads main
    /// where it has no table of its own), each table as of the newest day kept at or before it, the weights gross, as the plan
    /// kept them (<see cref="Cargo"/>), the costs and stock by <paramref name="costs"/> (the warehouse's as imported).
    /// </summary>
    public static List<KpiRow> Of(PlanLake lake, DateOnly day, string branch, ITableStore costs)
    {
        DataFrame Day(string table, params string[] columns)
        {
            if (!lake.Has(table)) throw new InvalidOperationException($"{table} is not in the lake.");
            // As a run reads it: the newest day kept at or before this one.
            string reference = branch == PlanLake.Main ? PlanLake.Main : lake.Current(table, branch);
            using DataFrame rows = lake.LatestDay(table, day, reference) is DateOnly kept ? lake.ReadDay(table, kept, reference) : lake.Shape(table);
            return rows.Select(columns);
        }

        List<KpiRow> rows = [];
        using DataFrame costFrame = costs.Read("IIM", "ITEMNUM", "ISCST");
        IQueryable<ItemCost> cost = costFrame.AsQueryable<ItemCost>();

        if (lake.Has(ForecastTable.Name))
        {
            using DataFrame forecastFrame = Day(ForecastTable.Name, "ITEMNUM", "Forecast_monthly");
            rows.Add(new(ForecastValue, All,
                (from f in forecastFrame.AsQueryable<Foreseen>()
                 join c in cost on f.ITEMNUM equals c.ITEMNUM into cs
                 from c in cs.DefaultIfEmpty()
                 select f.Forecast_monthly * (c.ISCST ?? 0)).Sum()));
        }

        if (lake.Has(MrpTable.Name))
        {
            using DataFrame orderFrame = Day(MrpTable.Name, "ITEMNUM", "Warehouse", "TransportMode", "Plan", "OrderQty", "ArrivalDate");
            IQueryable<OrderLine> orders = orderFrame.AsQueryable<OrderLine>();
            var priced =
                from o in orders
                join c in cost on o.ITEMNUM equals c.ITEMNUM into cs
                from c in cs.DefaultIfEmpty()
                select new { o.Plan, Value = o.OrderQty * (c.ISCST ?? 0) };
            rows.AddRange(
                from p in priced
                group p.Value by p.Plan into g
                orderby g.Key
                select new KpiRow(OrderValue, g.Key, g.Sum()));
            rows.Add(new(OrderValue, All, priced.Sum(p => p.Value)));
            // A lake whose plans were made before they kept the weights has none to tell.
            if (lake.Has(Cargo.Name))
            {
                using DataFrame weightFrame = Day(Cargo.Name, "ITEMNUM", "GrossKg");
                rows.AddRange(
                    from o in orders
                    join w in weightFrame.AsQueryable<Weight>() on o.ITEMNUM equals w.ITEMNUM into ws
                    from w in ws.DefaultIfEmpty()
                    group o.OrderQty * (w == null ? 0 : w.GrossKg) by o.TransportMode into g
                    orderby g.Key
                    select new KpiRow(OrderKg, g.Key, g.Sum()));
            }
        }

        if (lake.Has(Consolidation.Name))
        {
            using DataFrame shippedFrame = Day(Consolidation.Name, "VendorCode", "ShipWeek", "WeekContainers", "WeekFreight", "OrderWeek");
            List<Shipped> lines = shippedFrame.AsQueryable<Shipped>().Distinct().ToList();
            if (lake.Has(Consolidation.OpenName))
            {
                using DataFrame loadedFrame = Day(Consolidation.OpenName, "VendorCode", "ShipWeek", "WeekContainers", "WeekFreight");
                lines.AddRange(loadedFrame.AsQueryable<Loaded>().Where(l => l.ShipWeek != null).Distinct().ToList()
                    .Select(l => new Shipped(l.VendorCode, l.ShipWeek!.Value, l.WeekContainers, l.WeekFreight, l.ShipWeek.Value)));
            }
            // A sailing's containers and freight are its vendor's, the same in each of its lines: once a vendor and week. Now: what
            // is ordered or loaded now sails in it.
            var weeks = lines.GroupBy(l => (l.VendorCode, l.ShipWeek)).Select(g => (g.First().WeekContainers, g.First().WeekFreight, Now: g.Any(l => l.OrderWeek == 0))).ToList();
            rows.Add(new(Containers, Now, weeks.Where(w => w.Now).Sum(w => w.WeekContainers ?? 0)));
            rows.Add(new(Containers, Horizon, weeks.Sum(w => w.WeekContainers ?? 0)));
            rows.Add(new(Freight, Now, weeks.Where(w => w.Now).Sum(w => w.WeekFreight ?? 0)));
            rows.Add(new(Freight, Horizon, weeks.Sum(w => w.WeekFreight ?? 0)));
        }

        if (lake.Has(SafetyTable.Name))
        {
            using DataFrame safetyFrame = Day(SafetyTable.Name, "ITEMNUM", "Warehouse", "FinalSafetyStock");
            rows.Add(new(SafetyValue, All,
                (from s in safetyFrame.AsQueryable<Safety>()
                 join c in cost on s.ITEMNUM equals c.ITEMNUM into cs
                 from c in cs.DefaultIfEmpty()
                 select s.FinalSafetyStock * (c.ISCST ?? 0)).Sum()));
        }

        if (lake.Has(InventoryPlan.Name) && lake.Has(PlanCalendar.Name) && lake.Has(MrpTable.Name))
            rows.AddRange(Projected(Day, costs, cost));
        return rows;
    }

    /// <summary>
    /// The stock's value at the end of each of <see cref="Weeks"/>: what is available now, the movements of INVENTORY_PLAN
    /// in buckets ended by then, and the planned orders arrived by then; an item's stock below 0 counts as none.
    /// </summary>
    private static IEnumerable<KpiRow> Projected(Func<string, string[], DataFrame> day, ITableStore costs, IQueryable<ItemCost> cost)
    {
        using DataFrame calendar = day(PlanCalendar.Name, ["WeekEnd"]);
        List<DateOnly> ends = [.. calendar.AsQueryable<CalendarWeek>().Select(w => w.WeekEnd).Distinct().OrderBy(d => d)];
        using DataFrame planFrame = day(InventoryPlan.Name, ["ITEMNUM", "Warehouse", "BucketEnd", "QtyChange"]);
        using DataFrame orderFrame = day(MrpTable.Name, ["ITEMNUM", "Warehouse", "TransportMode", "Plan", "OrderQty", "ArrivalDate"]);
        using DataFrame stockFrame = costs.Read("STKOH_IWI_AVAIL", "ITEMNUM", "Warehouse", "AVAIL", "IONOD");
        foreach (int week in Weeks.Where(w => w <= ends.Count))
        {
            DateOnly end = ends[week - 1];
            var moves =
                (from s in stockFrame.AsQueryable<Stock>() select new { s.ITEMNUM, s.Warehouse, Qty = s.AVAIL ?? 0 })
                .Concat(from m in planFrame.AsQueryable<Move>() where m.BucketEnd <= end select new { m.ITEMNUM, m.Warehouse, Qty = m.QtyChange })
                .Concat(from o in orderFrame.AsQueryable<OrderLine>() where o.ArrivalDate <= end select new { o.ITEMNUM, o.Warehouse, Qty = (double)o.OrderQty });
            double value =
                (from m in moves
                 group m.Qty by new { m.ITEMNUM, m.Warehouse } into g
                 let stock = g.Sum()
                 where stock > 0
                 join c in cost on g.Key.ITEMNUM equals c.ITEMNUM into cs
                 from c in cs.DefaultIfEmpty()
                 select stock * (c.ISCST ?? 0)).Sum();
            yield return new KpiRow(ProjectedValue, $"week {week} ({end:yyyy-MM-dd})", value);
        }
    }

    /// <summary>Main's figures and the scenario's side by side, by figure and part (0 where one side has none).</summary>
    public static List<KpiComparison> Compare(IReadOnlyList<KpiRow> main, IReadOnlyList<KpiRow> scenario) =>
        [.. main.Select(r => (r.Kpi, r.Part)).Union(scenario.Select(r => (r.Kpi, r.Part)))
            .Select(k => new KpiComparison(k.Kpi, k.Part,
                main.FirstOrDefault(r => r.Kpi == k.Kpi && r.Part == k.Part)?.Value ?? 0,
                scenario.FirstOrDefault(r => r.Kpi == k.Kpi && r.Part == k.Part)?.Value ?? 0))];
}
