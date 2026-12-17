using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.LeadTime;
using QMS.Core.Storage;

namespace QMS.Tests;

public sealed class MrpTests : IDisposable
{
    private readonly string _folder = Directory.CreateTempSubdirectory("qms-mrp-").FullName;

    public void Dispose() => Directory.Delete(_folder, recursive: true);

    private static readonly DateOnly AsOf = new(2025, 7, 18);

    private sealed record Case(
        string Item = "a", string Activity = "Active", long? Lead = 14, long? Moq = 1, long? Lots = 1, double Weekly = 5, double Safety = 3,
        double Available = 4, double OnOrder = 2);

    private static MrpOrder[] Orders(Case[] cases, MrpParams? settings = null, DemandLine[]? lines = null, Replacement[]? replacements = null, Stock[]? stock = null) =>
    [
        .. Mrp.Of(
            (lines ?? []).AsPolarsQueryable(), (replacements ?? []).AsPolarsQueryable(),
            cases.Select(c => new DemandClass(c.Item, "1", "Steady Demand", 1, 0, 1, null, null, c.Activity, AsOf)).AsPolarsQueryable(),
            cases.SelectMany(c => Enumerable.Range(1, 12).Select(step => new ForecastWeek(c.Item, "1", "Steady Demand", step, c.Weekly == 0 ? null : c.Weekly + step / 1000.0))).AsPolarsQueryable(),
            cases.Select(c => new ItemSafety(c.Item, "1", 0.9, c.Safety, c.Safety, AsOf)).AsPolarsQueryable(),
            cases.Select(c => new ItemDescription(c.Item, "desc", "v", "vendor", "plc")).AsPolarsQueryable(),
            cases.Select(c => new WarehouseOrdering(c.Item, "1", c.Lead, 0, c.Moq, c.Lots)).AsPolarsQueryable(),
            (stock ?? [.. cases.Select(c => new Stock(c.Item, "1", c.Available, c.OnOrder))]).AsPolarsQueryable(),
            AsOf, settings)
    ];

    [Fact]
    public void An_order_covers_the_forecast_over_the_lead_time_and_the_safety_stock_less_the_stock()
    {
        // Two weeks of 5.001 and 5.002, 3 of safety stock, 4 available, 2 on order.
        MrpOrder order = Assert.Single(Orders([new()]));

        Assert.Equal((10.003, 7.003, 7L, "Replenish", 14L, 1L), (Math.Round(order.Forecast_within_LT, 9), Math.Round(order.NetRequirement, 9), order.RecommendedQty, order.OrderReason, order.WLEAD, order.MOQ));
        Assert.Equal((4L, 2L, "Static", "Default", AsOf), (order.AvailableStock, order.InTransitStock, order.Algorithm, order.TransportMode, order.CalcDate));
    }

    [Theory]
    [InlineData(null, 5.001)] // no lead time: one week
    [InlineData(7, 5.001)] // one week
    [InlineData(8, 10.003)] // a second begun: two
    [InlineData(105, 60.078 + 3 * 5.012)] // 15 weeks, beyond the forecast's 12: its last again
    public void The_lead_time_counts_in_weeks_begun(int? lead, double forecast)
    {
        MrpOrder order = Assert.Single(Orders([new(Lead: lead, Available: -100)]));

        Assert.Equal(forecast, order.Forecast_within_LT, 9);
        Assert.Equal(lead ?? 0, order.WLEAD);
    }

    [Fact]
    public void An_order_is_at_least_the_moq_and_in_lots_if_asked()
    {
        Assert.Equal(10, Assert.Single(Orders([new(Moq: 10)])).RecommendedQty);
        Assert.Equal(1, Assert.Single(Orders([new(Moq: 0, Weekly: 0, Safety: 6.2, Available: 6, OnOrder: 0)])).RecommendedQty); // 0.2: the MOQ of 1, as 0 counts
        Assert.Equal(6, Assert.Single(Orders([new(Lots: 6)], new() { UseLots = true })).RecommendedQty); // 7 to the nearest 6
        Assert.Equal(12, Assert.Single(Orders([new(Lots: 6)], new() { UseLots = true, RoundUpToLots = true })).RecommendedQty);
        Assert.Equal(7, Assert.Single(Orders([new(Moq: 10)], new() { UseMoq = false })).RecommendedQty);
    }

    [Fact]
    public void Nothing_to_order_is_left_out_unless_asked()
    {
        Case covered = new(Available: 20);

        Assert.Empty(Orders([covered]));
        MrpOrder kept = Assert.Single(Orders([covered], new() { IncludeZeroQuantity = true }));
        Assert.Equal((0L, null), (kept.RecommendedQty, kept.OrderReason));
    }

    [Fact]
    public void The_reason_says_whether_customers_wait()
    {
        MrpOrder[] orders = Orders(
        [
            new("idle", Activity: "Inactive", Weekly: 0, Available: 2, OnOrder: 0), // safety stock only
            new("idle-forecast", Activity: "Dormant", Available: 0), // a forecast to cover
            new("idle-owed", Activity: "Dormant", Weekly: 0, Available: -3, OnOrder: 1), // a sudden order, not covered
            new("owing", Available: -1, OnOrder: 0), // customers wait
            new("short", Available: 1, OnOrder: 2), // less available than on order: Python took it for customers waiting
        ]);

        Assert.Equal(
            ["idle SafetyStockTopUp", "idle-forecast Replenish", "idle-owed On-Demand", "owing Replenish & On-Demand", "short Replenish"],
            orders.Select(o => $"{o.ITEMNUM} {o.OrderReason}"));
    }

    [Fact]
    public void A_replaced_items_stock_counts_for_the_item_that_takes_over_its_demand()
    {
        DemandLine[] lines = [new("new", "1", AsOf, 1), new("newer", "1", AsOf, 1)];
        Replacement[] replacements = [new("old", "new", "1", "Y"), new("old", "newer", "1", "Y")];
        Stock[] stock = [new("old", "1", 5, 0), new("new", "1", 1, 0), new("newer", "1", 1, 0)];

        MrpOrder[] orders = Orders([new("new", Weekly: 3, Safety: 0), new("newer", Weekly: 3, Safety: 0)], lines: lines, replacements: replacements, stock: stock);

        // 6.003 wanted of each over two weeks; newer, the highest number, has old's 5 besides its 1, and orders the MOQ.
        Assert.Equal(["new 1 5", "newer 6 1"], orders.Select(o => $"{o.ITEMNUM} {o.AvailableStock} {o.RecommendedQty}"));
    }

    /// <summary>
    /// The static orders the Python version stored on the last day of the data, computed again from the orders as it
    /// dated them, the classification and safety stock it stored and the master data, with the forecast it kept in memory.
    /// Its pipeline handed MRP no dynamic safety stock, so that column is left out. Python counted a parent's stock for each of its
    /// replacements, this for the one that takes over its demand: on these rows the two agree.
    /// </summary>
    [WarehouseFact]
    public void The_stored_orders_come_out_again()
    {
        DateOnly asOf = new(2025, 7, 18);
        string path = Path.Combine(_folder, "warehouse.duckdb");
        SqliteImport.Run(WarehouseFactAttribute.Database, path);
        using var warehouse = new DuckDbAdbc(path);
        using DataFrame lines = PythonWeeks.Redate(warehouse.Query("SELECT * FROM DEMANDHISTORY"), asOf), replacements = warehouse.Query("SELECT * FROM DPS");
        using DataFrame classes = warehouse.Query("SELECT * FROM ITEM_DEMAND_TYPE"), safeties = warehouse.Query("SELECT * FROM ITEM_SAFETY");
        using DataFrame descriptions = warehouse.Query("SELECT ITEMNUM, IDESC, IVEND, VNDNAM, CXPPLC FROM IIM");
        using DataFrame orderings = warehouse.Query("SELECT ITEMNUM, Warehouse, WLEAD, WSAFE, MOQ, WLOTS FROM IWI");
        using DataFrame stock = warehouse.Query("SELECT ITEMNUM, Warehouse, AVAIL, IONOD FROM STKOH_IWI_AVAIL");
        using DataFrame stored = warehouse.Query("SELECT * FROM MRP_ORDERS WHERE Algorithm = 'Static' ORDER BY Warehouse, ITEMNUM");

        IQueryable<DemandClass> kinds = classes.AsQueryable<DemandClass>();
        IQueryable<ForecastWeek> forecast = DemandForecast.Weeks(
            lines.AsQueryable<DemandLine>(), replacements.AsQueryable<Replacement>(),
            kinds.Select(c => new DemandKind(c.ITEMNUM, c.Warehouse, c.DemandType, c.ActivityLevel)), asOf);
        IQueryable<MrpOrder> query = Mrp.Of(
            lines.AsQueryable<DemandLine>(), replacements.AsQueryable<Replacement>(), kinds, forecast, safeties.AsQueryable<ItemSafety>(),
            descriptions.AsQueryable<ItemDescription>(), orderings.AsQueryable<WarehouseOrdering>(), stock.AsQueryable<Stock>(), asOf);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        List<MrpOrder> computed = query.ToList(), expected = stored.AsQueryable<MrpOrder>().ToList();

        // Python rounded the lead time to the nearest week, halves to even.
        Parity parity = Compare(expected, computed, days => Math.Max((int)Math.Round(days / 7.0), 1));
        Assert.Equal((79, 0), (expected.Count, parity.Missing));
        // One Steady item whose weekly forecast Python drew as 6 where the weight reaches 0.6 between 6 and 7: 10 weeks of
        // lead time, 10 more to order.
        Assert.True(parity.Differing.Count == 1, $"{parity.Differing.Count} differ:\n" + string.Join("\n", parity.Differing.Take(10)));
        MrpOrder drawn = parity.Differing[0].Python, again = parity.Differing[0].Here;
        Assert.Equal(("Steady Demand", 60.0, 70.0, 26L, 36L), (drawn.DemandType, drawn.Forecast_within_LT, again.Forecast_within_LT, drawn.RecommendedQty, again.RecommendedQty));
        // Longer leads, as weeks begun, order more where Python's came to fewer weeks (4 new orders); the reasons: 6 Replenish
        // & On-Demand where nobody waits are Replenish, 18 of Dormant and Inactive items whose customers wait On-Demand.
        Assert.Equal((19, 4, 24), (parity.LongerLead, parity.Added, parity.Reasons));
    }

    /// <summary>
    /// The dynamic orders the Python version stored on the last day of the data, computed as the static ones are, with the
    /// smart lead times and preferences it read.
    /// </summary>
    [WarehouseFact]
    public void The_stored_dynamic_orders_come_out_again()
    {
        DateOnly asOf = new(2025, 7, 18);
        string path = Path.Combine(_folder, "warehouse.duckdb");
        SqliteImport.Run(WarehouseFactAttribute.Database, path);
        using var warehouse = new DuckDbAdbc(path);
        using DataFrame lines = PythonWeeks.Redate(warehouse.Query("SELECT * FROM DEMANDHISTORY"), asOf), replacements = warehouse.Query("SELECT * FROM DPS");
        using DataFrame classes = warehouse.Query("SELECT * FROM ITEM_DEMAND_TYPE"), safeties = warehouse.Query("SELECT * FROM ITEM_SAFETY");
        using DataFrame descriptions = warehouse.Query("SELECT ITEMNUM, IDESC, IVEND, VNDNAM, CXPPLC FROM IIM");
        using DataFrame orderings = warehouse.Query("SELECT ITEMNUM, Warehouse, WLEAD, WSAFE, MOQ, WLOTS FROM IWI");
        using DataFrame stock = warehouse.Query("SELECT ITEMNUM, Warehouse, AVAIL, IONOD FROM STKOH_IWI_AVAIL");
        using DataFrame smart = warehouse.Query("SELECT * FROM ITEM_SMART_LEADTIME"), preferences = warehouse.Query("SELECT * FROM ITEM_TRANSPORT_PREFERENCE");
        using DataFrame stored = warehouse.Query("SELECT * FROM MRP_ORDERS WHERE Algorithm = 'Dynamic' ORDER BY Warehouse, ITEMNUM");

        IQueryable<DemandClass> kinds = classes.AsQueryable<DemandClass>();
        IQueryable<ForecastWeek> forecast = DemandForecast.Weeks(
            lines.AsQueryable<DemandLine>(), replacements.AsQueryable<Replacement>(),
            kinds.Select(c => new DemandKind(c.ITEMNUM, c.Warehouse, c.DemandType, c.ActivityLevel)), asOf);
        IQueryable<MrpOrder> query = Mrp.WithSmartLeadTimes(
            lines.AsQueryable<DemandLine>(), replacements.AsQueryable<Replacement>(), kinds, forecast, safeties.AsQueryable<ItemSafety>(),
            descriptions.AsQueryable<ItemDescription>(), orderings.AsQueryable<WarehouseOrdering>(), stock.AsQueryable<Stock>(),
            smart.AsQueryable<SmartLeadTime>(), preferences.AsQueryable<TransportPreference>(), asOf);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        List<MrpOrder> computed = query.ToList(), expected = stored.AsQueryable<MrpOrder>().ToList();

        // Python rounded the lead time down to whole weeks.
        Parity parity = Compare(expected, computed, days => Math.Max((int)(days / 7), 1));
        Assert.Equal(0, parity.Missing);
        // The Steady item Python drew at random, as in the static orders, has a longer lead here and is counted there.
        Assert.True(parity.Differing.Count == 0, $"{parity.Differing.Count} differ:\n" + string.Join("\n", parity.Differing.Take(10)));
        // Python rounded down: 22 of its 26 orders have a longer lead here, 5 orders are new; 5 reasons are given anew.
        Assert.Equal((22, 5, 5), (parity.LongerLead, parity.Added, parity.Reasons));
    }

    /// <summary>
    /// How the orders compare with Python's: where an order's lead time comes to as many weeks by Python's rounding as by
    /// weeks begun, they agree but for the reason, and the rest are counted. <see cref="Parity.Differing"/> holds the
    /// orders of equal weeks that do not agree.
    /// </summary>
    private sealed record Parity(List<(MrpOrder Python, MrpOrder Here)> Differing, int LongerLead, int Added, int Missing, int Reasons);

    private static Parity Compare(List<MrpOrder> expected, List<MrpOrder> computed, Func<long, int> pythonWeeks)
    {
        Dictionary<(string, string), MrpOrder> byKey = computed.ToDictionary(o => (o.ITEMNUM, o.Warehouse));
        HashSet<(string, string)> python = [.. expected.Select(e => (e.ITEMNUM, e.Warehouse))];
        bool Longer(MrpOrder o) => pythonWeeks(o.WLEAD) != Math.Max((int)Math.Ceiling(o.WLEAD / 7.0), 1);

        List<(MrpOrder, MrpOrder)> differing = [.. expected
            .Where(e => byKey.TryGetValue((e.ITEMNUM, e.Warehouse), out MrpOrder? c) && !Longer(e)
                && (Exact(c) != Exact(e) || Math.Abs(c.Forecast_within_LT - e.Forecast_within_LT) > 1e-9 || Math.Abs(c.NetRequirement - e.NetRequirement) > 1e-9))
            .Select(e => (e, byKey[(e.ITEMNUM, e.Warehouse)]))];
        return new(
            differing,
            expected.Count(e => byKey.ContainsKey((e.ITEMNUM, e.Warehouse)) && Longer(e)),
            computed.Count(c => !python.Contains((c.ITEMNUM, c.Warehouse))),
            expected.Count(e => !byKey.ContainsKey((e.ITEMNUM, e.Warehouse))),
            expected.Count(e => byKey.TryGetValue((e.ITEMNUM, e.Warehouse), out MrpOrder? c) && c.OrderReason != e.OrderReason));

        static MrpOrder Exact(MrpOrder o) => o with { DynamicSafetyStock = 0, Forecast_within_LT = 0, NetRequirement = 0, OrderReason = null, CalcDate = default };
    }
}
