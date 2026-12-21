using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.LeadTime;
using QMS.Core.Route;

namespace QMS.Tests;

/// <summary>MRP's figures, through <see cref="SmartMrp"/> with no routes: planned by IWI's lead time, from the main vendor.</summary>
public sealed class MrpTests
{
    private static readonly DateOnly AsOf = new(2025, 7, 18);

    private sealed record Case(
        string Item = "a", string Activity = "Active", long? Lead = 14, long? Moq = 1, long? Lots = 1, double Weekly = 5, double Safety = 3,
        double Available = 4, double OnOrder = 2);

    private static SmartOrder[] Orders(Case[] cases, MrpParams? settings = null, DemandLine[]? lines = null, Replacement[]? replacements = null, Stock[]? stock = null)
    {
        MrpData data = new(
            (lines ?? []).AsPolarsQueryable(), (replacements ?? []).AsPolarsQueryable(),
            cases.Select(c => new DemandClass(c.Item, "1", "Steady Demand", 1, 0, 1, null, null, c.Activity, AsOf)).AsPolarsQueryable(),
            cases.SelectMany(c => Enumerable.Range(1, 12).Select(step => new ForecastWeek(c.Item, "1", "Steady Demand", step, c.Weekly == 0 ? null : c.Weekly + step / 1000.0))).AsPolarsQueryable(),
            cases.Select(c => new ItemSafety(c.Item, "1", 0.9, c.Safety, c.Safety, AsOf)).AsPolarsQueryable(),
            cases.Select(c => new ItemDescription(c.Item, "desc", "v", "vendor", "plc")).AsPolarsQueryable(),
            cases.Select(c => new WarehouseOrdering(c.Item, "1", c.Lead, 0, c.Moq, c.Lots)).AsPolarsQueryable(),
            (stock ?? [.. cases.Select(c => new Stock(c.Item, "1", c.Available, c.OnOrder))]).AsPolarsQueryable(),
            Array.Empty<EtaRow>().AsPolarsQueryable(),
            // Each item's one route: by truck from v, its lead time all to prepare (none without one: it cannot be bought).
            new RouteMasters(
                Array.Empty<TransportPreference>().AsPolarsQueryable(), cases.Select(c => new ItemWeight(c.Item, "v", 1)).AsPolarsQueryable(),
                new[] { new TransportStats("v", "Truck", "1", 0, 0, 0, 0, 0, 0, 5, null, null, AsOf) }.AsPolarsQueryable(),
                Array.Empty<VendorLeadTime>().AsPolarsQueryable(),
                cases.Where(c => c.Lead != null).Select(c => new PrepareStats(c.Item, "v", "1", c.Lead, 0, c.Lead, c.Lead, c.Lead, c.Lead, 5, AsOf)).AsPolarsQueryable(),
                Array.Empty<WarehouseItem>().AsPolarsQueryable()));
        return [.. SmartMrp.Of(data, AsOf, settings).ToList()];
    }

    [Fact]
    public void An_order_covers_the_forecast_over_the_lead_time_and_the_safety_stock_less_the_stock()
    {
        // Two weeks of 5.001 and 5.002, 3 of safety stock, 4 available, 2 on order: 7.003, up to 8 whole pieces.
        SmartOrder order = Assert.Single(Orders([new()]));

        Assert.Equal((10.003, 7.003, 8L, "Replenish", 14L, 1L), (Math.Round(order.Forecast_within_LT, 9), Math.Round(order.NetRequirement, 9), order.OrderQty, order.OrderReason, order.LeadDays, order.MOQ));
        Assert.Equal((4L, 2L, SmartMrp.Main, "Truck", "v", AsOf), (order.AvailableStock, order.OnOrder, order.Plan, order.TransportMode, order.VendorCode, order.CalcDate));
    }

    [Theory]
    [InlineData(null, 60.078 + 14 * 5.0105)] // no lead time, no route: what it would need over the planning horizon (26 weeks, the mean of the last four again after the 12th)
    [InlineData(7, 5.001)] // one week
    [InlineData(8, 10.003)] // a second begun: two
    [InlineData(105, 60.078 + 3 * 5.0105)] // 15 weeks, beyond the forecast's 12: the mean of its last four again
    public void The_lead_time_counts_in_weeks_begun(int? lead, double forecast)
    {
        SmartOrder order = Assert.Single(Orders([new(Lead: lead, Available: -100)]));

        Assert.Equal(forecast, order.Forecast_within_LT, 9);
        Assert.Equal(lead ?? 0, order.LeadDays);
    }

    [Fact]
    public void An_order_is_at_least_the_moq_and_in_lots_if_asked()
    {
        Assert.Equal(10, Assert.Single(Orders([new(Moq: 10)])).OrderQty);
        Assert.Equal(1, Assert.Single(Orders([new(Moq: 0, Weekly: 0, Safety: 6.2, Available: 6, OnOrder: 0)])).OrderQty); // 0.2: the MOQ of 1, as 0 counts
        Assert.Equal(6, Assert.Single(Orders([new(Lots: 6)], new() { UseLots = true })).OrderQty); // 7 to the nearest 6
        Assert.Equal(12, Assert.Single(Orders([new(Lots: 6)], new() { UseLots = true, RoundUpToLots = true })).OrderQty);
        Assert.Equal(8, Assert.Single(Orders([new(Moq: 10)], new() { UseMoq = false })).OrderQty); // 7.003, up to the whole piece
        Assert.Equal(7, Assert.Single(Orders([new(Moq: 10)], new() { UseMoq = false, RoundUpPieces = false })).OrderQty); // to the nearest, as Python
    }

    [Fact]
    public void A_fraction_of_a_piece_is_ordered_up_to_the_whole_one_but_not_floats_dust()
    {
        // 2.4 m of cable wanted: 3 m, unless rounded to the nearest. 7 and a float's dust: 7.
        Assert.Equal((3L, 2L), (Mrp.Quantity(2.4, 1, 1), Mrp.Quantity(2.4, 1, 1, new() { RoundUpPieces = false })));
        Assert.Equal(7, Mrp.Quantity(7 + 1e-12, 1, 1));
        Assert.Equal(0, Mrp.Quantity(0, 1, 1));
    }

    [Fact]
    public void Nothing_to_order_is_no_line()
    {
        Assert.Empty(Orders([new(Available: 20)]));
    }

    [Fact]
    public void The_reason_says_whether_customers_wait()
    {
        SmartOrder[] orders = Orders(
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

        SmartOrder[] orders = Orders([new("new", Weekly: 3, Safety: 0), new("newer", Weekly: 3, Safety: 0)], lines: lines, replacements: replacements, stock: stock);

        // 6.003 wanted of each over two weeks, less 1: 5.003, up to 6; newer, the highest number, has old's 5 besides its 1,
        // and orders the MOQ.
        Assert.Equal(["new 1 6", "newer 6 1"], orders.Select(o => $"{o.ITEMNUM} {o.AvailableStock} {o.OrderQty}"));
    }

    public static TheoryData<bool, bool, bool, bool> Settings() => new()
    {
        { true, false, false, true }, { false, false, false, true }, { true, true, false, true }, { true, true, true, true }, { false, true, true, true },
        { true, false, false, false }, { false, false, false, false }, { true, true, false, false }, { false, true, true, false },
    };

    [Theory]
    [MemberData(nameof(Settings))]
    public void Quantity_rounds_as_MRPs_query_does_halves_included(bool useMoq, bool useLots, bool roundUp, bool roundUpPieces)
    {
        MrpParams settings = new() { UseMoq = useMoq, MinMoq = 2, UseLots = useLots, RoundUpToLots = roundUp, RoundUpPieces = roundUpPieces };
        // No forecast: the net requirement is the safety stock less the stock, here 0.4 to 12.5, halves among them.
        double[] nets = [0.4, 2.5, 3.5, 7.5, 12.5, -1];
        (long Moq, long Lots)[] rules = [(1, 1), (5, 1), (1, 3), (4, 5)];
        Case[] cases =
        [
            .. from n in nets.Select((net, i) => (net, i))
               from r in rules.Select((rule, j) => (rule, j))
               select new Case($"i{n.i}r{r.j}", Weekly: 0, Safety: n.net + 1, Available: 1, OnOrder: 0, Moq: r.rule.Moq, Lots: r.rule.Lots),
        ];

        Dictionary<string, long> ordered = Orders(cases, settings).ToDictionary(o => o.ITEMNUM, o => o.OrderQty);

        Assert.All(cases, c =>
        {
            long expected = Mrp.Quantity(c.Safety - c.Available, c.Moq ?? 1, c.Lots ?? 1, settings);
            Assert.True(ordered.GetValueOrDefault(c.Item) == expected, $"{c}: MRP ordered {ordered.GetValueOrDefault(c.Item)}, Quantity says {expected}");
        });
        // To the nearest, halves go to even in both: 2.5 → 2 without MOQ or lots; up, 3.
        if (!useMoq && !useLots) Assert.Equal(roundUpPieces ? 3 : 2, Mrp.Quantity(2.5, 1, 1, settings));
    }
}
