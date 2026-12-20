using Polars.CSharp;
using QMS.Core.Demand;
using QMS.Core.LeadTime;
using QMS.Core.Storage;

namespace QMS.Tests;

public sealed class MergedTableTests
{
    private static readonly DateOnly AsOf = new(2025, 7, 18);

    private static string Root() => Path.Combine(Path.GetTempPath(), $"qms-merged-{Guid.NewGuid():N}");

    [Fact]
    public void Only_what_differs_is_written()
    {
        using TestLake lake = new TestLake(Root(), new(
                ("DEMANDHISTORY_RAW", DataFrame.From<HistoryRow>([new("a", "1", new(2025, 7, 7), 4), new("a", "1", new(2025, 7, 14), 4), new("b", "1", new(2025, 7, 15), 5)])),
                ("DPS", DataFrame.From<Replacement>([]))))
            .Seed(DemandTypeTable.Name, DataFrame.From<DemandKind>(
                [new("a", "1", "Steady Demand", "Active"), new("b", "1", "New Item", "Active"), new("gone", "1", "Steady Demand", "Active")]))
            .Seed(ForecastTable.Name, DataFrame.From<ItemForecast>(
            [
                new("b", "1", 0, new(2025, 7, 1), "cold_start", "[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]"),
                new("gone", "1", 8, new(2025, 7, 1), "Steady Demand", "[2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0]"),
            ]));

        Assert.Equal((1, 0), ForecastTable.Update(lake.Store(AsOf), AsOf, AsPython.Forecast));
        // Run again a day earlier, in the same week, on what the first run wrote: nothing but the date differs.
        Assert.Equal((0, 0), ForecastTable.Update(lake.Store(AsOf), AsOf.AddDays(-1), AsPython.Forecast));

        Assert.Equal(
            [
                "a|16|2025-07-18|Steady Demand|[4.0, 4.0, 4.0, 4.0, 4.0, 4.0, 4.0, 4.0, 4.0, 4.0, 4.0, 4.0]",
                "b|0|2025-07-01|cold_start|[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]",
                "gone|8|2025-07-01|Steady Demand|[2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0]",
            ],
            lake.Show(ForecastTable.Name, AsOf, "ITEMNUM", "Forecast_monthly", "ForecastDate", "ForecastModel", "ForecastSeriesJSON"));
    }

    private sealed record Item(string ITEMNUM, string? IVEND, double? NETWEIGHT_KG, double? ISCST, string? CXPPLC = null, string? PGC = null, string? IDESC = null);

    private sealed record Vendor(string VendorCode, string TransportMode, long? TransportLeadTimeDays, string? IS_ACTIVE, string? GlobalCode);

    [Fact]
    public void Only_what_differs_in_the_safety_stock_is_written()
    {
        using TestLake lake = new TestLake(Root(), new(
                ("DEMANDHISTORY_RAW", DataFrame.From<HistoryRow>([new("a", "1", new(2025, 7, 7), 4), new("a", "1", new(2025, 7, 14), 6), new("b", "1", new(2025, 7, 15), 5)])),
                ("DPS", DataFrame.From<Replacement>([])),
                ("IIM", DataFrame.From<Item>([new("a", "v", 1, 10), new("b", "v", 1, 10)])),
                ("IWI", DataFrame.From<WarehouseItem>([new("a", "1", 14, 0), new("b", "1", 14, 3)])),
                ("VENDOR_MASTER", DataFrame.From<Vendor>([new("v", "Truck", 7, "Y", "v")]))))
            // Their route: by truck from v, 7 days to prepare and 7 on the way (IWI's 14 days are not read).
            .Seed(LeadTimeTables.Preferences, DataFrame.From<TransportPreference>([]))
            .Seed(LeadTimeTables.Transport, DataFrame.From<TransportStats>([new("v", "Truck", "1", 7, 0, 7, 7, 7, 7, 5, null, null, AsOf)]))
            .Seed(LeadTimeTables.Prepare, DataFrame.From<PrepareStats>(
                [new("a", "v", "1", 7, 0, 7, 7, 7, 7, 5, AsOf), new("b", "v", "1", 7, 0, 7, 7, 7, 7, 5, AsOf)]))
            .Seed(DemandTypeTable.Name, DataFrame.From<DemandClass>(
            [
                new("a", "1", "Steady Demand", 2, 0, 0.2, null, null, "Active", AsOf),
                new("b", "1", "New Item", 1, 0, 0, null, null, "Active", AsOf),
            ]))
            .Seed(SafetyTable.Name, DataFrame.From<ItemSafety>([new("b", "1", 0.9, 1, 3, new(2025, 7, 1)), new("gone", "1", 0.9, 1, 1, new(2025, 7, 1))]));

        Assert.Equal((1, 1), SafetyTable.Update(lake.Store(AsOf), AsOf, AsPython.Safety));
        Assert.Equal((0, 0), SafetyTable.Update(lake.Store(AsOf), AsOf.AddDays(-1), AsPython.Safety));

        // b, now new, loses its service level. a: Z of 0.8519 times the deviation of 4 and 5.9 (the cap), 1.3435, times the
        // square root of two weeks, rounded.
        Assert.Equal(
            ["a|0.8519|1.98|1.98|2025-07-18", "b|null|0|3|2025-07-18", "gone|0.9|1|1|2025-07-01"],
            lake.Show(SafetyTable.Name, AsOf, "ITEMNUM", "RecommendedServiceLevel", "DynamicSafetyStock", "FinalSafetyStock", "SafetyCalcDate"));
    }
}
