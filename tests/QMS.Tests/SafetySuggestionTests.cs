using Microsoft.Data.Sqlite;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Runs;
using QMS.Core.Scenarios;
using QMS.Core.Storage;

namespace QMS.Tests;

/// <summary>A planner's target service level for an item, and the suggestions on the safety stock that lead to it or to a floor.</summary>
public sealed class SafetySuggestionTests : IDisposable
{
    private static readonly DateOnly July18 = new(2025, 7, 18);

    private readonly string _root = Directory.CreateTempSubdirectory("qms-suggestion-").FullName;

    private string File => Path.Combine(_root, "overrides.db");

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        Directory.Delete(_root, recursive: true);
    }

    private static RawTables Master() => new(("IWI", DataFrame.From<WarehouseOrdering>([new("a", "1", 30, 0, 5, 1), new("b", "1", 20, null, 1, 1)])));

    private static ScenarioOverlay Service(string item, string value, string? note = "never needed") => new(Overlays.ItemService, item, "1", null, null, Overlays.ServiceLevel, value, note, "stock_policy");

    [Fact]
    public void A_target_service_level_is_a_whole_per_cent_with_a_reason_held_as_long_as_a_floor_and_asks_nothing_of_the_erp()
    {
        ScenarioStore scenarios = new(File);
        Scenario s = scenarios.Create("targets", null, "planner");
        using (RawTables master = Master())
        {
            OverlayException refused = Assert.Throws<OverlayException>(() => scenarios.Set(s.Id, [Service("a", "100"), Service("b", "0.9"), new(Overlays.ItemService, "a", "2", null, null, Overlays.ServiceLevel, "80", "x")], master, "planner"));
            Assert.Contains("ITEM_SERVICE[a, 1].ServiceLevel: A target service level is a whole per cent from 50 to 99, not '100'.", refused.Problems);
            Assert.Contains("ITEM_SERVICE[b, 1].ServiceLevel: A target service level is a whole per cent from 50 to 99, not '0.9'.", refused.Problems);
            Assert.Contains("ITEM_SERVICE[a, 2].ServiceLevel: IWI has no such row.", refused.Problems);
            Assert.Contains("ITEM_SERVICE[a, 1].ServiceLevel: a reason is required.", Assert.Throws<OverlayException>(() => scenarios.Set(s.Id, [Service("a", "80", null) with { ReasonCode = null }], master, "planner")).Problems);
            scenarios.Set(s.Id, [Service("a", "80")], master, "planner");
        }
        scenarios.Published(s.Id, new(July18, new Dictionary<string, long?>(), "planner", DateTime.UtcNow), 0, "planner");
        ScenarioOverlay[] cells = [.. scenarios.Overlays(s.Id).Select(o => o.Overlay)];
        ProductionOverride made = Assert.Single(new ProductionOverrides(File).Make(s.Id, cells, July18, ProductionOverrides.DefaultDays, "planner"));
        Assert.Equal(July18.AddDays(ProductionOverrides.FloorDays - 1), made.Until);
        Assert.Equal(InputReasons.Master, InputReasons.UseOf(cells[0]));
        Assert.False(ChangeRequests.Requested(cells[0]));

        using RawTables raw = Master();
        using Sources source = new(new ScenarioWarehouse(raw, new ProductionOverrides(File).ValidOn(July18)));
        Assert.Equal([new ServiceOverride("a", "1", 0.8)], source.ServiceOverrides().ToList());
    }

    [Fact]
    public void A_planners_target_comes_before_the_matrix_whatever_the_range()
    {
        double[] weeks = [5, 1, 8, 2, 4, 6, 3, 5, 7, 2];
        DemandLine[] lines = [.. new[] { "a", "b" }.SelectMany(item => weeks.Index().Select(w => new DemandLine(item, "1", July18.AddDays(-7 * w.Index), w.Item)))];
        DemandClass[] kinds = [.. new[] { "a", "b" }.Select(item => new DemandClass(item, "1", "Steady Demand", 10, 0, 1, null, null, "Active", July18))];
        SafetyParams matrix = new() { Matrix = new(1.0 / 3, 2.0 / 3, 0.8, 0.95, [0.9, 0.87, 0.85], [0.92, 0.9, 0.88], [0.95, 0.93, 0.9]) };
        IQueryable<ItemSafety> query = SafetyStock.Of(
            lines.AsPolarsQueryable(), Array.Empty<Replacement>().AsPolarsQueryable(), kinds.AsPolarsQueryable(), new[] { new ItemCost("a", 10), new ItemCost("b", 10) }.AsPolarsQueryable(),
            new WarehouseItem[] { new("a", "1", 14, 0), new("b", "1", 14, 0) }.AsPolarsQueryable(), July18, matrix, services: new[] { new ServiceOverride("a", "1", 0.5) }.AsPolarsQueryable());

        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        List<ItemSafety> found = [.. query];
        Assert.Equal(2, found.Count);
        Assert.Equal(0.5, found[0].RecommendedServiceLevel);
        Assert.Equal(0, found[0].DynamicSafetyStock); // Z of 0.5 is 0
        Assert.NotEqual(0.5, found[1].RecommendedServiceLevel);
    }

    [Fact]
    public void An_items_evidence_is_the_stock_at_the_rank_of_its_aim()
    {
        static BacktestRow Row(int cut, double actual, double stock = 2) =>
            new(new DateOnly(2025, 1, 5).AddDays(28 * cut), "a", "1", "Intermittent Demand", "Active", 4, 10, 0, actual, 0, 0.9, stock, actual <= 10 + stock);
        // Beyond the forecast: 0 0 0 0 0 0 0 1 5 8 ; at 90 % of ten, the ninth: 5.
        BacktestRow[] rows = [.. new double[] { 4, 9, 10, 2, 7, 3, 6, 11, 15, 18 }.Select((a, i) => Row(i, a, i == 9 ? 3 : 2)), new(new(2025, 1, 5), "b", "1", "Single Demand", "Active", 4, 0, 0, 1, 0, null, 0, false)];

        ItemCover item = Assert.Single(BacktestStudy.Items(rows.AsPolarsQueryable()));
        Assert.Equal(("a", 10, 2, 0.9, 5.0, 3.0), (item.ITEMNUM, item.Cuts, item.Missed, item.Aim, item.Needed, item.SafetyStock));
    }

    [Fact]
    public void A_raise_needs_clear_misses_and_a_lower_a_stock_never_needed_and_over_stock()
    {
        ItemSafety now = new("a", "1", 0.9, 4, 4, July18);
        ItemCover Cover(int cuts, int missed, double needed) => new("a", "1", cuts, missed, 0.9, needed, 4);

        Assert.Equal(1 - 0.9 * 0.9, SafetySuggestions.ByChance(2, 1, 0.9), 12);
        Assert.Equal((0.0530, 0.0083, 0.0128), (Math.Round(SafetySuggestions.ByChance(9, 3, 0.9), 4), Math.Round(SafetySuggestions.ByChance(9, 4, 0.9), 4), Math.Round(SafetySuggestions.ByChance(10, 4, 0.9), 4)));
        SafetySuggestion raise = SafetySuggestions.Suggest(Cover(8, 4, 6.2), now, 100, 0, true, 85)!;
        Assert.Equal((SafetySuggestion.Raise, 7L, 300.0), (raise.Kind, raise.Floor, raise.Value));
        ScenarioOverlay floor = raise.Cell();
        Assert.Equal(("IWI", "WSAFE", "7", "stock_policy"), (floor.Table, floor.Column, floor.Value, floor.ReasonCode));
        Assert.Contains("not covered at 4 of 8 cutoff dates", floor.Note);
        Assert.Contains("short at the end of the lead time", floor.Note);

        Assert.Null(SafetySuggestions.Suggest(Cover(8, 3, 6.2), now, 100, 0, false, 85)); // by chance to one item in thirty
        Assert.Null(SafetySuggestions.Suggest(Cover(4, 4, 6.2), now, 100, 0, false, 85)); // too few cuts
        Assert.Null(SafetySuggestions.Suggest(Cover(8, 4, 3.5), now, 100, 0, false, 85)); // has more already

        SafetySuggestion lower = SafetySuggestions.Suggest(Cover(8, 0, 0), now, 100, 12, false, 85)!;
        Assert.Equal((SafetySuggestion.Lower, 85), (lower.Kind, lower.Level));
        Assert.Equal(-4 * (1 - Normal.Quantile(0.85) / Normal.Quantile(0.9)) * 100, lower.Value, 9);
        Assert.Equal((Overlays.ItemService, "85"), (lower.Cell().Table, lower.Cell().Value));
        Assert.Null(SafetySuggestions.Suggest(Cover(8, 0, 0), now, 100, 0, false, 85)); // not over stock
        Assert.Null(SafetySuggestions.Suggest(Cover(8, 0, 0.5), now, 100, 12, false, 85)); // it was needed once
        Assert.Null(SafetySuggestions.Suggest(Cover(8, 0, 0), now with { RecommendedServiceLevel = 0.85 }, 100, 12, false, 85)); // at the lowest already
    }
}
