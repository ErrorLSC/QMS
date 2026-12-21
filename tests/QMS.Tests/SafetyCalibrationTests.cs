using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Runs;

namespace QMS.Tests;

public sealed class SafetyCalibrationTests : IDisposable
{
    private static readonly DateOnly Early = new(2025, 1, 5), Late = new(2025, 3, 2), Split = new(2025, 2, 2);

    private readonly string _folder = Directory.CreateTempSubdirectory("qms-calibration-").FullName;

    public void Dispose()
    {
        Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
        Directory.Delete(_folder, recursive: true);
    }

    /// <summary>
    /// <paramref name="items"/> items of a group at a cut, aiming at 90 %: each with forecast 10 and safety stock 10, the
    /// first <paramref name="short"/> of them asked for <paramref name="asked"/> (25: covered from factor 1.5), the rest for 5.
    /// </summary>
    private static IEnumerable<BacktestRow> Group(DateOnly cut, string type, long lead, int items, int @short, string prefix = "i", double asked = 25) =>
        Enumerable.Range(0, items).Select(i => new BacktestRow(
            cut, $"{prefix}{i}", "1", type, "Active", lead, 10, 0, i < @short ? asked : 5, 0, 0.9, 10, i >= @short));

    [Fact]
    public void A_group_is_offered_a_factor_only_where_the_halves_agree_and_items_are_enough()
    {
        BacktestRow[] rows =
        [
            // Short by 20 % at both halves: 1.5 offered.
            .. Group(Early, "Intermittent Demand", 3, 40, 8), .. Group(Late, "Intermittent Demand", 3, 40, 8),
            // Short at the early half only: 1.5 against 0.5.
            .. Group(Early, "Intermittent Demand", 6, 40, 8), .. Group(Late, "Intermittent Demand", 6, 40, 0),
            // Always covered: the least, 0.5, though 0 would do.
            .. Group(Early, "Intermittent Demand", 12, 40, 0), .. Group(Late, "Intermittent Demand", 12, 40, 0),
            // Too few, counted once though at two cuts.
            .. Group(Early, "Steady Demand", 3, 20, 0), .. Group(Late, "Steady Demand", 3, 20, 0),
            // Not reached at twice the stock.
            .. Group(Early, "Seasonal Demand", 3, 40, 20, "s", 40), .. Group(Late, "Seasonal Demand", 3, 40, 20, "s", 40),
        ];
        Dictionary<(string, string), CalibrationGroup> by = SafetyCalibration.Of(rows.AsPolarsQueryable(), Split).ToDictionary(g => (g.DemandType, g.LeadBand));

        CalibrationGroup offered = by[("Intermittent Demand", "1-4")];
        Assert.Equal((40L, 40L, 40L, 1.5, 1.5, 1.5, null), (offered.Items, offered.EarlyItems, offered.LateItems, offered.Factor, offered.EarlyFactor, offered.LateFactor, offered.Withheld));
        Assert.Equal(0.8, offered.Covered, 9);
        Assert.Equal(0.9, offered.Aim, 9);
        Assert.Equal(1, offered.LateCovered!.Value, 9);
        Assert.Contains("disagree (1.50 against 0.50)", by[("Intermittent Demand", "5-8")].Withheld);
        Assert.Equal((0.5, null), (by[("Intermittent Demand", "9+")].Factor, by[("Intermittent Demand", "9+")].Withheld));
        Assert.Equal((20L, "Fewer than 30 items."), (by[("Steady Demand", "1-4")].Items, by[("Steady Demand", "1-4")].Withheld));
        Assert.Contains("not reached with 2 times", by[("Seasonal Demand", "1-4")].Withheld);
        Assert.Equal(
            [new("Intermittent Demand", "1-4", 1.5), new("Intermittent Demand", "9+", 0.5)],
            SafetyCalibration.Offered(by.Values.OrderBy(g => g.LeadBand)).OrderBy(f => f.LeadBand).ToList());
        Assert.Equal(["1-4", "1-4", "5-8", "5-8", "9+"], new long[] { 1, 4, 5, 8, 9 }.Select(SafetyCalibration.Band));
    }

    [Fact]
    public void The_safety_stock_takes_its_groups_factor_on_top_of_the_scale()
    {
        double[] weeks = [5, 1, 8, 2, 4, 6, 3, 5, 7, 2];
        DateOnly asOf = new(2025, 7, 18);
        DemandLine[] lines = [.. new[] { "a", "b" }.SelectMany(item => weeks.Index().Select(w => new DemandLine(item, "1", asOf.AddDays(-7 * w.Index), w.Item)))];
        DemandClass[] kinds = [.. new[] { "a", "b" }.Select(item => new DemandClass(item, "1", "Steady Demand", 10, 0, 1, null, null, "Active", asOf))];
        WarehouseItem[] items = [new("a", "1", 14, 0), new("b", "1", 70, 0)]; // 2 weeks and 10
        IQueryable<ItemSafety> Of(SafetyParams p) => SafetyStock.Of(
            lines.AsPolarsQueryable(), Array.Empty<Replacement>().AsPolarsQueryable(), kinds.AsPolarsQueryable(),
            new[] { new ItemCost("a", 10), new ItemCost("b", 10) }.AsPolarsQueryable(), items.AsPolarsQueryable(), asOf, p);

        List<ItemSafety> plain = [.. Of(new())];
        IQueryable<ItemSafety> query = Of(new() { Scale = 2, Calibration = [new("Steady Demand", "1-4", 1.5), new("Intermittent Demand", "9+", 3)] });
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        List<ItemSafety> calibrated = [.. query];
        Assert.Equal(Math.Round(plain[0].DynamicSafetyStock * 3 * 100) / 100, calibrated[0].DynamicSafetyStock, 9);
        Assert.Equal(Math.Round(plain[1].DynamicSafetyStock * 2 * 100) / 100, calibrated[1].DynamicSafetyStock, 9);
    }

    [Fact]
    public void Each_adoption_replaces_the_set_before_and_the_settings_take_the_one_in_force()
    {
        string file = Path.Combine(_folder, "overrides.db");
        SafetyCalibrations store = new(file);
        QmsConfig settings = QmsConfig.Parse("[overrides]\npath = \"overrides.db\"\n", Path.Combine(_folder, "qms.toml"));
        Assert.Null(store.Now());

        store.Set(null, [new("Steady Demand", "1-4", 1.2), new("Intermittent Demand", "9+", 0.8)], "manager@example.com");
        store.Set(null, [new("Intermittent Demand", "5-8", 1.1)], "boss@example.com");
        CalibrationSet now = store.Now()!;
        Assert.Equal(("boss@example.com", (long?)null), (now.By, now.Backtest));
        Assert.Equal([new GroupFactor("Intermittent Demand", "5-8", 1.1)], settings.SafetyParams.Calibration);
        Assert.Equal("Intermittent Demand 5-8 weeks ×1.1", PlanParameters.Find("safety.calibration")!.Of(settings));

        store.Set(null, [], "boss@example.com");
        Assert.Empty(settings.SafetyParams.Calibration);
        Assert.Equal("", PlanParameters.Find("safety.calibration")!.Of(settings));
        Assert.Empty(QmsConfig.Parse("").SafetyParams.Calibration);
    }
}
