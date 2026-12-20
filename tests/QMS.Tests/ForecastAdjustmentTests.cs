using Microsoft.Data.Sqlite;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Scenarios;
using QMS.Core.Storage;

namespace QMS.Tests;

public sealed class ForecastAdjustmentTests : IDisposable
{
    /// <summary>A Friday: the forecast begins on Monday the 21st.</summary>
    private static readonly DateOnly July18 = new(2025, 7, 18);

    private readonly string _root = Directory.CreateTempSubdirectory("qms-forecast-").FullName;

    private string File => Path.Combine(_root, "overrides.db");

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        Directory.Delete(_root, recursive: true);
    }

    private static ForecastAdjustment August(double quantity, string why = "why", string item = "a") => new(item, "1", new(2025, 8, 1), new(2025, 8, 31), quantity, why);

    private static IQueryable<ForecastWeek> Seven(params string[] items) =>
        items.SelectMany(i => Enumerable.Range(1, 8).Select(w => new ForecastWeek(i, "1", "Steady Demand", w, i == "none" ? null : 7))).AsPolarsQueryable();

    private static double?[] Weeks(IQueryable<ForecastWeek> forecast, string item) => [.. forecast.ToList().Where(f => f.ITEMNUM == item).OrderBy(f => f.Step).Select(f => f.Quantity is double q ? Math.Round(q, 6) : (double?)null)];

    [Fact]
    public void A_months_pieces_spread_over_its_days_and_the_other_days_keep_the_statistic()
    {
        // 310 in August are 10 a day. Weeks: 07-21, 07-28 (4 days of July, 3 of August), 08-04, 11, 18, 25 (whole), 09-01.
        IQueryable<ForecastWeek> adjusted = ForecastAdjustments.Apply(Seven("a", "b", "none"), [August(310), August(31, item: "none")], July18, 8);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", adjusted.Explain());
        Assert.Equal([7, 4 + 30, 70, 70, 70, 70, 7, 7], Weeks(adjusted, "a"));
        Assert.Equal([7, 7, 7, 7, 7, 7, 7, 7], Weeks(adjusted, "b"));
        Assert.Equal([null, 3, 7, 7, 7, 7, null, null], Weeks(adjusted, "none")); // no statistic: the planner's alone
        Assert.Equal(310, 30 + 4 * 70); // the month whole

        // To nothing; of two for the same days the first; none that reaches the horizon: the forecast as it was.
        Assert.Equal([7, 4, 0, 0, 0, 0, 7, 7], Weeks(ForecastAdjustments.Apply(Seven("a"), [August(0), August(310)], July18, 8), "a"));
        IQueryable<ForecastWeek> seven = Seven("a");
        Assert.Same(seven, ForecastAdjustments.Apply(seven, [new("a", "1", new(2026, 1, 1), new(2026, 1, 31), 5, "why")], July18, 8));
        Assert.Equal("one; two", ForecastAdjustments.Reasons([August(1, "one"), August(2, "two"), August(3, "one")], July18, 8)[("a", "1")]);
    }

    private sealed record Row(string LORD, string LLINE, string ITEMNUM, string Warehouse, DateOnly LODTE, DateOnly? LRDTE, double LQORD, string? SBSWKT, long IS_CHANGED, DateOnly? CHANGE_DATE, string? HCUST);

    [Fact]
    public void The_forecasts_table_keeps_the_statistic_beside_and_drops_it_when_the_adjustment_is_over()
    {
        using RawTables master = new(
            ("DEMANDHISTORY_RAW", DataFrame.From<Row>([.. Enumerable.Range(0, 60).SelectMany(w => new[] { "a", "b" }.Select(i => new Row($"{i}{w}", "1", i, "1", July18.AddDays(-7 * w), July18.AddDays(-7 * w), 5, null, 0, null, "c")))])),
            ("DPS", DataFrame.From<Replacement>([])));
        PlanLake lake = new(Path.Combine(_root, "lake"));
        LakeStore Store(params ForecastAdjustment[] adjustments) => new(lake, master, July18) { ForecastAdjustments = adjustments };
        DemandTypeTable.Update(Store(), July18, new DateTime(2025, 7, 18)).Dispose();
        Dictionary<string, ItemForecast> Rows()
        {
            using DataFrame rows = lake.ReadDay(ForecastTable.Name, July18, PlanLake.Draft);
            return rows.AsQueryable<ItemForecast>().ToList().ToDictionary(r => r.ITEMNUM);
        }

        ForecastTable.Update(Store(), July18);
        ItemForecast before = Rows()["a"], other = Rows()["b"];
        Assert.Null(before.StatisticSeriesJSON);

        Assert.Equal((0, 1), ForecastTable.Update(Store(August(310, "a project")), July18));
        ItemForecast a = Rows()["a"];
        Assert.Equal((before.ForecastSeriesJSON, before.Forecast_monthly, "a project"), (a.StatisticSeriesJSON, a.Statistic_monthly, a.AdjustedWhy));
        Assert.Contains("70.0, 70.0, 70.0, 70.0", a.ForecastSeriesJSON);
        Assert.Equal(other, Rows()["b"]);

        ForecastTable.Update(Store(), July18);
        Assert.Equal(before, Rows()["a"]);
    }

    [Fact]
    public void Published_they_hold_until_their_last_month_is_over_the_newest_first()
    {
        ScenarioStore store = new(File);
        ProductionOverrides production = new(File);
        long Publish(string name, double quantity, DateOnly day)
        {
            Scenario s = store.Create(name, null, "planner");
            Assert.Throws<ArgumentException>(() => store.SetForecast(s.Id, "a", "1", new(2025, 8, 1), new(2025, 9, 1), quantity, null, "planner")); // no reason
            Assert.Throws<ArgumentException>(() => store.SetForecast(s.Id, "a", "1", new(2025, 9, 1), new(2025, 8, 1), quantity, null, "planner", "project"));
            store.SetForecast(s.Id, "a", "1", new(2025, 8, 1), new(2025, 9, 1), quantity - 1, null, "planner", "project");
            store.SetForecast(s.Id, "a", "1", new(2025, 8, 1), new(2025, 9, 1), quantity, null, "planner", "project"); // again: the new one
            store.Published(s.Id, new(day, new Dictionary<string, long?>(), "planner", DateTime.UtcNow), 0, "planner");
            Assert.Throws<InvalidOperationException>(() => store.SetForecast(s.Id, "a", "1", new(2025, 10, 1), new(2025, 10, 1), 1, null, "planner", "project"));
            return Assert.Single(production.MakeForecasts(s.Id, day, "planner")).Id;
        }
        Publish("first", 40, July18);
        long second = Publish("second", 50, July18.AddDays(7));

        Assert.Empty(production.ForecastsOn(July18.AddDays(-1)));
        Assert.Equal([40.0], production.ForecastsOn(July18).Select(f => f.Quantity));
        Assert.Equal([50.0, 40], production.ForecastsOn(new(2025, 9, 30)).Select(f => f.Quantity));
        Assert.Empty(production.ForecastsOn(new(2025, 10, 1)));
        Assert.Equal("scenario 'first' until 2025-09-30: A project or campaign of a customer", production.ForecastsOn(July18).Single().Why);

        Assert.Throws<ArgumentException>(() => production.EndForecast(second, new(2025, 8, 15), "planner", null));
        production.EndForecast(second, new(2025, 8, 15), "planner", null, "mistake");
        Assert.Equal([40.0], production.ForecastsOn(new(2025, 8, 15)).Select(f => f.Quantity));
        Assert.Throws<InvalidOperationException>(() => production.EndForecast(second, new(2025, 8, 16), "planner", null, "mistake"));
    }
}
