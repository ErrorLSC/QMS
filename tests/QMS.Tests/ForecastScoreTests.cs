using Bunit;
using Microsoft.Extensions.DependencyInjection;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Scenarios;
using QMS.Core.Storage;
using QMS.Web;
using QMS.Web.Components.Pages;

namespace QMS.Tests;

/// <summary>The planners' forecasts measured once their months are over.</summary>
public sealed class ForecastScoreTests : IDisposable
{
    private sealed record Row(string LORD, string LLINE, string ITEMNUM, string Warehouse, DateOnly LODTE, DateOnly? LRDTE, double LQORD, string? SBSWKT, long IS_CHANGED, DateOnly? CHANGE_DATE, string? HCUST);

    private sealed record Item(string ITEMNUM, double? ISCST);

    private sealed record Bought(string ITEMNUM, string Warehouse, long OrderQty);

    /// <summary>The day the forecasts are published on, and that of the plan now: August and September are over, October is not.</summary>
    private static readonly DateOnly Cut = new(2025, 7, 18), Now = new(2025, 10, 10);

    private readonly string _root = Directory.CreateTempSubdirectory("qms-score-").FullName;
    private readonly BunitContext _page = new();

    private PlanLake Lake => new(Path.Combine(_root, "lake"));
    private ScenarioStore Store => _page.Services.GetRequiredService<ScenarioStore>();
    private ProductionOverrides Production => _page.Services.GetRequiredService<ProductionOverrides>();
    private ScenarioDesk Desk => _page.Services.GetRequiredService<ScenarioDesk>();

    /// <summary>In the plan of July, "a" has 7 a week by its history, 14 by the planners; "far" 7 a week, of which the plan saw only 6 weeks; "n" nothing.</summary>
    public ForecastScoreTests()
    {
        File.WriteAllText(Path.Combine(_root, "qms.toml"), "");
        QMS.Web.Web.AddDesk(_page.Services, Path.Combine(_root, "lake"), Path.Combine(_root, "overrides.db"), Path.Combine(_root, "qms.toml"));
        _page.JSInterop.Mode = JSRuntimeMode.Loose;
        int line = 0;
        Row Ordered(string item, DateOnly ordered, DateOnly wanted, double pieces) => new($"o{line++}", "1", item, "1", ordered, wanted, pieces, null, 0, null, "c");
        DateOnly August = new(2025, 8, 12), September = new(2025, 9, 9);
        using DataFrame orders = DataFrame.From<Row>([
            Ordered("a", new(2025, 6, 2), new(2025, 6, 2), 5), Ordered("a", August, August, 50),
            // Ordered in August for September, and one of the item it replaced.
            Ordered("a", August, September, 20), Ordered("old", September, September, 10),
            Ordered("a", new(2025, 10, 2), new(2025, 10, 2), 99), Ordered("n", August, August, 8), Ordered("far", August, August, 31), Ordered("far", September, September, 30)]),
            replaced = DataFrame.From<Replacement>([new("old", "a", "1", "Y")]), items = DataFrame.From<Item>([new("a", 100), new("far", 10), new("n", 10), new("old", 10)]);
        Lake.Seed("DEMANDHISTORY_RAW", orders, byDay: false);
        Lake.Seed("DPS", replaced, byDay: false);
        Lake.Seed("IIM", items, byDay: false);
        static string Weeks(double pieces, int weeks = 26) => System.Text.Json.JsonSerializer.Serialize(Enumerable.Repeat(pieces, weeks));
        Plan(Cut, [new("a", "1", 56, Cut, "Weighted Mean", Weeks(14), 28, Weeks(7), "why"), new("far", "1", 28, Cut, "Weighted Mean", Weeks(7, 6)), new("n", "1", 8, Cut, DemandForecast.ColdStart, Weeks(2), 0, Weeks(0), "why")]);
        // A later plan knows better: it is not asked.
        Plan(Now, [new("a", "1", 200, Now, "Weighted Mean", Weeks(50))]);
    }

    private void Plan(DateOnly day, ItemForecast[] forecasts)
    {
        using DataFrame rows = DataFrame.From<ItemForecast>(forecasts), bought = DataFrame.From<Bought>([new("a", "1", 1)]);
        Lake.Write(ForecastTable.Name, rows, day);
        Lake.Write(MrpTable.Name, bought, day); // whose days are those of the plans
    }

    public void Dispose()
    {
        _page.Dispose();
        PageWaits.DeleteFolder(_root);
    }

    private List<long> Publish(string name, string item, DateOnly day, DateOnly from, DateOnly to, double quantity, string reason = "project", double? safety = null)
    {
        Scenario s = Store.Create(name, null, "planner");
        List<MonthPieces> months = [];
        for (DateOnly m = from; m <= to; m = m.AddMonths(1)) months.Add(new(m, quantity));
        Store.SetForecast(s.Id, item, "1", months, null, safety, null, "planner", reason);
        Store.Published(s.Id, new(day, new Dictionary<string, long?>(), "planner", DateTime.UtcNow), 0, "planner");
        return [.. Production.MakeForecasts(s.Id, day, "planner").Select(f => f.Id).Order()];
    }

    private static DateOnly Month(int month) => new(2025, month, 1);

    private ScoredForecast Scored(string scenario)
    {
        (ForecastBook? book, string? refusal) = Desk.Scores();
        Assert.True(refusal == null, refusal);
        return Assert.Single(book!.Forecasts, f => f.Scenario == scenario);
    }

    [Fact]
    public void A_month_over_is_measured_against_what_came_beside_the_history_of_that_day()
    {
        Publish("project", "a", Cut, Month(8), Month(10), 62);
        ScoredForecast a = Scored("project");
        // August: 50 came, 62 foreseen, 31 by the history, a piece a day. September: 30, those wanted then and those of the item it replaced.
        Assert.Equal([(Month(8), new DateOnly(2025, 8, 31), 62, 31, 50), (Month(9), new DateOnly(2025, 9, 30), 62, 30, 30)],
            a.Score.Months.Select(m => (m.From, m.To, Math.Round(m.Foreseen, 6), Math.Round(m.Statistic!.Value, 6), m.Came)));
        // Off by 12 and 32, against 19 and 0: each month by itself.
        Assert.Equal((44.0, -25.0, ForecastVerdict.Worse, -2500.0, true), (a.Score.Off, Math.Round(a.Score.Gain, 6), a.Score.Verdict, Math.Round(a.Worth!.Value, 4), a.Running));
        Assert.Equal("A project or campaign of a customer", a.Reason);
    }

    [Fact]
    public void Ended_or_replaced_it_is_measured_on_the_days_it_counted()
    {
        List<long> first = Publish("first", "a", Cut, Month(8), Month(9), 31);
        // Published on a Friday, it plans from the Monday after: the 18th of August.
        Publish("second", "a", new(2025, 8, 15), Month(8), Month(8), 62);
        Production.EndForecasts(first, new(2025, 9, 11), "planner", null, "mistake");

        Assert.Equal([(Month(8), new DateOnly(2025, 8, 17), 17.0), (Month(9), new DateOnly(2025, 9, 10), 31 * 10 / 30.0)],
            Desk.Scores().Book!.Forecasts.Where(f => f.Scenario == "first").SelectMany(f => f.Score.Months).OrderBy(m => m.From).Select(m => (m.From, m.To, m.Foreseen)));
        ScoredMonth second = Assert.Single(Scored("second").Score.Months);
        Assert.Equal((new DateOnly(2025, 8, 18), 28.0, 0.0), (second.From, second.Foreseen, second.Came));
        // No plan of that day is kept: nothing to compare with.
        Assert.Equal((null, ForecastVerdict.None), (second.Statistic, Scored("second").Score.Verdict));
    }

    [Fact]
    public void A_new_product_and_the_months_the_plan_did_not_see_are_not_judged()
    {
        Publish("launch", "n", Cut, Month(8), Month(9), 8, "new_product", safety: 3);
        Publish("far", "far", Cut, Month(8), Month(9), 31);
        Assert.Equal((ForecastVerdict.New, 8.0, 16.0), (Scored("launch").Score.Verdict, Scored("launch").Score.Came, Scored("launch").Score.Foreseen));
        // Six weeks from the 21st of July end on the 31st of August.
        ForecastScore far = Scored("far").Score;
        Assert.Equal([31.0, null], far.Months.Select(m => m.Statistic is double s ? Math.Round(s, 6) : (double?)null));
        Assert.Equal((1, ForecastVerdict.Same), (far.Compared.Count, far.Verdict));
        Assert.Equal(["far"], Desk.Scores().Book!.Compared.Select(f => f.Scenario));
    }

    [Fact]
    public void Its_orders_are_found_natively()
    {
        IQueryable<DemandLine> lines = ForecastScores.Until(new[] { new DemandLine("a", "1", Cut, 1), new DemandLine("b", "1", Cut, 2), new DemandLine("a", "1", Now, 3) }.AsPolarsQueryable(), ["a"], Cut);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", lines.Explain());
        Assert.Equal(1, Assert.Single(lines.ToList()).LQORD);
    }

    [Fact]
    public void The_smallest_differences_are_none()
    {
        static ForecastScore Of(double foreseen, double statistic, double came) => new([new(1, Month(8), new(2025, 8, 31), foreseen, statistic, came)]);
        Assert.Equal(ForecastVerdict.Same, Of(3, 3.9, 3).Verdict);
        Assert.Equal(ForecastVerdict.Better, Of(3, 4, 3).Verdict);
        Assert.Equal(ForecastVerdict.Same, Of(100, 104, 100).Verdict);
        Assert.Equal(ForecastVerdict.Worse, Of(106, 100, 100).Verdict);
        Assert.Equal(ForecastVerdict.Worse, Of(1, 0, 0).Verdict); // nothing came
    }

    [Fact]
    public void The_page_says_whether_they_helped_and_shows_the_months()
    {
        IRenderedComponent<ForecastScorePage> page = _page.Render<ForecastScorePage>();
        page.WaitForAssertion(() => Assert.Contains("No forecast of a planner's has been published yet.", page.Markup));
        Publish("later", "a", Cut, Month(12), Month(12), 5);
        page = _page.Render<ForecastScorePage>();
        page.WaitForAssertion(() => Assert.Contains("1 forecast published, and no month of theirs is over", page.Markup));

        Publish("project", "a", Cut, Month(8), Month(8), 50);
        Publish("launch", "n", Cut, Month(8), Month(8), 8, "new_product", safety: 3);
        page = _page.Render<ForecastScorePage>();
        page.WaitForElement("[aria-label='Forecasts']");
        Assert.Contains("1,900 yen", page.Markup); // 19 pieces at 100
        Assert.Contains("So few say little", page.Markup);
        Assert.Contains("1 forecast more with no month over yet.", page.Markup);
        Assert.Equal(2, page.FindAll("[aria-label='Forecasts'] tbody tr").Count);
        Assert.Single(page.FindAll("[aria-label='Because'] tbody tr"));
        page.FindAll("button").First(b => b.TextContent == "Months").Click();
        page.WaitForAssertion(() => Assert.Contains("2025-08", page.Find("tr.month").TextContent));
    }
}
