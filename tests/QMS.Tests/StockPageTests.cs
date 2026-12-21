using Bunit;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Storage;
using QMS.Web;
using QMS.Web.Components.Pages;

namespace QMS.Tests;

/// <summary>The stock health page: stock on hand and on order against the most each item needs.</summary>
public sealed class StockPageTests : IDisposable
{
    private sealed record Master(string ITEMNUM, string? IDESC, double? ISCST);

    private static readonly DateOnly Friday = new(2025, 7, 18);

    private readonly string _root = Path.Combine(Path.GetTempPath(), $"qms-stock-{Guid.NewGuid():N}");
    private readonly BunitContext _page = new();
    private PlanLake Lake => new(Path.Combine(_root, "lake"));

    public StockPageTests()
    {
        Directory.CreateDirectory(_root);
        Someone.AtDesk(_page.Services, Path.Combine(_root, "lake"), Path.Combine(_root, "overrides.db"));
        _page.JSInterop.Mode = JSRuntimeMode.Loose;
        using DataFrame masters = DataFrame.From<Master>(Masters);
        Lake.Seed("IIM", masters, byDay: false);
        Lake.Write(MrpTable.Name, masters, Friday); // gives the days there are
    }

    public void Dispose()
    {
        _page.Dispose();
        PageWaits.DeleteFolder(_root);
    }

    private static readonly Master[] Masters = [new("a", "SEAL KIT", 100), new("b", "BUTTON BIT", 1_000), new("c", null, null)];

    /// <summary>a: 20 over by the week, none by its measured cycle; b: 3 over, never ordered; c: within its most.</summary>
    private static readonly StockLevel[] Levels =
    [
        new("a", "1", 30, 10, 5, 2, 1, 3, 15, 20, 20, 4, 13, 44, 0, Friday),
        new("b", "1", 13, 0, 0, 0, 0, 10, 10, 10, 3, 0, null, null, null, Friday),
        new("c", "2", 2, 0, 1, 1, 0, 1, 1, 2, 0, 52, 1, 2, 0, Friday),
    ];

    private static readonly DemandClass[] Kinds = [new("b", "1", "Intermittent Demand", 3, 0.9, null, null, null, "Dormant", Friday)];

    private IRenderedComponent<PlanStock> Show()
    {
        using (DataFrame rows = DataFrame.From<StockLevel>(Levels)) Lake.Write(StockHealth.Name, rows, Friday);
        using (DataFrame rows = DataFrame.From<DemandClass>(Kinds)) Lake.Write(DemandTypeTable.Name, rows, Friday);
        IRenderedComponent<PlanStock> page = _page.Render<PlanStock>();
        page.WaitForElement(".tiles b");
        return page;
    }

    // A page of the grid is filled out with empty rows.
    private static string[] Rows(IRenderedComponent<PlanStock> page) =>
        [.. page.FindAll("tbody tr").Select(r => string.Join(" | ", r.QuerySelectorAll("td").Select(d => d.TextContent.Trim()))).Where(r => r.Trim(' ', '|').Length > 0)];

    [Fact]
    public void Its_queries_run_in_the_engine()
    {
        using DataFrame levels = DataFrame.From<StockLevel>(Levels), masters = DataFrame.From<Master>(Masters), kinds = DataFrame.From<DemandClass>(Kinds);
        IQueryable<StockItem> whole = StockBook.Of(levels, masters, masters, kinds);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", whole.Explain());
        using StockBook book = new(Friday, whole.ToDataFrame());
        IQueryable<StockItem> over = StockBook.Filter(book.Items, true, "1", null);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", over.Explain());
        Assert.Equal(
        [
            new("b", "BUTTON BIT", "1", "Dormant", 13, 0, 0, 0, 10, 10, 3, 3_000, 13_000, null, 0, null, null, null, null),
            new StockItem("a", "SEAL KIT", "1", null, 30, 10, 5, 2, 3, 20, 20, 2_000, 4_000, 10, 4, 13, 44, 0, 0),
        ], over.ToList());
        Assert.Equal(new StockHealthTotal(3, 2, 0, 17_000, 5_000, 0), StockBook.Total(StockBook.Filter(book.Items, false, null, null)));
    }

    [Fact]
    public void Over_stock_is_shown_dearest_first_and_all_items_on_request()
    {
        IRenderedComponent<PlanStock> page = Show();
        Assert.Equal(["¥5,000", "¥0", "¥17,000"], page.FindAll(".tiles b").Select(b => b.TextContent));
        Assert.Equal(
            "b BUTTON BIT | 1 | 13.0 | 0.0 | 0.0 | 10.0 | 3.0 | 3,000 |  |  |  | Dormant\n"
            + "a SEAL KIT | 1 | 30.0 | 10.0 | 5.0 | 20.0 | 20.0 | 2,000 | 10.0 | 13.0 |  | ", string.Join("\n", Rows(page)));

        page.FindAll(".states button").Single(b => b.TextContent == "All items").Click();
        page.WaitForAssertion(() => Assert.Equal(3, Rows(page).Length));
        page.Find("[aria-label='Warehouse']").Change("2");
        page.WaitForAssertion(() => Assert.StartsWith("c | 2 | 2.0", Assert.Single(Rows(page))));
    }
}
