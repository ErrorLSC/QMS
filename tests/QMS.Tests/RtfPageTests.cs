using Bunit;
using Microsoft.Data.Sqlite;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Storage;
using QMS.Web;
using QMS.Web.Components.Pages;

namespace QMS.Tests;

/// <summary>The return to forecast's page: what is missed, when, of what and why.</summary>
public sealed class RtfPageTests : IDisposable
{
    private sealed record Master(string ITEMNUM, string? IDESC);

    private static readonly DateOnly Friday = new(2025, 7, 18), Week1 = new(2025, 7, 21), Week2 = new(2025, 7, 28);

    private readonly string _root = Path.Combine(Path.GetTempPath(), $"qms-rtf-{Guid.NewGuid():N}");
    private readonly BunitContext _page = new();
    private PlanLake Lake => new(Path.Combine(_root, "lake"));

    public RtfPageTests()
    {
        Directory.CreateDirectory(_root);
        Web.Web.AddDesk(_page.Services, Path.Combine(_root, "lake"), Path.Combine(_root, "overrides.db"));
        _page.JSInterop.Mode = JSRuntimeMode.Loose;
        using DataFrame masters = DataFrame.From<Master>([new("a", "SEAL KIT"), new("b", "BUTTON BIT"), new("c", null)]);
        Lake.Seed("IIM", masters, byDay: false);
        Lake.Write(MrpTable.Name, masters, Friday); // gives the days there are
    }

    public void Dispose()
    {
        _page.Dispose();
        SqliteConnection.ClearAllPools();
        Directory.Delete(_root, recursive: true);
    }

    /// <summary>a: 4 of 10 late in week 1, all of 10 in week 2 by an order to come; b: 5 of 5 with nothing planned in week 2; c: all on hand.</summary>
    private static readonly RtfWeek[] Weeks =
    [
        new("a", "5", Week1, 1, 10, 3, 7, 10, 6, 0, 0, 0, 4, new(2025, 8, 20), 0, 6, 4, 400), new("a", "5", Week2, 2, 10, 0, 10, 10, 0, 0, 0, 10, 0, null, 0, 10, 0, 0),
        new("b", "6", Week2, 2, 5, 0, 5, 5, 0, 0, 0, 0, 0, null, 5, 0, 5, 5_000), new("c", "5", Week1, 1, 20, 0, 20, 20, 20, 0, 0, 0, 0, null, 0, 20, 0, 0),
    ];

    private IRenderedComponent<PlanRtf> Show()
    {
        using (DataFrame rows = DataFrame.From<RtfWeek>(Weeks)) Lake.Write(ReturnToForecast.Name, rows, Friday);
        IRenderedComponent<PlanRtf> page = _page.Render<PlanRtf>();
        page.WaitForElement(".item");
        return page;
    }

    private static string[] Items(IRenderedComponent<PlanRtf> page) => [.. page.FindAll(".item b").Select(b => b.TextContent)];

    private static string[] Tiles(IRenderedComponent<PlanRtf> page) => [.. page.FindAll(".tiles b").Select(b => b.TextContent)];

    [Fact]
    public void Its_queries_run_in_the_engine()
    {
        using DataFrame rtf = DataFrame.From<RtfWeek>(Weeks), masters = DataFrame.From<Master>([new("a", "SEAL KIT"), new("b", "BUTTON BIT"), new("c", null)]);
        IQueryable<PromiseWeek> whole = PromiseBook.Of(rtf, masters);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", whole.Explain());
        using PromiseBook book = new(Friday, whole.ToDataFrame());
        IQueryable<PromiseWeek> seals = PromiseBook.Filter(book.Weeks, "5", " seal");
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", PromiseBook.Items(seals, missing: true).Explain());
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", PromiseBook.Gaps(seals).Explain());
        Assert.Equal([new PromiseItem("a", "SEAL KIT", "5", 20, 16, 4, 0, 4, 400, Week1, new(2025, 8, 20))], PromiseBook.Items(seals, missing: true).ToList());
        Assert.Equal(new PromiseTotal(20, 16, 6, 4, 400), PromiseBook.Total(seals));
        Assert.Equal(new PromiseTotal(0, 0, 0, 0, 0), PromiseBook.Total(PromiseBook.Filter(book.Weeks, null, "none")));
    }

    [Fact]
    public void What_is_missed_is_shown_dearest_first_by_week_and_item()
    {
        IRenderedComponent<PlanRtf> page = Show();
        Assert.Equal(["b", "a"], Items(page));
        Assert.Equal(["80.0%", "9", "¥5,400", "28%"], Tiles(page)); // 36 of 45; 10 of the 36 by an order to come
        Assert.Equal(["Week of 2025-07-21: 4.0 late, 0.0 with nothing planned", "Week of 2025-07-28: 0.0 late, 5.0 with nothing planned"],
            page.FindAll(".columns button").Select(b => b.GetAttribute("aria-label")));

        page.FindAll(".columns button")[0].Click(); // the first week alone
        page.WaitForAssertion(() => Assert.Equal(["a"], Items(page)));
        Assert.Equal(["86.7%", "4", "¥400", "0%"], Tiles(page));
        page.FindAll(".columns button")[0].Click(); // and all again
        page.FindAll("button").Single(b => b.TextContent == "All items").Click();
        page.WaitForAssertion(() => Assert.Equal(["b", "a", "c"], Items(page)));

        page.FindAll(".item")[1].Click();
        page.WaitForAssertion(() => Assert.Contains("SEAL KIT, warehouse 5", page.Find("aside").TextContent));
        Assert.Contains("4.0 by 2025-08-20", page.Find("aside").TextContent);
    }

    [Fact]
    public void A_plan_without_it_says_so()
    {
        IRenderedComponent<PlanRtf> page = _page.Render<PlanRtf>();
        page.WaitForAssertion(() => Assert.Contains("run it again", page.Markup));
    }
}
