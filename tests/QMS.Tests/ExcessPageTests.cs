using Bunit;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Storage;
using QMS.Web;
using QMS.Web.Components.Pages;

namespace QMS.Tests;

/// <summary>The excess page: supply no demand within the horizon uses, by its reason.</summary>
public sealed class ExcessPageTests : IDisposable
{
    private sealed record Master(string ITEMNUM, string? IDESC, double? ISCST);

    private static readonly DateOnly Friday = new(2025, 7, 18);

    private readonly string _root = Path.Combine(Path.GetTempPath(), $"qms-excess-{Guid.NewGuid():N}");
    private readonly BunitContext _page = new();
    private PlanLake Lake => new(Path.Combine(_root, "lake"));

    public ExcessPageTests()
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

    /// <summary>a: forecast 26 over the horizon, 4 on hand beyond it; b: no demand, 3 on hand and a PO line of 2; c: a planned order's lot of 5.</summary>
    private static readonly Peg[] Pegs =
    [
        new("a", "1", Pegging.Forecast, "W01", Friday.AddDays(3), Pegging.OnHandSupply, "", "", Friday, 26, 0),
        new("a", "1", "", Pegging.StockBeyondDemand, null, Pegging.OnHandSupply, "", "", Friday, 4, null),
        new("b", "1", "", Pegging.NoDemand, null, Pegging.OnHandSupply, "", "", Friday, 3, null),
        new("b", "1", "", Pegging.NoDemand, null, Pegging.PoLine, "P1|1", "v1", Friday.AddDays(20), 2, null),
        new("c", "2", Pegging.Order, "o|1", Friday.AddDays(9), Pegging.Planned, "v2|Courier", "v2", Friday.AddDays(9), 1, 0),
        new("c", "2", "", Pegging.LotSize, null, Pegging.Planned, "v2|Courier", "v2", Friday.AddDays(9), 5, null),
    ];

    private static readonly DemandClass[] Kinds = [new("b", "1", "Intermittent Demand", 3, 0.9, null, null, null, "Dormant", Friday)];

    private IRenderedComponent<PlanExcess> Show()
    {
        using (DataFrame rows = DataFrame.From<Peg>(Pegs)) Lake.Write(Pegging.Name, rows, Friday);
        using (DataFrame rows = DataFrame.From<DemandClass>(Kinds)) Lake.Write(DemandTypeTable.Name, rows, Friday);
        IRenderedComponent<PlanExcess> page = _page.Render<PlanExcess>();
        page.WaitForElement(".excess-reasons button");
        return page;
    }

    private static string[] Items(IRenderedComponent<PlanExcess> page) => [.. page.FindAll("tbody tr").Select(r => string.Join(" | ", r.QuerySelectorAll("td").Select(d => d.TextContent.Trim()))).Where(r => r.Trim(' ', '|').Length > 0)]; // a page of the grid is filled out with empty rows

    [Fact]
    public void Its_queries_run_in_the_engine()
    {
        using DataFrame pegs = DataFrame.From<Peg>(Pegs), masters = DataFrame.From<Master>(Masters), kinds = DataFrame.From<DemandClass>(Kinds);
        IQueryable<ExcessRow> whole = ExcessBook.Of(pegs, masters, masters, kinds, 26);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", whole.Explain());
        using ExcessBook book = new(Friday, whole.ToDataFrame());
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", ExcessBook.Totals(ExcessBook.Filter(book.Rows, null, "1", "bit")).Explain());
        Assert.Equal(
        [
            new("b", "BUTTON BIT", "1", Pegging.NoDemand, Pegging.OnHandSupply, "", Friday, 3, 3_000, "Dormant", null),
            new("b", "BUTTON BIT", "1", Pegging.NoDemand, Pegging.PoLine, "P1|1", Friday.AddDays(20), 2, 2_000, "Dormant", null),
            new("a", "SEAL KIT", "1", Pegging.StockBeyondDemand, Pegging.OnHandSupply, "", Friday, 4, 400, null, 4.0), // 4 at 1 a week
            new ExcessRow("c", null, "2", Pegging.LotSize, Pegging.Planned, "v2|Courier", Friday.AddDays(9), 5, 0, null, null),
        ], ExcessBook.Filter(book.Rows, null, null, null).ToList());
        Assert.Equal([new ExcessTotal(Pegging.NoDemand, 2, 5, 5_000)], ExcessBook.Totals(ExcessBook.Filter(book.Rows, null, "1", "bit")).ToList());
    }

    [Fact]
    public void Each_reason_is_a_tile_dearest_first_and_choosing_one_shows_its_lines_only()
    {
        IRenderedComponent<PlanExcess> page = Show();
        Assert.Equal(["No demand¥5,0005 pieces, 2 lines", "Stock beyond horizon demand¥4004 pieces, 1 lines", "Lot size (MOQ or rounding)¥05 pieces, 1 lines"],
            page.FindAll(".excess-reasons button").Select(b => b.TextContent));
        Assert.Equal(4, Items(page).Length);

        page.FindAll(".excess-reasons button").First(b => b.TextContent.StartsWith("Stock", StringComparison.Ordinal)).Click();
        page.WaitForAssertion(() => Assert.Equal("a SEAL KIT | 1 | Stock beyond horizon demand | stock | 4.0 | 400 | 4.0 | ", Assert.Single(Items(page))));
        page.Find("[aria-label='Warehouse']").Change("2");
        page.WaitForAssertion(() => Assert.Contains("No matching excess.", page.Markup));
    }
}
