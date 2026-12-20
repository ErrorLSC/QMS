using System.Net;
using System.Net.Http.Json;
using Bunit;
using Microsoft.AspNetCore.Components;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Accounts;
using QMS.Core.Decisions;
using QMS.Core.Demand;
using QMS.Core.Runs;
using QMS.Core.Storage;
using QMS.Mock;
using QMS.Web.Components.Pages;

namespace QMS.Tests;

/// <summary>An item's data and how its order was come by, in a plan the command made.</summary>
public sealed class ItemDeskTests(MockEnvironment mock) : IClassFixture<MockEnvironment>, IDisposable
{
    private static readonly DateOnly Day = MockSettings.Default.AsOf;

    private readonly BunitContext _page = new();

    private string Lake => Path.Combine(mock.Root, "lake");
    private string Overrides => Path.Combine(mock.Root, "overrides.db");
    private string Settings => Path.Combine(mock.Root, "qms.toml");

    public void Dispose() => _page.Dispose();

    [Fact]
    public void Items_are_found_by_number_or_description_those_that_begin_so_first()
    {
        ItemFound[] items = [new("XAB1", null), new("AB2", "Seal"), new("Q9", "Drill ab rod"), new("Z", "other")];
        IQueryable<ItemFound> found = ItemDesk.Found(items.AsPolarsQueryable(), "AB");
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", found.Explain());
        Assert.Equal(["AB2", "Q9", "XAB1"], found.ToList().Select(i => i.ITEMNUM));
    }

    [Theory]
    [InlineData("prepare VendorStats, transport Stats", "Preparation: measured for the vendor; transport: measured from deliveries")]
    [InlineData("prepare Stats, transport Override (scenario 'x': note)", "Preparation: measured from deliveries; transport: entered by a planner (scenario 'x': note)")]
    public void Where_a_lead_time_is_from_is_said_in_words(string kept, string said) => Assert.Equal(said, ItemPage.LeadSource(kept));

    [Fact]
    public async Task The_derivation_adds_up_for_every_order_of_the_plan()
    {
        Assert.True(mock.ExitCode == 0, mock.Output);
        _page.JSInterop.Mode = JSRuntimeMode.Loose;
        Someone.AtDesk(_page.Services, Lake, Overrides, Settings, () => Someone.Viewer);
        ItemDesk desk = _page.Services.GetRequiredService<ItemDesk>();
        PlanLake lake = new(Lake);
        List<SmartOrder> orders;
        using (DataFrame kept = lake.Published(MrpTable.Name, Day)!) orders = kept.AsQueryable<SmartOrder>().ToList();
        var items = orders.GroupBy(o => (o.ITEMNUM, o.Warehouse)).Select(g => (g.Key, Lines: g.ToList(), Order: OrderDerivation.Of([.. g])!)).ToList();
        Assert.NotEmpty(items);
        MrpParams rules = QmsConfig.Load(Settings).MrpParams;
        Assert.All(items, i =>
        {
            // The stock is kept in whole pieces: each of the two may be off by less than one.
            Assert.InRange(i.Order.Demand + i.Order.SafetyStock - i.Order.Available - i.Order.OnOrder - i.Order.Net, -2, 2);
            Assert.Equal(i.Lines.Sum(l => l.OrderQty), i.Order.Quantity);
            // Bought from vendors and needed: the quantity is MRP's own, by sea and by air together.
            if (i.Order.Net > 0 && i.Lines.All(l => l.Plan != SmartMrp.Transfer)) Assert.Equal(Mrp.Quantity(i.Order.Net, i.Order.MOQ, 1, rules), i.Order.Quantity);
            if (i.Order.Net > 0 && i.Lines.All(l => l.Plan != SmartMrp.Transfer)) Assert.NotEqual(OrderDerivation.Adjusted, i.Order.Rounding);
        });

        // What the demand is made of: the plan's own forecast, less what orders consumed, and never less than that leaves.
        Dictionary<(string, string), double[]> series;
        using (DataFrame forecasts = lake.Published(ForecastTable.Name, Day)!)
            series = forecasts.AsQueryable<ItemForecast>().ToList().ToDictionary(f => (f.ITEMNUM, f.Warehouse), f => System.Text.Json.JsonSerializer.Deserialize<double[]>(f.ForecastSeriesJSON)!);
        ILookup<(string, string), NettedWeek> netted;
        using (DataFrame weeks = lake.Published(Netting.Name, Day)!) netted = weeks.AsQueryable<NettedWeek>().ToList().ToLookup(w => (w.ITEMNUM, w.Warehouse));
        var split = items.Select(i => (i.Key, Order: i.Order.SplitBy([.. netted[i.Key]]))).Where(i => i.Order.Split != null).ToList();
        Assert.Contains(split, i => i.Order.Split!.Consumed > 1);
        Assert.Contains(split, i => i.Order.Split!.Besides > 1);
        Assert.All(split, i =>
        {
            DemandSplit s = i.Order.Split!;
            double[] weekly = series.GetValueOrDefault(i.Key, []);
            Assert.Equal(weekly.Take(i.Order.LeadWeeks!.Value).Sum(), s.Forecast, 0.01 * (i.Order.LeadWeeks.Value + 1)); // the series is kept to the hundredth
            Assert.True(s.Consumed > -0.01 && s.Besides > -0.01, $"{i.Key}: {s}");
            Assert.Equal(i.Order.Demand, s.Forecast - s.Consumed + s.Besides, 6);
        });

        // One of them, whole.
        var one = items.First(i => i.Order.Net > 0 && i.Lines.Any(l => l.Plan is SmartMrp.Sea or SmartMrp.Main));
        ItemBook book = desk.Open(one.Key.ITEMNUM, one.Key.Warehouse)!;
        Assert.Equal((Day, one.Key.ITEMNUM, one.Key.Warehouse, one.Order.Quantity, one.Order.Net), (book.Day, book.ITEMNUM, book.Warehouse, book.Order!.Quantity, book.Order.Net));
        Assert.Contains(book.Routes, r => r.Excluded == null && r.LeadDays == book.Order.LeadDays);
        Assert.Equal(one.Order.SafetyStock, book.Safety!.Taken, 9);
        Assert.Equal(ItemDesk.MonthsShown, book.Demand!.Months.Count);
        Assert.Equal(one.Lines[0].DemandType, book.Demand.DemandType);
        Assert.Null(desk.Open("no such item"));
        Assert.Contains(desk.Search(one.Key.ITEMNUM.ToLowerInvariant()), i => i.ITEMNUM == one.Key.ITEMNUM);
        Assert.Empty(desk.Search("x"));

        // On the page, found by its number and by the link.
        IRenderedComponent<ItemPage> page = _page.Render<ItemPage>();
        page.Find("input[type=search]").Input(one.Key.ITEMNUM);
        page.Find("form").Submit();
        NavigationManager navigation = _page.Services.GetRequiredService<NavigationManager>();
        page.WaitForAssertion(() => Assert.Contains($"items?item={Uri.EscapeDataString(one.Key.ITEMNUM)}", navigation.Uri), TimeSpan.FromSeconds(20));
        navigation.NavigateTo($"items?item={Uri.EscapeDataString(one.Key.ITEMNUM)}&warehouse={one.Key.Warehouse}");
        IRenderedComponent<ItemPage> shown = _page.Render<ItemPage>();
        shown.WaitForElement("[aria-label='Order calculation']", TimeSpan.FromSeconds(20));
        Assert.Contains("= Requirement", shown.Markup);
        Assert.Contains("STKOH_IWI_AVAIL", shown.Markup);
        Assert.NotEmpty(shown.FindAll("[aria-label='Supply routes'] tbody tr"));
        navigation.NavigateTo("items?item=nothing");
        IRenderedComponent<ItemPage> none = _page.Render<ItemPage>();
        none.WaitForAssertion(() => Assert.Contains("Item nothing does not exist", none.Markup), TimeSpan.FromSeconds(20));

        using WebApplicationFactory<Program> api = new WebApplicationFactory<Program>().WithWebHostBuilder(b => b.UseSetting("Qms:Lake", Lake).UseSetting("Qms:Overrides", Overrides).UseSetting("Qms:Settings", Settings));
        HttpClient viewer = api.Asking(Overrides, Role.Viewer);
        ItemBook same = (await viewer.GetFromJsonAsync<ItemBook>($"/api/item?number={Uri.EscapeDataString(one.Key.ITEMNUM)}&warehouse={one.Key.Warehouse}"))!;
        Assert.Equal((book.Order.Net, book.Order.Quantity), (same.Order!.Net, same.Order.Quantity));
        Assert.Equal(HttpStatusCode.NotFound, (await viewer.GetAsync("/api/item?number=nothing")).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await viewer.GetAsync("/api/items?search=x")).StatusCode);
    }

    [Fact]
    public void An_item_without_anything_planned_is_shown_all_the_same()
    {
        Assert.True(mock.ExitCode == 0, mock.Output);
        _page.JSInterop.Mode = JSRuntimeMode.Loose;
        Someone.AtDesk(_page.Services, Lake, Overrides, Settings, () => Someone.Viewer);
        PlanLake lake = new(Lake);
        using DataFrame classes = lake.Published(DemandTypeTable.Name, Day)!, items = new LakeWarehouse(lake).Read("IIM", "ITEMNUM", "IDESC");
        HashSet<string> planned = [.. classes.AsQueryable<DemandClass>().Select(c => c.ITEMNUM).ToList()];
        string idle = items.AsQueryable<ItemFound>().Select(i => i.ITEMNUM).ToList().First(i => !planned.Contains(i));
        ItemBook book = _page.Services.GetRequiredService<ItemDesk>().Open(idle)!;
        Assert.Equal((null, null), (book.Order, book.Demand));
        _page.Services.GetRequiredService<NavigationManager>().NavigateTo($"items?item={Uri.EscapeDataString(idle)}");
        IRenderedComponent<ItemPage> page = _page.Render<ItemPage>();
        page.WaitForAssertion(() => Assert.Contains("is not planned", page.Markup), TimeSpan.FromSeconds(20));
    }
}
