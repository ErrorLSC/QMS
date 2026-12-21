using AngleSharp.Dom;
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

/// <summary>The Input pages: a scenario entered, tried and published, and what it left in production ended.</summary>
public sealed class InputPageTests : IDisposable
{
    private sealed record Line(string ITEMNUM, string Warehouse, string VendorCode, string TransportMode, string Plan, long OrderQty, DateOnly ArrivalDate);

    private sealed record Item(string ITEMNUM, string? IVEND, double? ISCST, double? NETWEIGHT_KG, string? RPFLAG = null, string? IDESC = null, string? CXPPLC = null, string? PGC = null);

    private sealed record WarehouseRow(string ITEMNUM, string Warehouse, long? WLEAD, long? WSAFE, long? MOQ, long? WLOTS);

    private sealed record Vendor(string VendorCode, string VendorName, string TransportMode, long? TransportLeadTimeDays, string? IS_ACTIVE, string? GlobalCode);

    private static readonly DateOnly Friday = new(2025, 7, 18);

    private readonly string _root = Directory.CreateTempSubdirectory("qms-input-").FullName;
    private readonly BunitContext _page = new();
    private QMS.Core.Accounts.Person _who = Someone.Admin;

    private string File => Path.Combine(_root, "overrides.db");
    private PlanLake Lake => new(Path.Combine(_root, "lake"));
    private ScenarioStore Store => _page.Services.GetRequiredService<ScenarioStore>();

    public InputPageTests()
    {
        System.IO.File.WriteAllText(Path.Combine(_root, "qms.toml"), "");
        Someone.AtDesk(_page.Services, Path.Combine(_root, "lake"), File, Path.Combine(_root, "qms.toml"), () => _who);
        _page.JSInterop.Mode = JSRuntimeMode.Loose;
        using DataFrame items = DataFrame.From<Item>([new("a", "v", 100, 2), new("b", "v", 10, 1), new("n", "v", 500, 1), new("free", "v", null, 1), new("old", "v", 10, 1, "Y")]), iwi = DataFrame.From<WarehouseRow>([new("a", "1", 30, 0, 1, 1), new("n", "1", 30, 0, 1, 1)]),
            vendors = DataFrame.From<Vendor>([new("v", "Valley Works", "Vessel", 30, "Y", "G"), new("v", "Valley Works", "Air", 7, "Y", "G"), new("w", "Wold", "Truck", 2, "Y", "W")]);
        Lake.Seed("IIM", items, byDay: false);
        Lake.Seed("IWI", iwi, byDay: false);
        Lake.Seed("VENDOR_MASTER", vendors, byDay: false);
        using DataFrame lines = Orders(10);
        Lake.Write(MrpTable.Name, lines, Friday);
    }

    public void Dispose()
    {
        _page.Dispose();
        PageWaits.DeleteFolder(_root);
    }

    private static DataFrame Orders(long quantity) => DataFrame.From<Line>([new("a", "1", "v", "Vessel", "Sea", quantity, Friday.AddDays(30))]);

    private static IElement Field(IRenderedComponent<InputScenarios> page, string label) => page.WaitForElement($"[aria-label='{label}']");

    private static string Kind(string name) => $"{InputKinds.All.ToList().FindIndex(k => k.Name == name)}";

    /// <summary>Presses a button once it is there: found and clicked in one go, so that the page cannot be drawn anew between the two.</summary>
    private static void Press<T>(IRenderedComponent<T> page, string text) where T : Microsoft.AspNetCore.Components.IComponent
    {
        page.WaitForState(() => page.FindAll("button").Count(b => b.TextContent.Trim() == text) == 1);
        page.InvokeAsync(() => Button(page, text).Click()).GetAwaiter().GetResult();
    }

    /// <summary>The same of the first of several that say it.</summary>
    private static void PressFirst<T>(IRenderedComponent<T> page, string text) where T : Microsoft.AspNetCore.Components.IComponent
    {
        page.WaitForState(() => page.FindAll("button").Any(b => b.TextContent.Trim() == text));
        page.InvokeAsync(() => page.FindAll("button").First(b => b.TextContent.Trim() == text).Click()).GetAwaiter().GetResult();
    }

    private static IElement Button<T>(IRenderedComponent<T> page, string text) where T : Microsoft.AspNetCore.Components.IComponent => page.FindAll("button").Single(b => b.TextContent.Trim() == text);

    private IRenderedComponent<InputScenarios> Open(long? scenario)
    {
        _page.Services.GetRequiredService<Microsoft.AspNetCore.Components.NavigationManager>().NavigateTo(scenario == null ? "input" : $"input?scenario={scenario}");
        IRenderedComponent<InputScenarios> page = _page.Render<InputScenarios>();
        page.WaitForElement("[aria-label='New scenario']");
        return page;
    }

    [Fact]
    public void Everything_a_scenario_may_set_can_be_entered()
    {
        InputKind[] cells = [.. InputKinds.All.Where(k => k.Table is not (InputKinds.RoutePriority or InputKinds.Forecast))];
        Assert.Equal(Overlays.Tables.SelectMany(t => t.Columns.Select(c => (t.Name, c))).Order(), cells.Select(k => (k.Table, k.Column)).Order());
        Assert.All(cells, k =>
        {
            OverlayTable table = Overlays.Of(k.Table)!;
            Assert.Equal(table.Key.Concat(table.Optional ?? []).Order(), k.Fields.Order());
            Assert.Equal(table.Optional ?? [], k.Optional ?? []);
        });
    }

    [Fact]
    public void A_scenario_is_made_and_given_days_with_a_reason_from_the_list()
    {
        IRenderedComponent<InputScenarios> page = Open(null);
        Field(page, "New scenario").Input("v is slow");
        Press(page, "Create");
        page.WaitForElement("[aria-label='Type']");
        Scenario made = Assert.Single(Store.List());

        Field(page, "Type").Change(Kind("Prepare days"));
        Field(page, "Vendor").Input("v");
        Field(page, "Value").Input("240");
        Assert.True(Button(page, "Add").HasAttribute("disabled")); // no reason yet
        Field(page, "Reason").Change("slower_service");
        Assert.Empty(page.FindAll("[aria-label='Details']")); // only Other is written out
        Field(page, "Item").Input("a");
        Press(page, "Add");
        page.WaitForAssertion(() => Assert.Contains("v, item a", page.Markup));
        KeptOverlay cell = Assert.Single(Store.Overlays(made.Id));
        Assert.Equal(("VENDOR_PREPARE[a, v].PrepareDays", "240", "Longer processing time at vendor", "slower_service"), (cell.Overlay.Cell, cell.Overlay.Value, cell.Overlay.Note, cell.Overlay.ReasonCode));

        // The transport days: their own reasons, and Other says what.
        Field(page, "Type").Change(Kind("Transport days"));
        Assert.Contains("Port congestion or strike", Field(page, "Reason").TextContent);
        Field(page, "Mode").Change("Air");
        Field(page, "Value").Input("9");
        Field(page, "Reason").Change("other");
        Assert.True(Button(page, "Add").HasAttribute("disabled"));
        Field(page, "Details").Input("a new forwarder");
        Press(page, "Add");
        // Taken: in the table, and the form ready for the next.
        page.WaitForAssertion(() => Assert.Equal((2, ""), (page.FindAll("button").Count(b => b.TextContent == "Remove"), Field(page, "Value").GetAttribute("value") ?? "")));
        Assert.Equal("a new forwarder", Store.Overlays(made.Id)[1].Overlay.Note);

        // What is wrong with an entry is said, and nothing is set.
        Field(page, "Vendor").Input("nobody");
        Field(page, "Value").Input("9");
        Press(page, "Add");
        page.WaitForAssertion(() => Assert.Contains("VENDOR_MASTER has no such row", page.Find("[role=alert]").TextContent));
        PressFirst(page, "Remove");
        page.WaitForAssertion(() => Assert.Single(Store.Overlays(made.Id)));
    }

    /// <summary>A scenario whose run orders 50 of a, as the chain would record it.</summary>
    private long Tried()
    {
        Scenario s = Store.Create("v is slow", null, "planner");
        Store.Set(s.Id, [new(Overlays.VendorPrepare, "a", null, "v", null, Overlays.PrepareDays, "240", null, "material"), new("IWI", "a", "1", null, null, "MOQ", "50", null, "terms")], new LakeWarehouse(Lake), "planner");
        s = Store.Running(s.Id);
        var (run, begun) = ScenarioLake.Begin(Lake, s, [.. Store.Overlays(s.Id).Select(o => o.Overlay)], "planner");
        using (DataFrame lines = Orders(50)) run.Overwrite(MrpTable.Name, lines);
        Store.Ran(s.Id, s.ChangedAt, begun);
        return s.Id;
    }

    [Fact]
    public void Tried_it_is_compared_and_published_and_what_it_left_is_ended_with_a_reason()
    {
        long id = Tried();
        DateOnly? told = null;
        _page.Services.GetRequiredService<PlannerDesk>().Changed += day => told = day;
        IRenderedComponent<InputScenarios> page = Open(id);
        page.WaitForAssertion(() => Assert.Contains("+4,000", page.Markup)); // 40 more at 100 yen
        Assert.Contains("submitted as ERP change requests", page.Markup);
        Field(page, "Days").Input("60");
        page.WaitForAssertion(() => Assert.Contains("until 2025-09-15", page.Markup));
        Press(page, "Publish");
        page.WaitForAssertion(() => Assert.Contains("Published as the plan of 2025-07-18. 1 override remains active until 2025-09-15.", page.Markup), TimeSpan.FromSeconds(30)); // in the background
        Assert.Contains("ERP change request", page.Find("[role=status]").TextContent);
        Assert.Equal(Friday, told);
        Assert.Equal(ScenarioStore.PublishedState, Store.Find($"{id}")!.State);
        Assert.Empty(page.FindAll("[aria-label='Type']")); // a record now
        using (DataFrame lines = Lake.ReadDay(MrpTable.Name, Friday, PlanLake.Tag(Friday))) Assert.Equal(50, lines.AsQueryable<Line>().ToList().Single().OrderQty);

        IRenderedComponent<InputOverrides> left = _page.Render<InputOverrides>();
        left.WaitForAssertion(() => Assert.Contains("Material shortage at vendor", left.Markup));
        left.WaitForAssertion(() => Assert.Contains("Plan of 2025-07-18", left.Find("[aria-label='Published plan']").TextContent));
        Press(left, "End");
        Assert.Equal("2025-07-19", left.Find("[aria-label='From']").GetAttribute("value"));
        Assert.True(Button(left, "End override").HasAttribute("disabled"));
        left.Find("[aria-label='Reason']").Change("back_to_normal");
        Press(left, "End override");
        left.WaitForAssertion(() => Assert.Equal((Friday.AddDays(1), "Situation back to normal"),
            new ProductionOverrides(File).List().Select(o => (o.EndedOn!.Value, o.EndNote!)).Single()));
    }

    [Fact]
    public void A_route_priority_is_entered_of_routes_there_are_and_taken_out_again()
    {
        Scenario s = Store.Create("by air", null, "planner");
        IRenderedComponent<InputScenarios> page = Open(s.Id);
        page.WaitForElement("[aria-label='Type']");
        Field(page, "Type").Change($"{InputKinds.All.ToList().FindIndex(k => k.Table == InputKinds.RoutePriority)}");
        Field(page, "Value").Input("1");
        Field(page, "Reason").Change("faster");
        Assert.True(Button(page, "Add").HasAttribute("disabled")); // of no route in particular
        Field(page, "Vendor").Input("w");
        Field(page, "Mode").Change("Truck");
        Field(page, "Item").Input("nothing");
        Press(page, "Add");
        page.WaitForAssertion(() => Assert.Contains("Item nothing does not exist in the item master", page.Find("[role=alert]").TextContent));
        Assert.Empty(Store.Priorities(s.Id));
        page.WaitForAssertion(() => Assert.False(Button(page, "Add").HasAttribute("disabled"))); // drawn once more when it is done
        Field(page, "Item").Input("a");
        Press(page, "Add");
        page.WaitForAssertion(() => Assert.Contains("w, Truck, item a", page.Markup));
        Assert.Equal("scenario 'by air': Faster than the planned route", Assert.Single(Store.Priorities(s.Id)).Why);
        Assert.DoesNotContain("scenario 'by air'", page.Markup);
        Press(page, "Remove");
        page.WaitForAssertion(() => Assert.Contains("No changes entered", page.Markup));
        Assert.Empty(Store.Priorities(s.Id));

        // Of a vendor and a mode that do not go together, or a warehouse without the item: refused by the store too.
        foreach (var (item, warehouse, vendor, mode) in new (string?, string?, string?, string?)[] { (null, null, "w", "Air"), (null, "9", null, null), ("b", "1", null, null) })
            Assert.Throws<ArgumentException>(() => Store.SetPriority(s.Id, item, warehouse, vendor, mode, 1, null, "planner", "faster", new LakeWarehouse(Lake)));
        Store.SetPriority(s.Id, "a", "1", "v", "Air", 1, null, "planner", "faster", new LakeWarehouse(Lake));
    }

    private void Forecast(params ItemForecast[] rows)
    {
        using DataFrame forecast = DataFrame.From<ItemForecast>(rows);
        Lake.Write(ForecastTable.Name, forecast, Friday);
    }

    [Fact]
    public void A_forecast_is_entered_for_months_beside_what_its_history_says()
    {
        // 7 a week: 1 a day, from Monday the 21st on.
        string weeks = "[" + string.Join(", ", Enumerable.Repeat("7.0", 26)) + "]";
        Forecast(new("a", "1", 28, Friday, "Steady Demand", weeks), new("b", "1", 0, Friday, DemandForecast.Empty, "[0, 0]"));
        Scenario s = Store.Create("a project", null, "planner");
        IRenderedComponent<InputScenarios> page = Open(s.Id);
        page.WaitForElement("[aria-label='Type']");
        Field(page, "Item").Input("a");
        Field(page, "Warehouse").Change("1");
        page.WaitForAssertion(() => Assert.Contains("<td>Statistical forecast</td>", page.Markup));
        Assert.Equal(["2025-07*", "2025-08", "2025-09"], page.FindAll("table").Single(t => t.TextContent.Contains("Statistical forecast")).QuerySelectorAll("th.num").Take(3).Select(h => h.TextContent));
        Assert.Equal(["11.0", "31.0", "30.0"], page.FindAll("table").Single(t => t.TextContent.Contains("Statistical forecast")).QuerySelectorAll("td.num").Take(3).Select(h => h.TextContent));
        Assert.DoesNotContain("Current plan", page.Markup);

        Field(page, "Value").Input("80");
        Field(page, "Reason").Change("project");
        Assert.True(Button(page, "Add").HasAttribute("disabled")); // from when to when?
        Field(page, "From").Change("2025-08");
        Field(page, "To").Change("2025-09");
        Press(page, "Add");
        page.WaitForAssertion(() => Assert.Contains("item a, warehouse 1, 2025-08 to 2025-09", page.Markup));
        ForecastAdjustment kept = Assert.Single(Store.Forecasts(s.Id));
        Assert.Equal((new DateOnly(2025, 8, 1), new DateOnly(2025, 9, 30), 80.0, "project"), (kept.From, kept.To, kept.Quantity, kept.ReasonCode));
        Assert.Contains("Customer project or campaign", page.Markup);

        // What cannot be: no forecast there, demand that counts elsewhere, months over, months taken.
        ScenarioDesk desk = _page.Services.GetRequiredService<ScenarioDesk>();
        string? Refused(string item, int from, int to) => desk.Set(Someone.Admin, s.Id, new NewForecast(item, "1", [.. ForecastBases.MonthsOf(new(2025, from, 1), new(2025, to, 1)).Select(m => new MonthPieces(m, 5))], null, null, "project", null));
        // Never ordered: the ERP has to know it, what it costs, and that the warehouse keeps it.
        Assert.Contains("Item zz does not exist", Refused("zz", 8, 8));
        Assert.Contains("Item free has no standard cost", Refused("free", 8, 8));
        Assert.Contains("old has been replaced", Refused("old", 8, 8));
        Assert.Contains("was replaced by another item", Refused("b", 8, 8));
        Assert.Contains("are in the past", Refused("a", 5, 6));
        Assert.Contains("already has a forecast for 2025-08 to 2025-09", Refused("a", 9, 10));
        Assert.Null(desk.Remove(Someone.Admin, s.Id, Assert.Single(desk.Open(s.Id)!.Foreseen)));
        Assert.Empty(Store.Forecasts(s.Id));
    }

    [Fact]
    public void A_new_products_forecast_is_worked_out_looked_at_and_taken_with_its_safety_stock()
    {
        string weeks = "[" + string.Join(", ", Enumerable.Repeat("7.0", 26)) + "]";
        Forecast(new ItemForecast("a", "1", 28, Friday, "Steady Demand", weeks));
        Scenario s = Store.Create("launch", null, "planner");
        IRenderedComponent<InputScenarios> page = Open(s.Id);
        page.WaitForElement("[aria-label='Type']");
        Field(page, "Item").Input("free");
        Field(page, "Warehouse").Change("1");
        page.WaitForAssertion(() => Assert.Contains("Item free has no standard cost", page.Markup));

        Field(page, "Item").Input("n");
        Field(page, "Item").Blur();
        page.WaitForAssertion(() => Assert.Contains("n is new at warehouse 1", page.Markup));
        Field(page, "From").Change("2025-08");
        Field(page, "To").Change("2025-10");
        Field(page, "Forecast method").Change(ForecastBasis.Total);
        Field(page, "Total quantity").Input("60");
        Field(page, "Distribution").Change(ForecastBasis.Rising);
        Field(page, "Reason").Change("new_product");
        Assert.True(Button(page, "Add").HasAttribute("disabled")); // not worked out yet
        Press(page, "Calculate");
        page.WaitForAssertion(() => Assert.Equal(["10", "20", "30"], new[] { "2025-08", "2025-09", "2025-10" }.Select(m => Field(page, $"Pieces in {m}").GetAttribute("value"))));
        Field(page, "Pieces in 2025-10").Input("35"); // the planner knows better
        Field(page, "Safety stock").Input("4");
        Press(page, "Add");
        page.WaitForAssertion(() => Assert.Contains("10 to 35 pieces per month, 65 in total", page.Markup));
        Assert.Contains("safety stock 4", page.Markup);
        Assert.Contains("New product (Total 60, increasing)", page.Markup);
        List<ForecastAdjustment> kept = Store.Forecasts(s.Id);
        Assert.Equal([10.0, 20, 35], kept.Select(f => f.Quantity));
        Assert.All(kept, f => Assert.Equal((4.0, new ForecastBasis(ForecastBasis.Total, Pieces: 60, Shape: ForecastBasis.Rising)), (f.Safety!.Value, f.Basis)));

        // Out of the same again: the change by hand is gone, the reason is said once.
        Press(page, "Recalculate");
        page.WaitForAssertion(() => Assert.Contains("10 to 30 pieces per month, 60 in total", page.Markup));
        Assert.All(Store.Forecasts(s.Id), f => Assert.Equal(("scenario 'launch': New product", 4.0), (f.Why, f.Safety!.Value)));
        Assert.Single(_page.Services.GetRequiredService<ScenarioDesk>().Open(s.Id)!.Foreseen);
        Press(page, "Remove");
        page.WaitForAssertion(() => Assert.Empty(Store.Forecasts(s.Id)));
    }

    [Fact]
    public void Changes_for_the_ERP_are_listed_downloaded_in_a_format_chosen_and_withdrawn_with_a_reason()
    {
        ScenarioDesk desk = _page.Services.GetRequiredService<ScenarioDesk>();
        Assert.Null(desk.Publish(Someone.Admin, Tried(), 30).Refusal);
        IRenderedComponent<InputRequests> page = _page.Render<InputRequests>();
        page.WaitForAssertion(() => Assert.Contains("New vendor terms", page.Markup));
        Assert.Contains("50 pieces", page.Markup);

        string Link() => page.Find("dialog a[download]").GetAttribute("href")!;
        Assert.Equal("requests/export?format=xlsx&settled=false", Link());
        page.Find("dialog input[value=json]").Change("json");
        page.WaitForAssertion(() => Assert.Equal("requests/export?format=json&settled=false", Link())); // drawn anew when the page gets to it
        using (DataFrame rows = ChangeRequests.Frame(desk.Requests(settled: false)))
        {
            Assert.Equal("PK"u8.ToArray(), ExportFile.Bytes(rows, "xlsx", "erp")[..2]); // an Excel file is a zip
            string csv = System.Text.Encoding.UTF8.GetString(ExportFile.Bytes(rows, "csv", "erp"));
            Assert.StartsWith("\uFEFFId,Scenario,Table", csv);
            Assert.Contains("IWI,a,1,,,MOQ,1,50,pending", csv);
            using System.Text.Json.JsonDocument json = System.Text.Json.JsonDocument.Parse(ExportFile.Bytes(rows, "json", "erp"));
            Assert.Equal("50", json.RootElement.EnumerateArray().Single().GetProperty("Requested").GetString());
        }

        Press(page, "Withdraw");
        page.Find("[aria-label='Reason']").Change("erp_keeps");
        Press(page, "Withdraw request");
        page.WaitForAssertion(() => Assert.Contains("No pending change requests", page.Markup));
        Assert.Equal((ChangeRequests.Withdrawn, "ERP value remains unchanged"), new ChangeRequests(File).List().Select(r => (r.State, r.Note!)).Single());
        page.Find("input[type=checkbox]").Change(true);
        page.WaitForAssertion(() => Assert.Contains("Withdrawn", page.Markup));
        page.WaitForAssertion(() => Assert.Equal("requests/export?format=json&settled=true", Link()));
    }

    [Fact]
    public void A_run_that_fails_says_why_and_leaves_the_desk_free()
    {
        long id = Tried();
        Store.Set(id, [new("IWI", "a", "1", null, null, "MOQ", "60", null, "terms")], new LakeWarehouse(Lake), "planner");
        IRenderedComponent<InputScenarios> page = Open(id);
        page.WaitForAssertion(() => Assert.Contains("The scenario has changed since the last run", page.Markup));
        Press(page, "Run again"); // no order history in this lake: the first step fails
        page.WaitForAssertion(() => Assert.Contains("The last simulation failed:", page.Find("[role=alert]").TextContent), TimeSpan.FromSeconds(30)); // the run fails in the background
        ScenarioDesk desk = _page.Services.GetRequiredService<ScenarioDesk>();
        Assert.NotNull(desk.Failure(id));
        Assert.Equal(ScenarioStore.Draft, Store.Find($"{id}")!.State);
        Assert.Null(desk.Discard(Someone.Admin, id)); // not held busy
    }

    [Fact]
    public void Without_its_settings_file_nothing_runs_or_is_published()
    {
        long id = Tried();
        System.IO.File.Delete(Path.Combine(_root, "qms.toml"));
        ScenarioDesk desk = _page.Services.GetRequiredService<ScenarioDesk>();
        Assert.Contains("run again since", desk.Publish(Someone.Admin, id, 30, Store.LastRun(id)!.RunAt.AddSeconds(-1)).Refusal); // not the run seen
        Assert.Contains("Settings file", desk.Publish(Someone.Admin, id, 30).Refusal);
        Assert.Equal(ScenarioStore.Computed, Store.Find($"{id}")!.State);
    }

    [Fact]
    public void Each_is_offered_what_they_may_do_with_a_scenario()
    {
        Scenario s = Store.Create("Longer sea", null, "planner");
        int Forms(QMS.Core.Accounts.Person who)
        {
            _who = who;
            _ = _page.Services.GetRequiredService<QMS.Web.Session>().Now;
            _page.Services.GetRequiredService<Microsoft.AspNetCore.Components.NavigationManager>().NavigateTo($"input?scenario={s.Id}");
            IRenderedComponent<InputScenarios> page = _page.Render<InputScenarios>();
            page.WaitForAssertion(() => Assert.Contains("Changes</h3>", page.Markup), TimeSpan.FromSeconds(20));
            Assert.Equal(who.May(QMS.Core.Accounts.Right.Scenarios), page.Markup.Contains(">Discard<"));
            return page.FindAll("form").Count;
        }
        Assert.Equal(0, Forms(Someone.Viewer));
        Assert.True(Forms(Someone.Planner) > 0);
    }
}
