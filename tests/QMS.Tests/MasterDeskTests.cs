using System.Net;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using Bunit;
using Microsoft.AspNetCore.Components.Forms;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Polars.CSharp;
using QMS.Core.Accounts;
using QMS.Core.Bins;
using QMS.Core.Decisions;
using QMS.Core.Demand;
using QMS.Core.Route;
using QMS.Core.Scenarios;
using QMS.Core.Storage;
using QMS.Web;
using QMS.Web.Components.Pages;

namespace QMS.Tests;

/// <summary>What the command line alone could do once: the exceptions' words, standing priorities, bins, the buyers' orders, a file of changes. At the desks, the pages and the API.</summary>
public sealed class MasterDeskTests : IDisposable
{
    private sealed record Item(string ITEMNUM, string? IVEND, double? ISCST, double? NETWEIGHT_KG, string? RPFLAG = null, string? IDESC = null, string? CXPPLC = null, string? PGC = null);

    private sealed record Kept(string ITEMNUM, string Warehouse, long? WLEAD, long? WSAFE, long? MOQ, long? WLOTS);

    private sealed record Vendor(string VendorCode, string VendorName, string TransportMode, long? TransportLeadTimeDays, string? IS_ACTIVE, string? GlobalCode);

    private sealed record Fed(string? ITEMNUM, string? Warehouse, string? VendorCode, string? TransportMode, long? Priority);

    private static readonly DateOnly Friday = new(2025, 7, 18);

    private readonly string _root = Directory.CreateTempSubdirectory("qms-master-").FullName;
    private readonly BunitContext _page = new();
    private Person _who = Someone.Admin;

    private string File => Path.Combine(_root, "overrides.db");
    private PlanLake Lake => new(Path.Combine(_root, "lake"));

    public MasterDeskTests()
    {
        System.IO.File.WriteAllText(Path.Combine(_root, "qms.toml"), "");
        Someone.AtDesk(_page.Services, Path.Combine(_root, "lake"), File, Path.Combine(_root, "qms.toml"), () => _who);
        _page.JSInterop.Mode = JSRuntimeMode.Loose;
        _page.JSInterop.SetupModule(_ => true).Mode = JSRuntimeMode.Loose;
        using DataFrame items = DataFrame.From<Item>([new("a", "v", 100, 2), new("b", "v", 10, 1), new("c", "v", 10, 1)]), iwi = DataFrame.From<Kept>([new("a", "1", 30, 0, 1, 1), new("b", "1", 30, 0, 1, 1)]),
            vendors = DataFrame.From<Vendor>([new("v", "Valley Works", "Vessel", 30, "Y", "G"), new("v", "Valley Works", "Air", 7, "Y", "G"), new("w", "Wold", "Truck", 2, "Y", "W")]),
            bins = DataFrame.From<Bin>([new("1", "A01", 0, 0, 0), new("1", "A02", 1, 0, 0), new("1", "B01", 2, 0, 0)]), fed = DataFrame.From<Fed>([new(null, null, "v", "Air", 2)]),
            orders = DataFrame.From<SmartOrder>([.. new[] { ("a", 10L), ("b", 5L) }.Select(l => new SmartOrder(
                l.Item1, "1", "v", "Vessel", "Sea", l.Item2, 60, Friday.AddDays(60), null, "Y", null, null, "Steady Demand", "Active", 0, 0, 0, 0, 0, 1, "SEAL", "P", Friday))]);
        Lake.Seed("IIM", items, byDay: false);
        Lake.Seed("IWI", iwi, byDay: false);
        Lake.Seed("VENDOR_MASTER", vendors, byDay: false);
        Lake.Seed("ILM", bins, byDay: false);
        Lake.Seed(RoutePriorities.Table, fed, byDay: false);
        Lake.Write(MrpTable.Name, orders, Friday);
    }

    public void Dispose()
    {
        _page.Dispose();
        PageWaits.DeleteFolder(_root);
    }

    private T The<T>() where T : notnull => _page.Services.GetRequiredService<T>();

    private IRenderedComponent<T> Page<T>(Person who) where T : Microsoft.AspNetCore.Components.IComponent
    {
        _who = who;
        _ = The<Session>().Now; // as a page of their own would begin
        return _page.Render<T>();
    }

    private static AngleSharp.Dom.IElement Button<T>(IRenderedComponent<T> page, string text) where T : Microsoft.AspNetCore.Components.IComponent => page.FindAll("button").Single(b => b.TextContent.Trim() == text);

    private WebApplicationFactory<Program> Api() => new WebApplicationFactory<Program>().WithWebHostBuilder(b =>
        b.UseSetting("Qms:Lake", Path.Combine(_root, "lake")).UseSetting("Qms:Overrides", File).UseSetting("Qms:Settings", Path.Combine(_root, "qms.toml")));

    private void Decide(string item, long quantity, string? reason = null) =>
        Assert.Null(The<Worklist>().Decide(new(new(Friday, item, "1", "v", "Vessel"), quantity, reason, null), null, "planner").Refusal);

    [Fact]
    public void A_manager_words_the_exceptions_and_each_change_is_kept()
    {
        CauseDesk desk = The<CauseDesk>();
        string code = PlanExceptions.NoRoute;
        Assert.Contains("Required role: Manager", desk.Save(Someone.Planner, code, "x", null).Refusal);
        Assert.NotNull(desk.Events(Someone.Planner).Refusal);
        Assert.Contains("Unknown exception cause", desk.Save(Someone.Manager, "NONE", "x", null).Refusal);
        Assert.Equal("A description is required.", desk.Save(Someone.Manager, code, " ", null).Refusal);
        Assert.Empty(Page<CausesPage>(Someone.Planner).FindAll("button"));

        IRenderedComponent<CausesPage> page = Page<CausesPage>(Someone.Manager);
        string action = desk.List().Single(c => c.Code == code).Action;
        page.Find($"[aria-label='Edit {code}']").Click();
        page.Find("form").Submit(); // nothing changed: nothing to keep
        Assert.Empty(desk.Events(Someone.Manager).Events);
        page.Find($"[aria-label='Edit {code}']").Click();
        page.Find("[aria-label='Description']").Input("No vendor is maintained");
        page.Find("form").Submit();
        Assert.Equal(new CauseLabel(code, "No vendor is maintained", action), desk.List().Single(c => c.Code == code));
        ChangeEntry kept = Assert.Single(desk.Events(Someone.Manager).Events);
        Assert.Equal(Someone.Manager.Login, kept.By);
        Assert.StartsWith($"{code}: No vendor is maintained", kept.What);
        Assert.Contains("Change history", page.Markup);
    }

    [Fact]
    public void A_manager_keeps_the_standing_priorities_of_routes_there_are_with_a_reason()
    {
        PriorityDesk desk = The<PriorityDesk>();
        PriorityTerms byAir = new(1, VendorCode: "v", TransportMode: "Air", Reason: "faster");
        Assert.Contains("Required role: Manager", desk.Set(Someone.Planner, byAir));
        Assert.Contains("Required role: Manager", desk.Remove(Someone.Planner, null, null, "v", "Air"));
        Assert.Equal("A reason is required.", desk.Set(Someone.Manager, byAir with { Reason = null }));
        Assert.Contains("Specify at least one", desk.Set(Someone.Manager, new(1, Reason: "faster")));
        Assert.Contains("must be 1", desk.Set(Someone.Manager, byAir with { Priority = 0 }));
        Assert.Equal("Vendor w does not deliver by Air.", desk.Set(Someone.Manager, byAir with { VendorCode = "w" }));
        Assert.Equal("Vendor x does not exist.", desk.Set(Someone.Manager, byAir with { VendorCode = "x", TransportMode = null }));
        Assert.Equal("Item c is not maintained for warehouse 1.", desk.Set(Someone.Manager, new(1, "c", "1", Reason: "faster")));
        Assert.Empty(desk.List());
        Assert.Null(desk.Set(Someone.Manager, byAir));
        Assert.Equal([desk.List()[0].Id], desk.Hidden()); // the ERP has one of the same routes

        IRenderedComponent<PrioritiesPage> page = Page<PrioritiesPage>(Someone.Manager);
        page.WaitForElement("[aria-label='Priority']").Input("3");
        Assert.Contains("Not effective", page.Markup);
        page.Find("[aria-label='Item']").Input("a");
        page.Find("[aria-label='Reason']").Change("cheaper");
        page.Find("form").Submit();
        page.WaitForAssertion(() => Assert.Contains("takes effect from the next planning run", page.Markup));
        Assert.Equal([(1L, null, "v"), (3L, "a", (string?)null)], desk.List().Select(k => (k.Priority.Priority, k.Priority.ITEMNUM, k.Priority.VendorCode)));
        page.WaitForAssertion(() => Assert.False(page.Find("[aria-label='Remove priority of item a']").HasAttribute("disabled")));
        page.Find("[aria-label='Remove priority of item a']").Click();
        page.WaitForAssertion(() => Assert.Contains("The priority for item a was removed", page.Markup));
        Assert.Equal("No such route priority exists.", desk.Remove(Someone.Manager, "a", null, null, null));
        Assert.Equal(["Priority removed for item a", "Priority 3 set for item a: ", "Priority 1 set for vendor v, Air: "],
            desk.Events(Someone.Manager).Events.Select(e => e.What.Split(": ") is [string what, _] ? what + ": " : e.What));
        Assert.DoesNotContain("<form", Page<PrioritiesPage>(Someone.Planner).Markup);
    }

    [Fact]
    public void A_planner_says_which_codes_are_no_bins_and_how_big_bins_are()
    {
        BinMasterDesk desk = The<BinMasterDesk>();
        Assert.NotNull(desk.Mark(Someone.Viewer, new("1", ["X"], BinCodes.Floor)));
        Assert.NotNull(desk.Measure(Someone.Viewer, new("1", ["A01"], Slotting.Shelf)).Refusal);
        Assert.Equal("Warehouse 9 does not exist.", desk.Mark(Someone.Planner, new("9", ["X"], BinCodes.Floor)));
        Assert.Contains("The meaning must be", desk.Mark(Someone.Planner, new("1", ["X"], "attic")));
        Assert.Equal("The following bins do not exist in warehouse 1: C*, Z9.", desk.Measure(Someone.Planner, new("1", ["A01", "C*", "Z9"], Slotting.Shelf)).Refusal);
        Assert.Contains("required together", desk.Measure(Someone.Planner, new("1", ["A01"], WidthCm: 30)).Refusal);
        Assert.Contains("greater than 0", desk.Measure(Someone.Planner, new("1", ["A01"], WidthCm: 30, DepthCm: 0, HeightCm: 5)).Refusal);
        Assert.Contains("Unknown bin type", desk.Measure(Someone.Planner, new("1", ["A01"], "hole")).Refusal);
        Assert.Empty(desk.Measures());

        IRenderedComponent<BinsPage> page = Page<BinsPage>(Someone.Planner);
        page.WaitForElement("[aria-label='Bin codes']").Input("FLR, YARD");
        page.Find("[aria-label='Meaning']").Change(BinCodes.Floor);
        page.FindAll("form")[0].Submit();
        page.WaitForAssertion(() => Assert.Contains("Saved: FLR, YARD", page.Markup));
        Assert.Equal([("FLR", BinCodes.Floor, Someone.Planner.Login), ("YARD", BinCodes.Floor, Someone.Planner.Login)], desk.Codes().Select(c => (c.Code, c.Meaning, c.SetBy)));
        page.WaitForAssertion(() => Assert.False(page.Find("[aria-label='Remove YARD']").HasAttribute("disabled")));
        page.Find("[aria-label='Remove YARD']").Click();
        page.WaitForAssertion(() => Assert.Contains("YARD is treated as a storage bin again", page.Markup));

        page.Find("[aria-label='Bins']").Input("A*");
        page.Find("[aria-label='Type']").Change(Slotting.Shelf);
        page.Find("[aria-label='Width']").Input("30");
        page.Find("[aria-label='Depth']").Input("50");
        page.Find("[aria-label='Height']").Input("15");
        page.FindAll("form")[1].Submit();
        page.WaitForAssertion(() => Assert.Contains("2 bins were saved", page.Markup));
        Assert.Equal([("A01", 0.3, 0.5, 0.15), ("A02", 0.3, 0.5, 0.15)], desk.Measures().Select(m => (m.Code, m.Width!.Value, m.Depth!.Value, m.Height!.Value)));
        page.WaitForAssertion(() => Assert.False(page.Find("[aria-label='Reset A01']").HasAttribute("disabled")));
        page.Find("[aria-label='Reset A01']").Click();
        page.WaitForAssertion(() => Assert.Equal("A02", Assert.Single(desk.Measures()).Code));
    }

    [Fact]
    public void The_buyers_orders_are_exported_once_and_handed_out_again_as_they_were()
    {
        PurchasingDesk desk = The<PurchasingDesk>();
        Decide("a", 10);
        Assert.Contains("Required role: Planner", desk.Export(Someone.Viewer, Friday).Refusal);
        Assert.Contains("No published plan", desk.Export(Someone.Planner, Friday.AddDays(1)).Refusal);
        long[] seen = [.. desk.Open(Friday)!.Lines.Select(l => l.DecisionId)];
        Decide("b", 5);
        Assert.Contains("The orders have changed since", desk.Export(Someone.Planner, Friday, seen: seen).Refusal);
        Assert.Empty(desk.Exports());

        IRenderedComponent<Purchasing> page = Page<Purchasing>(Someone.Planner);
        page.WaitForAssertion(() => Assert.Contains("Export to purchasing", page.Markup));
        Button(page, "Export to purchasing").Click();
        page.WaitForAssertion(() => Assert.Contains("was created with 2 lines", page.Markup));
        page.WaitForAssertion(() => Assert.Contains("There are no new, changed or cancelled orders", page.Markup));
        Assert.True(Button(page, "Export to purchasing").HasAttribute("disabled"));
        ExportRecord first = Assert.Single(desk.Exports(Friday));
        Assert.Equal((2L, 0L, 0L, true, Someone.Planner.Login), (first.New, first.Changed, first.Cancelled, first.Kept, first.By));
        Assert.Contains("no new, changed or cancelled", desk.Export(Someone.Planner, Friday).Refusal);

        // Decided anew: the export before is as it was, to the last digit.
        List<BuyerLine> told = desk.Find(first.Id)!.Value.Lines;
        Decide("a", 0, ReasonCodes.Budget);
        Assert.Equal([BuyerOrders.Cancel], desk.Export(Someone.Planner, Friday).Export!.Lines.Select(l => l.Action));
        Assert.Equal(told, desk.Find(first.Id)!.Value.Lines);
        Assert.Equal([("a", 10L), ("b", 5L)], told.Select(l => (l.ITEMNUM, l.Quantity)));
        using DataFrame frame = PurchasingDesk.Frame(told);
        Assert.NotEmpty(ExportFile.Bytes(frame, "xlsx", "orders"));
        Assert.Null(desk.Find(99));
        Assert.DoesNotContain("Export to purchasing", Page<Purchasing>(Someone.Viewer).Markup);
    }

    private static byte[] Csv(params string[] rows) => Encoding.UTF8.GetBytes(string.Join("\r\n", rows) + "\r\n");

    [Fact]
    public void A_file_of_changes_is_taken_whole_or_not_at_all()
    {
        ScenarioStore store = The<ScenarioStore>();
        ScenarioDesk desk = The<ScenarioDesk>();
        long id = store.Create("many", null, "planner").Id;
        const string header = "Table,Column,Value,ITEMNUM,Warehouse,VendorCode,TransportMode,Reason,Note";
        string? Refused(byte[] file) => desk.Import(Someone.Planner, id, file, "x.csv").Refusal;

        Assert.Contains("Required role: Planner", desk.Import(Someone.Viewer, id, Csv(header), "x.csv").Refusal);
        Assert.Contains("is empty", Refused([]));
        Assert.Contains("contains no changes", Refused(Csv(header)));
        Assert.Contains("Missing columns: Value. Unknown columns: Amount.", Refused(Csv("Table,Column,Amount", "IWI,MOQ,5")));
        Assert.Contains("CSV UTF-8", Refused([.. Csv(header), 0xE9, 0x2C]));
        Assert.Contains("not a CSV file", Refused(Encoding.Unicode.GetBytes("Table")));
        Assert.Contains("A reason is required", Refused(Csv(header, "IWI,MOQ,50,a,1,,,,")));
        Assert.Contains("Reason code material is not available", Refused(Csv(header, "IWI,MOQ,50,a,1,,,material,"))); // of another list
        string? two = Refused(Csv(header, "IWI,MOQ,50,a,1,,,terms,", "IWI,MOQ,50,zz,1,,,terms,", "IWI,MOQ,x,b,1,,,terms,"));
        Assert.Contains("2 changes were rejected", two);
        Assert.Contains("98 changes were rejected, including", Refused(Csv([header, .. Enumerable.Range(0, 98).Select(i => $"IWI,MOQ,5,z{i},1,,,terms,")])));
        Assert.Empty(store.Overlays(id));

        // As Excel saves it: a byte order mark, CRLF.
        _page.Services.GetRequiredService<Microsoft.AspNetCore.Components.NavigationManager>().NavigateTo($"input?scenario={id}");
        IRenderedComponent<InputScenarios> page = Page<InputScenarios>(Someone.Planner);
        page.WaitForElement("input[type=file]");
        byte[] good = [.. Encoding.UTF8.GetPreamble(), .. Csv(header, "IWI,MOQ,50,a,1,,,terms,", "VENDOR_PREPARE,PrepareDays,40,,,v,,material,", "IWI,WLOTS,10,b,1,,,,\"agreed, in writing\"")];
        page.FindComponent<InputFile>().UploadFiles(InputFileContent.CreateFromBinary(good, "changes.csv"));
        page.WaitForAssertion(() => Assert.Contains("3 changes were imported from changes.csv", page.Markup));
        Assert.Equal([("MOQ", "50", "terms"), ("PrepareDays", "40", "material"), ("WLOTS", "10", null)], store.Overlays(id).Select(o => (o.Overlay.Column, o.Overlay.Value, o.Overlay.ReasonCode)));
        Assert.Equal("agreed, in writing", store.Overlays(id)[2].Overlay.Note);
    }

    [Fact]
    public async Task The_API_does_the_same_by_the_same_rules()
    {
        using WebApplicationFactory<Program> api = Api();
        HttpClient viewer = api.Asking(File, Role.Viewer), planner = api.Asking(File), manager = api.Asking(File, Role.Manager);
        object bin = new { Warehouse = "1", Codes = new[] { "FLR" }, Meaning = "floor" }, size = new { Warehouse = "1", Codes = new[] { "A*" }, Kind = "shelf" }, air = new { Priority = 1, VendorCode = "v", TransportMode = "Air", Reason = "faster" };
        foreach (HttpResponseMessage refused in new[]
            { await viewer.PostAsJsonAsync("/api/bins/codes", bin), await viewer.PostAsJsonAsync("/api/bins/sizes", size), await viewer.PostAsJsonAsync("/api/orders/exports", new { Day = Friday }), await viewer.PostAsJsonAsync("/api/requests/1/withdraw", new { Reason = "mistake" }),
              await planner.PostAsJsonAsync("/api/route-priorities", air), await planner.PostAsJsonAsync("/api/route-priorities/end", air), await planner.GetAsync("/api/route-priorities/events"),
              await planner.PutAsJsonAsync($"/api/causes/{PlanExceptions.NoRoute}", new { Label = "x" }), await planner.GetAsync("/api/causes/events") })
            Assert.Equal(HttpStatusCode.Forbidden, refused.StatusCode);

        Assert.Equal(HttpStatusCode.OK, (await manager.PutAsJsonAsync($"/api/causes/{PlanExceptions.NoRoute}", new { Label = "No vendor" })).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await manager.PutAsJsonAsync("/api/causes/NONE", new { Label = "x" })).StatusCode);
        Assert.Contains((await viewer.GetFromJsonAsync<List<CauseLabel>>("/api/causes"))!, c => c.Label == "No vendor");
        Assert.Equal(HttpStatusCode.NoContent, (await manager.PostAsJsonAsync("/api/route-priorities", air)).StatusCode);
        using (JsonDocument kept = JsonDocument.Parse(await viewer.GetStringAsync("/api/route-priorities")))
        {
            Assert.False(Assert.Single(kept.RootElement.GetProperty("kept").EnumerateArray()).GetProperty("effective").GetBoolean());
            Assert.Equal(1, kept.RootElement.GetProperty("erp").GetArrayLength());
        }
        Assert.Equal(HttpStatusCode.NoContent, (await manager.PostAsJsonAsync("/api/route-priorities/end", air)).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await manager.PostAsJsonAsync("/api/route-priorities/end", air)).StatusCode);
        Assert.Equal(HttpStatusCode.NoContent, (await planner.PostAsJsonAsync("/api/bins/codes", bin)).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await planner.PostAsJsonAsync("/api/bins/sizes", size)).StatusCode);
        Assert.Equal(2, (await viewer.GetFromJsonAsync<List<BinMeasure>>("/api/bins/sizes"))!.Count);

        Assert.Equal(HttpStatusCode.BadRequest, (await planner.PostAsJsonAsync("/api/orders/exports", new { })).StatusCode);
        Assert.Equal(HttpStatusCode.Conflict, (await planner.PostAsJsonAsync("/api/orders/exports", new { Day = Friday })).StatusCode); // nothing decided
        Decide("a", 10);
        Assert.Equal(HttpStatusCode.OK, (await viewer.GetAsync("/api/orders")).StatusCode);
        HttpResponseMessage made = await planner.PostAsJsonAsync("/api/orders/exports", new { Day = Friday });
        Assert.Equal(HttpStatusCode.Created, made.StatusCode);
        Assert.Equal(HttpStatusCode.Conflict, (await planner.PostAsJsonAsync("/api/orders/exports", new { Day = Friday })).StatusCode);
        string at = made.Headers.Location!.ToString();
        for (int again = 0; again < 2; again++) Assert.Contains("SEAL", await viewer.GetStringAsync(at + "?format=csv"));
        Assert.Contains("\"quantity\":10", await viewer.GetStringAsync(at));
        Assert.Equal(HttpStatusCode.BadRequest, (await viewer.GetAsync(at + "?format=pdf")).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await viewer.GetAsync("/api/orders/exports/99")).StatusCode);

        ScenarioStore store = The<ScenarioStore>();
        long scenario = store.Create("terms", null, "planner").Id;
        Scenario running = store.Running(scenario);
        ScenarioRun run = new(Friday, new Dictionary<string, long?>(), "planner", DateTime.UtcNow);
        store.Ran(scenario, running.ChangedAt, run);
        store.Published(scenario, run, 0, "planner"); // only what is published asks anything of the ERP
        new ChangeRequests(File).Raise(scenario, [new("IWI", "a", "1", null, null, "MOQ", "50", null, "terms")], new LakeWarehouse(Lake), "planner");
        ChangeRequest asked = Assert.Single(The<RequestDesk>().List());
        Assert.Contains("MOQ", await viewer.GetStringAsync("/api/requests"));
        Assert.Contains("MOQ", await viewer.GetStringAsync("/api/requests?format=csv"));
        Assert.Equal(HttpStatusCode.BadRequest, (await planner.PostAsJsonAsync($"/api/requests/{asked.Id}/withdraw", new { })).StatusCode);
        Assert.Equal(HttpStatusCode.NoContent, (await planner.PostAsJsonAsync($"/api/requests/{asked.Id}/withdraw", new { Reason = "mistake" })).StatusCode);
        Assert.Empty(The<RequestDesk>().List());
    }
}
