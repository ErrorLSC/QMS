using System.Net;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Data.Sqlite;
using Polars.CSharp;
using QMS.Core.Accounts;
using QMS.Core.Decisions;
using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.Fcl;
using QMS.Core.LeadTime;
using QMS.Core.Scenarios;
using QMS.Core.Storage;

namespace QMS.Tests;

/// <summary>What the pages do to a plan and to scenarios, done over the API: by the same rules, and never on a plan that is another since.</summary>
public sealed class ActsApiTests : IDisposable
{
    private sealed record Item(string ITEMNUM, string? IDESC, string? IVEND, string? VNDNAM, string? CXPPLC, string? PGC, double? NETWEIGHT_KG, double? ISCST, string? RPFLAG = null);

    private sealed record Vendor(string VendorCode, string? VendorName, string TransportMode, long TransportLeadTimeDays, string? IS_ACTIVE, string? GlobalCode);

    private static readonly DateOnly Friday = new(2025, 7, 18), Monday = new(2025, 7, 14);

    private readonly string _root = Directory.CreateTempSubdirectory("qms-acts-").FullName;
    private readonly WebApplicationFactory<Program> _api;
    private readonly HttpClient _planner, _viewer, _manager;

    private string Planners => Path.Combine(_root, "overrides.db");
    private PlanLake Lake => new(Path.Combine(_root, "lake"));

    public ActsApiTests()
    {
        string settings = Path.Combine(_root, "qms.toml");
        File.WriteAllText(settings, "");
        // 100,000 yen a pump, 10 of which customers wait for; v's trucks are switched off.
        using DataFrame items = DataFrame.From<Item>([new("pump", "PUMP", "v", "Valley", "P", "50", 2, 100_000), new("rod", "LONG ROD", "v", "Valley", "P", "50", 12, 10_000)]),
            kept = DataFrame.From<WarehouseOrdering>([new("pump", "1", 30, 0, 3, 1), new("rod", "1", 30, 0, 1, 1)]),
            vendors = DataFrame.From<Vendor>([new("v", "Valley Works", "Vessel", 30, "Y", "G"), new("v", "Valley Works", "Air", 7, "Y", "G"), new("v", "Valley Works", "Truck", 2, "N", "G")]),
            stock = DataFrame.From<Stock>([new("pump", "1", -10, 0), new("rod", "1", -5, 0)]),
            prepare = DataFrame.From<PrepareStats>([new("pump", "v", "1", 14, 2, 13, 14, 20, 14, 5, Friday), new("rod", "v", "1", 14, 2, 13, 14, 20, 14, 5, Friday)]),
            shipped = DataFrame.From<TransportStats>([new("v", "Truck", "1", 2, 1, 2, 2, 3, 2, 9, null, null, Friday), new("v", "Air", "1", 7, 1, 7, 7, 8, 7, 9, 900, 1_000, Friday)]),
            ordered = DataFrame.From<OpenLine>([
                new("PO", "1", "pump", "1", "v", 10, 10, 0, Friday.AddDays(-20), null, "Air", null),
                // Entered after the plan was made: open by sea, and by air.
                new("PO", "9", "valve", "1", "v", 5, 5, 0, Friday, null, "Vessel", null), new("PO", "10", "valve", "1", "v", 5, 5, 0, Friday, null, "Air", null)]),
            forecast = DataFrame.From<ItemForecast>([new("pump", "1", 28, Friday, "Steady Demand", "[" + string.Join(", ", Enumerable.Repeat("7.0", 26)) + "]")]);
        Lake.Seed("IIM", items, byDay: false);
        Lake.Seed("IWI", kept, byDay: false);
        Lake.Seed("VENDOR_MASTER", vendors, byDay: false);
        Lake.Seed("STKOH_IWI_AVAIL", stock, byDay: false);
        Lake.Seed("PO_INTRANSIT_RAW", ordered, byDay: false);
        Lake.Write(LeadTimeTables.Prepare, prepare, Friday);
        Lake.Write(LeadTimeTables.Transport, shipped, Friday);
        Lake.Write(ForecastTable.Name, forecast, Friday);
        Publish(30);
        using DataFrame flights = DataFrame.From<BlockedFlight>([new(
            "rod", "1", "v", "Air", "Bridge", 5, 11, Friday.AddDays(11), Friday, "N", 20_000, "Single Demand", "Dormant", -5, 7, 0, 0, 1, "LONG ROD", "P", Friday, 3, 12, 10_000)]);
        using DataFrame pegs = DataFrame.From<Peg>([new("rod", "1", Pegging.Order, "77|2", new(2025, 7, 21), Pegging.PoLine, "PO1|1", "v", new(2025, 10, 5), 4, 76)]);
        Lake.Write(Flights.Name, flights, Friday);
        Lake.Write(Pegging.Name, pegs, Friday);
        ConsolidationPlan plan = Consolidation.Plan([], [new("PO", "7", "rod", "1", "v", 10, 1_000, 500, 200_000, Friday.AddDays(-90), Monday, Monday.AddDays(21), 21)],
            new Dictionary<string, Lane> { ["v"] = new(12_000, 40_000, 100_000, Domestic: 35_000) }, Friday, new ConsolidationSettings());
        using DataFrame open = DataFrame.From<OpenCargoLine>(plan.Open), lanes = DataFrame.From<LaneRow>(plan.Lanes);
        Lake.Write(Consolidation.OpenName, open, Friday);
        Lake.Write(Loading.Lanes, lanes, Friday);

        _api = new WebApplicationFactory<Program>().WithWebHostBuilder(b => b.UseSetting("Qms:Lake", Lake.Root).UseSetting("Qms:Overrides", Planners).UseSetting("Qms:Settings", settings));
        (_planner, _viewer, _manager) = (_api.Asking(Planners), _api.Asking(Planners, Role.Viewer), _api.Asking(Planners, Role.Manager));
    }

    public void Dispose()
    {
        _api.Dispose();
        SqliteConnection.ClearAllPools();
        PageWaits.DeleteFolder(_root);
    }

    private void Publish(long pumps)
    {
        using DataFrame rows = DataFrame.From<SmartOrder>([new("pump", "1", "v", "Vessel", "Sea", pumps, 44, Friday.AddDays(44), null, "Y", null, "Replenish", "Steady Demand", "Active", -10, 0, 3, 12, 8, 3, "PUMP", "P", Friday)]);
        Lake.Write(MrpTable.Name, rows, Friday);
    }

    private static object Line(string item, string mode, long? quantity = null) => new { ItemNum = item, Warehouse = "1", VendorCode = "v", TransportMode = mode, Quantity = quantity };

    private static async Task<JsonElement> Read(HttpClient client, string path)
    {
        HttpResponseMessage response = await client.GetAsync(path);
        string body = await response.Content.ReadAsStringAsync();
        Assert.True(response.IsSuccessStatusCode, $"{path}: {(int)response.StatusCode} {body}");
        return JsonDocument.Parse(body).RootElement;
    }

    /// <summary>Posts it and says what came of it: the status, and what was wrong.</summary>
    private static async Task<string> Post(HttpClient client, string path, object body)
    {
        HttpResponseMessage response = await client.PostAsJsonAsync(path, body);
        string text = await response.Content.ReadAsStringAsync();
        return $"{(int)response.StatusCode} {(text.Contains("\"detail\"") ? JsonDocument.Parse(text).RootElement.GetProperty("detail").GetString() : text)}".Trim();
    }

    private static string Text(JsonElement e, string name) => e.GetProperty(name).GetString()!;

    [Fact]
    public async Task A_flight_is_asked_for_and_the_approver_answers_for_themselves()
    {
        JsonElement seen = await Read(_viewer, "/api/flights?day=2025-07-18");
        JsonElement flight = Assert.Single(seen.GetProperty("cases").EnumerateArray());
        Assert.Equal(("rod", 4.0), (Text(flight.GetProperty("row").GetProperty("flight"), "itemnum"), flight.GetProperty("waiting").GetProperty("helped").GetDouble()));
        string version = Text(seen, "version");
        Assert.StartsWith("404", await Post(_planner, "/api/flights/answers", Answer("asked", 1, version, day: Friday.AddDays(7))));
        Assert.Equal(HttpStatusCode.NotFound, (await _planner.GetAsync("/api/flights?day=2025-07-25")).StatusCode);

        Approvers people = new(Planners);
        long sam = people.Save("test", Someone.Viewer.Login, "Sam", "Director", 1_000_000).Id, other = people.Save("test", "o@example.org", "Olive", "Director", 1_000_000).Id;
        Assert.StartsWith("403", await Post(_viewer, "/api/flights/answers", Answer("asked", sam, version))); // to ask is a planner's
        Assert.StartsWith("403", await Post(_viewer, "/api/flights/answers", Answer("approved", other, version))); // and another's answer
        Assert.StartsWith("409 The plan of 2025-07-18 has been republished", await Post(_planner, "/api/flights/answers", Answer("asked", sam, "1-20250718")));
        Assert.Equal("400 Required fields missing: seen.", await Post(_planner, "/api/flights/answers", Answer("asked", sam, null)));
        Assert.Equal("400 Required fields missing: day, state, approverId, lines, seen.", await Post(_planner, "/api/flights/answers", new { }));
        Assert.Equal("400 Required fields missing: lines.", await Post(_planner, "/api/flights/answers", new { Day = Friday, Seen = version, State = "asked", ApproverId = sam, Lines = new object?[] { null } }));
        Assert.Equal("400 Required fields missing: warehouse, vendorCode, transportMode, quantity.",
            await Post(_planner, "/api/flights/answers", new { Day = Friday, Seen = version, State = "asked", ApproverId = sam, Lines = new[] { new { ItemNum = "rod" } } }));
        Assert.StartsWith("400 Invalid response 'maybe'", await Post(_planner, "/api/flights/answers", Answer("maybe", sam, version)));
        Assert.StartsWith("404", await Post(_planner, "/api/flights/answers", Answer("asked", sam, version, item: "pump")));

        Assert.Equal("204", await Post(_planner, "/api/flights/answers", Answer("asked", sam, version)));
        Assert.Equal("204", await Post(_viewer, "/api/flights/answers", Answer("approved", sam, version)));
        List<FlightAnswer> kept = new FlightApprovals(new Worklist(Lake, new DecisionStore(Planners)), new DecisionStore(Planners)).Answers(Friday);
        Assert.Equal([("asked", Someone.Planner.Login, null), ("approved", Someone.Viewer.Login, "Decision recorded in QMS.")], kept.Select(a => (a.State, a.RecordedBy, a.Note)));

        Assert.StartsWith("403", await Post(_viewer, "/api/flights/drop", new { }));
        Assert.Equal("400 Required fields missing: day, seen, line, reason.", await Post(_planner, "/api/flights/drop", new { }));
        Assert.StartsWith("409", await Post(_planner, "/api/flights/drop", new { Day = Friday, Seen = "1-20250718", Line = Line("rod", "Air"), Reason = ReasonCodes.Budget }));
        Assert.Equal("204", await Post(_planner, "/api/flights/drop", new { Day = Friday, Seen = version, Line = Line("rod", "Air"), Reason = ReasonCodes.Budget }));
        Assert.Equal("dropped", Text((await Read(_viewer, "/api/flights?day=2025-07-18")).GetProperty("cases")[0].GetProperty("row"), "state"));

        object Answer(string state, long approver, string? on, string item = "rod", DateOnly? day = null) => new { Day = day ?? Friday, Seen = on, State = state, ApproverId = approver, Lines = new[] { Line(item, "Air", 5) } };
    }

    [Fact]
    public async Task A_large_order_is_approved_at_the_quantity_seen()
    {
        Assert.Empty((await Read(_viewer, "/api/large-orders?day=2025-07-18")).GetProperty("orders").EnumerateArray()); // nothing decided yet
        Assert.Null(new Worklist(Lake, new DecisionStore(Planners)).Decide(new(new(Friday, "pump", "1", "v", "Vessel"), 30, null, null), null, Someone.Planner.Login).Refusal);
        JsonElement large = await Read(_viewer, "/api/large-orders?day=2025-07-18"), order = Assert.Single(large.GetProperty("orders").EnumerateArray());
        Assert.Equal((1_000_000, 30, 2_000_000), (large.GetProperty("above").GetInt64(), order.GetProperty("quantity").GetInt64(), order.GetProperty("amount").GetInt64()));
        long boss = new Approvers(Planners).Save("test", "boss@example.com", "Bo", "Supply Director", 0, flights: false, ordersLimit: 5_000_000).Id;
        object Answer(long quantity, string? note, string state = "approved") => new { Day = Friday, State = state, ApproverId = boss, Note = note, Lines = new[] { Line("pump", "Vessel", quantity) } };

        Assert.StartsWith("403", await Post(_viewer, "/api/large-orders/answers", Answer(30, "yes")));
        Assert.StartsWith("409 pump now has a quantity of 30 instead of 29", await Post(_planner, "/api/large-orders/answers", Answer(29, "yes")));
        Assert.StartsWith("400 An approval requires the approver's comment", await Post(_planner, "/api/large-orders/answers", Answer(30, null)));
        Assert.Equal("204", await Post(_planner, "/api/large-orders/answers", Answer(30, "yes")));
        Assert.Equal("approved", Text((await Read(_viewer, "/api/large-orders?day=2025-07-18")).GetProperty("orders")[0], "state"));
    }

    [Fact]
    public async Task A_draft_held_is_released_on_the_doubts_read()
    {
        long owner = new Approvers(Planners).Save("test", "owner@example.com", "Olive", "Data Owner", 0, flights: false, releases: true).Id;
        object Answer(string seen, DateOnly day) => new { Day = day, Seen = seen, State = "approved", ApproverId = owner, Note = "Re: go ahead" };
        Assert.StartsWith("404 No draft of 2025-07-18", await Post(_planner, "/api/draft/answers", Answer("x", Friday)));
        DemandAlert doubt = new(DemandAlerts.LinesMissing, "", "", null, null, 8_902, 21_809, 21_809, 21_809, 0, null, null, null, null, null, null, null, Friday);
        using (DataFrame rows = DataFrame.From<DemandAlert>([doubt])) new LakeStore(Lake, new LakeWarehouse(Lake), Friday).Overwrite(DemandAlerts.Name, rows);

        JsonElement held = (await Read(_viewer, "/api/draft")).GetProperty("release");
        Assert.True(held.GetProperty("held").GetBoolean());
        Assert.StartsWith("403", await Post(_viewer, "/api/draft/answers", Answer(Text(held, "subject"), Friday)));
        Assert.StartsWith("404", await Post(_planner, "/api/draft/answers", Answer(Text(held, "subject"), Friday.AddDays(7))));
        Assert.StartsWith("409 The data has changed", await Post(_planner, "/api/draft/answers", Answer("LinesMissing 1/2", Friday)));
        Assert.Equal("400 Required fields missing: day, seen, state, approverId.", await Post(_planner, "/api/draft/answers", new { }));
        Assert.Equal("204", await Post(_planner, "/api/draft/answers", Answer(Text(held, "subject"), Friday)));
        Assert.False((await Read(_viewer, "/api/draft")).GetProperty("release").GetProperty("held").GetBoolean());
    }

    [Fact]
    public async Task An_order_by_hand_takes_its_figures_from_the_plan_not_from_who_asks()
    {
        JsonElement item = await Read(_viewer, "/api/manual-orders/item?number=pump");
        Assert.Equal("1", Text(Assert.Single(item.GetProperty("warehouses").EnumerateArray()), "code"));
        Assert.Equal(HttpStatusCode.NotFound, (await _viewer.GetAsync("/api/manual-orders/item?number=zz")).StatusCode);
        JsonElement seen = await Read(_viewer, "/api/manual-orders/quote?day=2025-07-18&item=pump&warehouse=1");
        Assert.Equal(["Air", "Truck", "Vessel"], seen.GetProperty("quote").GetProperty("routes").EnumerateArray().Select(r => Text(r, "transportMode")).Order());
        string version = Text(seen, "version");
        object Order(string mode, long? quantity, string? on = null, string name = "pump", string warehouse = "1") =>
            new { Day = Friday, Seen = on ?? version, Line = new { ItemNum = name, Warehouse = warehouse, VendorCode = "v", TransportMode = mode, Quantity = quantity }, Reason = ReasonCodes.KnownDemand };

        Assert.StartsWith("403", await Post(_viewer, "/api/manual-orders", Order("Air", 4)));
        Assert.StartsWith("409", await Post(_planner, "/api/manual-orders", Order("Air", 4, "1-20250718")));
        Assert.Equal("400 Required fields missing: quantity.", await Post(_planner, "/api/manual-orders", Order("Air", null)));
        Assert.StartsWith("400 The route from v by Truck is not available: inactive in the ERP.", await Post(_planner, "/api/manual-orders", Order("Truck", 4)));
        Assert.StartsWith("404 Item pump has no route from v by Rail", await Post(_planner, "/api/manual-orders", Order("Rail", 4)));
        Assert.StartsWith("404 Item zz does not exist", await Post(_planner, "/api/manual-orders", Order("Air", 4, name: "zz")));
        Assert.StartsWith("400 Item pump cannot be ordered for warehouse 9", await Post(_planner, "/api/manual-orders", Order("Air", 4, warehouse: "9")));
        Assert.StartsWith("400 The order quantity must be at least 1", await Post(_planner, "/api/manual-orders", Order("Air", 0)));
        Assert.Contains("already exists with 30 pieces", await Post(_planner, "/api/manual-orders", Order("Vessel", 4)));
        Assert.StartsWith("201", await Post(_planner, "/api/manual-orders", Order("Air", 4)));
        ManualOrder kept = Assert.Single(new ManualOrders(Planners).Of(Friday));
        Assert.Equal((4, "PUMP", 21, -10), (kept.Quantity, kept.ITEMDESC, kept.LeadDays, kept.AvailableStock));
    }

    [Fact]
    public async Task A_PO_line_is_settled_with_the_vendor_and_left_to_the_plan_again()
    {
        JsonElement seen = await Read(_viewer, "/api/loading?day=2025-07-18");
        Assert.Equal(System.Net.HttpStatusCode.NotFound, (await _viewer.GetAsync("/api/loading/transfers?day=2025-07-18")).StatusCode); // no network here
        Assert.Equal("7", Text(Assert.Single(seen.GetProperty("lines").EnumerateArray()), "poline"));
        int weeks = seen.GetProperty("weeks").GetProperty("v").GetInt32();
        string version = Text(seen, "version");
        object Settled(object line, string? on = null) => new { Day = Friday, Seen = on ?? version, Lines = new[] { line } };

        Assert.StartsWith("403", await Post(_viewer, "/api/loading/settle", Settled(new { PoNum = "PO", PoLine = "7", Week = 1 })));
        Assert.StartsWith("409", await Post(_planner, "/api/loading/settle", Settled(new { PoNum = "PO", PoLine = "7", Week = 1 }, "1-20250718")));
        Assert.Contains("specify either", await Post(_planner, "/api/loading/settle", Settled(new { PoNum = "PO", PoLine = "7" })));
        Assert.Contains("specify either", await Post(_planner, "/api/loading/settle", Settled(new { PoNum = "PO", PoLine = "7", Week = 1, Hold = true })));
        Assert.StartsWith("404 PO line PO-8 is neither in the loading plan of 2025-07-18 nor open and not shipped", await Post(_planner, "/api/loading/settle", Settled(new { PoNum = "PO", PoLine = "8", Week = 1 })));
        Assert.StartsWith("404 PO line PO-10 is neither", await Post(_planner, "/api/loading/settle", Settled(new { PoNum = "PO", PoLine = "10", Week = 1 })));
        Assert.Contains("between 0 and 52", await Post(_planner, "/api/loading/settle", Settled(new { PoNum = "PO", PoLine = "7", Week = 53 })));
        Assert.Contains("between 0", await Post(_planner, "/api/loading/settle", Settled(new { PoNum = "PO", PoLine = "7", Week = -1 })));
        Assert.Equal("400 Required fields missing: poLine.", await Post(_planner, "/api/loading/settle", Settled(new { PoNum = "PO", Week = 1 })));
        Assert.Empty(new LoadingAgreements(Planners).Now());

        Assert.Equal("204", await Post(_planner, "/api/loading/settle", Settled(new { PoNum = "PO", PoLine = "7", Week = 1 })));
        Assert.Equal((Monday.AddDays(7), Someone.Planner.Login), (new LoadingAgreements(Planners).Now()[0].ShipWeekStart, new LoadingAgreements(Planners).Now()[0].SetBy));
        Assert.Equal("2025-07-21", Text((await Read(_viewer, "/api/loading?day=2025-07-18")).GetProperty("agreed").GetProperty("PO|7"), "shipWeekStart"));
        Assert.Equal("204", await Post(_planner, "/api/loading/settle", Settled(new { PoNum = "PO", PoLine = "7", Hold = true })));
        Assert.Null(new LoadingAgreements(Planners).Now()[0].ShipWeekStart);
        Assert.Equal("204", await Post(_planner, "/api/loading/release", Settled(new { PoNum = "PO", PoLine = "7" })));
        Assert.Empty(new LoadingAgreements(Planners).Now());

        // A line the plan does not know yet, open by sea in the latest import, and a week beyond the plan's sailings: the next run keeps to them.
        Assert.Equal("204", await Post(_planner, "/api/loading/settle", Settled(new { PoNum = "PO", PoLine = "9", Week = weeks + 10 })));
        Assert.Equal(Monday.AddDays(7 * (weeks + 10)), Assert.Single(new LoadingAgreements(Planners).Now()).ShipWeekStart);
        Assert.Equal("204", await Post(_planner, "/api/loading/release", Settled(new { PoNum = "PO", PoLine = "9" })));

        Publish(31); // the plan is another: nothing is settled on the one seen
        Assert.StartsWith("409", await Post(_planner, "/api/loading/release", Settled(new { PoNum = "PO", PoLine = "7" })));
    }

    [Fact]
    public async Task A_scenario_is_given_forecasts_priorities_and_a_file_and_they_are_taken_out_again()
    {
        ScenarioStore store = new(Planners);
        long id = store.Create("s", null, "test").Id;
        string at = $"/api/scenarios/{id}";
        JsonElement choices = await Read(_viewer, "/api/scenarios/choices");
        Assert.Equal(("2025-07-18", "1", "v"), (Text(choices, "planDay"), Text(choices.GetProperty("warehouses")[0], "code"), Text(choices.GetProperty("vendors")[0], "code")));
        Assert.Contains("Forecast", choices.GetProperty("kinds").EnumerateArray().Select(k => Text(k, "name")));

        // What there is to know, and a forecast worked out: nothing is kept.
        Assert.Equal(31, (await Read(_viewer, "/api/forecasts/case?item=pump&warehouse=1")).GetProperty("outlook")[1].GetProperty("statistic").GetDouble(), 6);
        Assert.Equal(HttpStatusCode.BadRequest, (await _viewer.GetAsync("/api/forecasts/case?item=zz&warehouse=1")).StatusCode);
        ForecastBasis basis = new(ForecastBasis.Total, Pieces: 60, Shape: ForecastBasis.Rising);
        object span = new { ItemNum = "pump", Warehouse = "1", From = new DateOnly(2025, 8, 1), To = new DateOnly(2025, 10, 1) };
        HttpResponseMessage worked = await _viewer.PostAsJsonAsync("/api/forecasts/draft", new { ItemNum = "pump", Warehouse = "1", From = new DateOnly(2025, 8, 1), To = new DateOnly(2025, 10, 1), Basis = basis });
        MonthPieces[] months = [.. (await worked.Content.ReadFromJsonAsync<ForecastDraft>())!.Months];
        Assert.Equal([10.0, 20, 30], months.Select(m => m.Quantity));
        Assert.Equal("400 Required fields missing: itemNum, warehouse, from, to, basis.", await Post(_viewer, "/api/forecasts/draft", new { }));
        Assert.StartsWith("400 Invalid forecast method ''", await Post(_viewer, "/api/forecasts/draft", new { ItemNum = "pump", Warehouse = "1", From = Friday, To = Friday, Basis = new { } }));

        object Forecast(object? given, string? reason = "project") => new { ItemNum = "pump", Warehouse = "1", Months = given, Basis = basis, Reason = reason };
        Assert.StartsWith("403", await Post(_viewer, $"{at}/forecasts", Forecast(months)));
        Assert.Equal("400 Required fields missing: months.", await Post(_planner, $"{at}/forecasts", Forecast(Array.Empty<MonthPieces>())));
        Assert.StartsWith("400 Each month requires", await Post(_planner, $"{at}/forecasts", Forecast(new object?[] { null })));
        Assert.StartsWith("400 A reason is required", await Post(_planner, $"{at}/forecasts", Forecast(months, null)));
        Assert.Equal("204", await Post(_planner, $"{at}/forecasts", Forecast(months)));
        JsonElement entry = Assert.Single((await Read(_viewer, $"{at}/forecasts")).EnumerateArray());
        Assert.Equal(("pump", "2025-08-01", "2025-10-31"), (Text(entry, "item"), Text(entry, "from"), Text(entry, "to")));
        // Changed by hand, then worked out again as it was.
        Assert.Equal("204", await Post(_planner, $"{at}/forecasts", Forecast(months.Select(m => m with { Quantity = 1 }))));
        Assert.Equal("204", await Post(_planner, $"{at}/forecasts/recalculate", span));
        Assert.Equal([10.0, 20, 30], store.Forecasts(id).Select(f => f.Quantity));
        Assert.Equal("204", await Post(_planner, $"{at}/forecasts/remove", span));
        Assert.Equal("404 The scenario contains no such entry.", await Post(_planner, $"{at}/forecasts/remove", span));
        Assert.Equal("404 The scenario contains no such entry.", await Post(_planner, $"{at}/forecasts/recalculate", span));

        object route = new { VendorCode = "v", TransportMode = "Air", Priority = 1, Note = "faster" };
        Assert.Equal("400 Required fields missing: priority.", await Post(_planner, $"{at}/route-priorities", new { VendorCode = "v" }));
        Assert.Equal("204", await Post(_planner, $"{at}/route-priorities", route));
        Assert.Equal("Air", Text(Assert.Single((await Read(_viewer, $"{at}/route-priorities")).EnumerateArray()), "transportMode"));
        Assert.Equal("204", await Post(_planner, $"{at}/route-priorities/remove", route));
        Assert.StartsWith("404", await Post(_planner, $"{at}/route-priorities/remove", route));

        async Task<string> Import(string csv)
        {
            HttpResponseMessage response = await _planner.PostAsync($"{at}/overlays/import?name=moq.csv", new StringContent(csv, Encoding.UTF8, "text/csv"));
            return $"{(int)response.StatusCode} {await response.Content.ReadAsStringAsync()}";
        }
        Assert.Equal("200 {\"set\":1}", await Import("Table,Column,Value,ITEMNUM,Warehouse,Note\nIWI,MOQ,50,pump,1,larger lots\n"));
        string unknown = await Import("Table,Column,Value,Colour\nIWI,MOQ,50,red\n");
        Assert.StartsWith("400", unknown);
        Assert.Contains("moq.csv: Unknown columns: Colour.", unknown);
        object cell = new { Table = "IWI", Column = "MOQ", ItemNum = "pump", Warehouse = "1" };
        Assert.Equal("204", await Post(_planner, $"{at}/overlays/remove", cell));
        Assert.StartsWith("404", await Post(_planner, $"{at}/overlays/remove", cell));

        Assert.Equal("404 Scenario 999 does not exist.", await Post(_planner, "/api/scenarios/999/overlays/remove", cell));
        store.Discard(id);
        Assert.Equal("409 Scenario s is discarded and cannot be changed.", await Post(_planner, $"{at}/overlays/remove", cell));
    }

    [Fact]
    public async Task What_a_scenario_left_in_production_is_ended_by_a_manager()
    {
        ScenarioStore store = new(Planners);
        long id = store.Create("s", null, "test").Id;
        ScenarioOverlay days = new(Overlays.VendorMaster, null, null, "v", "Air", "TransportLeadTimeDays", "9", "slower");
        store.Set(id, [days], new LakeWarehouse(Lake), "test");
        store.Published(id, new(Friday, new Dictionary<string, long?>(), "test", DateTime.UtcNow), 0, "test");
        long change = Assert.Single(new ProductionOverrides(Planners).Make(id, [days], Friday, 30, "test")).Id;

        JsonElement active = Assert.Single((await Read(_viewer, "/api/active-changes")).EnumerateArray());
        Assert.Equal((change, "override", "9 days"), (active.GetProperty("id").GetInt64(), Text(active, "kind"), Text(active, "value")));
        Assert.StartsWith("403", await Post(_planner, "/api/active-changes/end", new { Kind = "override", Id = change, Note = "over" }));
        Assert.Equal("400 Required fields missing: kind, id.", await Post(_manager, "/api/active-changes/end", new { }));
        Assert.Equal("400 Unknown kind of active change. Allowed: override, priority, forecast.", await Post(_manager, "/api/active-changes/end", new { Kind = "cell", Id = change, Note = "over" }));
        Assert.Equal("400 Active priority 1 does not exist.", await Post(_manager, "/api/active-changes/end", new { Kind = "priority", Id = 1, Note = "over" }));
        Assert.StartsWith("400 The effective date must be 2025-07-18 or later", await Post(_manager, "/api/active-changes/end", new { Kind = "override", Id = change, On = Friday.AddDays(-1), Note = "over" }));
        Assert.StartsWith("400 A reason is required", await Post(_manager, "/api/active-changes/end", new { Kind = "override", Id = change }));
        Assert.Equal("204", await Post(_manager, "/api/active-changes/end", new { Kind = "override", Id = change, Note = "over" }));
        // From the next plan on: the one published has taken it, and shows it still.
        Assert.Equal("2025-07-19", Text(Assert.Single((await Read(_viewer, "/api/active-changes?ended=true")).EnumerateArray()), "endedOn"));
        Assert.StartsWith("400", await Post(_manager, "/api/active-changes/end", new { Kind = "override", Id = change, Note = "again" }));
    }
}
