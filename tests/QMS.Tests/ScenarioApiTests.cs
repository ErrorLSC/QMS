using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Data.Sqlite;
using Polars.CSharp;
using QMS.Api;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.Scenarios;
using QMS.Core.Storage;

namespace QMS.Tests;

public sealed class ScenarioApiTests : IDisposable
{
    private sealed record Line(string ITEMNUM, string Warehouse, string VendorCode, string TransportMode, string Plan, long OrderQty, DateOnly ArrivalDate);

    private sealed record Item(string ITEMNUM, string? IVEND, double? ISCST, double? NETWEIGHT_KG);

    private sealed record WarehouseRow(string ITEMNUM, string Warehouse, long? WLEAD, long? WSAFE, long? MOQ, long? WLOTS);

    private static readonly DateOnly Friday = new(2025, 7, 18);

    private readonly string _root = Path.Combine(Path.GetTempPath(), $"qms-scenario-api-{Guid.NewGuid():N}");
    private readonly WebApplicationFactory<Program> _factory;
    private string Lake => Path.Combine(_root, "lake");
    private string File => Path.Combine(_root, "overrides.db");

    public ScenarioApiTests()
    {
        Directory.CreateDirectory(_root);
        PlanLake lake = new(Lake);
        using (DataFrame items = DataFrame.From<Item>([new("a", "v", 100, 2), new("b", "v", 10, 1)])) lake.Seed("IIM", items, byDay: false);
        using (DataFrame iwi = DataFrame.From<WarehouseRow>([new("a", "1", 30, 0, 1, 1), new("b", "1", 30, 0, 1, 1)])) lake.Seed("IWI", iwi, byDay: false);
        using (DataFrame lines = DataFrame.From<Line>([new("a", "1", "v", "Vessel", "Sea", 10, Friday.AddDays(30))])) lake.Write(MrpTable.Name, lines, Friday);
        using (DataFrame weights = DataFrame.From<ItemVolume>([new("a", 2.5, 10, Cargo.FromMaster, Friday)])) lake.Write(Cargo.Name, weights, Friday);
        _factory = new WebApplicationFactory<Program>().WithWebHostBuilder(b => b.UseSetting("Qms:Lake", Lake).UseSetting("Qms:Overrides", File));
    }

    public void Dispose()
    {
        _factory.Dispose();
        SqliteConnection.ClearAllPools();
        Directory.Delete(_root, recursive: true);
    }

    private static async Task<long[]> Quantities(HttpResponseMessage response)
    {
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        using ArrowStreamReader reader = new(await response.Content.ReadAsStreamAsync());
        List<long> quantities = [];
        while (await reader.ReadNextRecordBatchAsync() is RecordBatch batch)
            using (batch)
                quantities.AddRange(((Int64Array)batch.Column("OrderQty")).Values.ToArray());
        return [.. quantities];
    }

    [Fact]
    public async Task A_scenario_is_made_given_cells_and_its_run_read_and_compared()
    {
        HttpClient client = _factory.CreateClient();

        HttpResponseMessage made = await client.PostAsJsonAsync("/api/scenarios", new ScenarioPost("moq up", "what if"));
        Assert.Equal(HttpStatusCode.Created, made.StatusCode);
        long id = (await made.Content.ReadFromJsonAsync<ScenarioView>())!.Id;
        Assert.Equal(HttpStatusCode.BadRequest, (await client.PostAsJsonAsync("/api/scenarios", new ScenarioPost("moq up"))).StatusCode);

        // Every cell refused is named; none is set.
        HttpResponseMessage refused = await client.PostAsJsonAsync($"/api/scenarios/{id}/overlays",
            new[] { new OverlayPost("IWI", "MOQ", "50", "a", "1"), new OverlayPost("IIM", "ISCST", "1", "a"), new OverlayPost("IWI", "MOQ", "x", "zz", "1") });
        Assert.Equal(HttpStatusCode.BadRequest, refused.StatusCode);
        using (JsonDocument problem = JsonDocument.Parse(await refused.Content.ReadAsStringAsync()))
            Assert.Equal(2, problem.RootElement.GetProperty("errors").GetProperty("overlays").GetArrayLength());
        HttpResponseMessage set = await client.PostAsJsonAsync($"/api/scenarios/{id}/overlays", new[] { new OverlayPost("IWI", "MOQ", "50", "a", "1") });
        Assert.Equal(HttpStatusCode.OK, set.StatusCode);
        Assert.Equal(1, (await client.GetFromJsonAsync<ScenarioView[]>("/api/scenarios"))!.Single().Cells);

        // Not run: nothing to read or compare.
        Assert.Equal(HttpStatusCode.NotFound, (await client.GetAsync($"/api/plans/smart_mrp_orders?ref=scenario-{id}")).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await client.GetAsync($"/api/scenarios/{id}/kpis")).StatusCode);

        // The run (the CLI's): MRP orders 50 of a.
        PlanLake lake = new(Lake);
        ScenarioStore store = new(File);
        Scenario scenario = store.Running(id);
        var (run, begun) = ScenarioLake.Begin(lake, scenario, [.. store.Overlays(id).Select(o => o.Overlay)], "planner");
        using (DataFrame lines = DataFrame.From<Line>([new("a", "1", "v", "Vessel", "Sea", 50, Friday.AddDays(30))])) run.Overwrite(MrpTable.Name, lines);
        store.Ran(id, scenario.ChangedAt, begun);

        Assert.Equal(new long[] { 50 }, await Quantities(await client.GetAsync($"/api/plans/smart_mrp_orders?day=2025-07-18&ref=scenario-{id}")));
        Assert.Equal(new long[] { 10 }, await Quantities(await client.GetAsync("/api/plans/smart_mrp_orders?day=2025-07-18")));
        using (JsonDocument kpis = JsonDocument.Parse(await client.GetStringAsync($"/api/scenarios/{id}/kpis")))
        {
            JsonElement all = kpis.RootElement.GetProperty("figures").EnumerateArray()
                .Single(k => k.GetProperty("kpi").GetString() == ScenarioKpis.OrderValue && k.GetProperty("part").GetString() == ScenarioKpis.All);
            Assert.Equal((1000.0, 5000.0), (all.GetProperty("main").GetDouble(), all.GetProperty("scenario").GetDouble()));
            JsonElement kg = kpis.RootElement.GetProperty("figures").EnumerateArray().Single(k => k.GetProperty("kpi").GetString() == ScenarioKpis.OrderKg);
            Assert.Equal((25.0, 125.0), (kg.GetProperty("main").GetDouble(), kg.GetProperty("scenario").GetDouble())); // gross
        }

        // A run begun again and not finished: no figures until it is.
        ScenarioLake.Begin(lake, store.Running(id), [], "planner");
        Assert.Equal(HttpStatusCode.Conflict, (await client.GetAsync($"/api/scenarios/{id}/kpis")).StatusCode);
        store.Ran(id, store.Running(id).ChangedAt, begun);

        // A cell changed since the run: compare again only after running again.
        await client.PostAsJsonAsync($"/api/scenarios/{id}/overlays", new[] { new OverlayPost("IWI", "MOQ", "60", "a", "1") });
        Assert.Equal(HttpStatusCode.Conflict, (await client.GetAsync($"/api/scenarios/{id}/kpis")).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await client.GetAsync("/api/scenarios/999")).StatusCode);
    }
}
