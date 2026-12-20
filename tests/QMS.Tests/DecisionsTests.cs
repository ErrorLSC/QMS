using System.Net;
using System.Net.Http.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Data.Sqlite;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Api;
using QMS.Core.Decisions;
using QMS.Core.Demand;
using QMS.Core.Storage;

namespace QMS.Tests;

public sealed class DecisionsTests : IDisposable
{
    private sealed record Line(string ITEMNUM, string Warehouse, string VendorCode, string TransportMode, long OrderQty);

    private static readonly DateOnly Monday = new(2025, 7, 14), Friday = new(2025, 7, 18);

    private readonly string _root = Path.Combine(Path.GetTempPath(), $"qms-decisions-{Guid.NewGuid():N}");
    private string Lake => Path.Combine(_root, "lake");
    private string File => Path.Combine(_root, "overrides.db");

    public DecisionsTests() => Directory.CreateDirectory(_root);

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        Directory.Delete(_root, recursive: true);
    }

    private void Plan(DateOnly day, params Line[] lines)
    {
        using DataFrame rows = DataFrame.From<Line>(lines);
        new PlanLake(Lake).Write(MrpTable.Name, rows, day);
    }

    private static DecisionRequest Ask(DateOnly day, string item, long qty, string? reason = null, string? note = null) =>
        new(new(day, item, "1", "v", "Vessel"), qty, reason, note);

    private Worklist Worklist(DecisionStore? store = null) => new(new PlanLake(Lake), store ?? new DecisionStore(File));

    [Fact]
    public void A_decision_is_on_the_published_plan_and_the_latest_is_current()
    {
        Plan(Friday, new Line("a", "1", "v", "Vessel", 10), new Line("b", "1", "v", "Vessel", 5));
        DecisionStore store = new(File);
        Worklist list = Worklist(store);

        DecisionOutcome approved = list.Decide(Ask(Friday, "a", 10), null, "planner");
        DecisionOutcome changed = list.Decide(Ask(Friday, "a", 6, ReasonCodes.ForecastTooHigh), null, "planner");

        Assert.Null(approved.Refusal);
        Assert.Equal(10, changed.Decision!.RecommendedQty);
        Assert.True(changed.Decision.DecisionId > approved.Decision!.DecisionId);
        using DataFrame current = store.Decisions(Friday);
        Assert.Equal(1, current.Height);
        Assert.Equal(6, current.GetValue<long>(0, "DecidedQty"));
        using DataFrame all = store.Decisions(Friday, history: true);
        Assert.Equal(2, all.Height);

        using DataFrame lines = list.Of(Friday)!;
        Assert.Equal(["a 6 False", "b  False"],
            Enumerable.Range(0, (int)lines.Height).Select(i => $"{lines.GetValue<string>(i, "ITEMNUM")} {lines.GetValue<long?>(i, "DecidedQty")} {lines.GetValue<bool>(i, Core.Decisions.Worklist.Stale)}"));
    }

    [Fact]
    public void Columns_are_typed_with_no_decisions_and_with_nulls_first()
    {
        Plan(Friday, new Line("a", "1", "v", "Vessel", 10));
        DecisionStore store = new(File);
        using DataFrame expected = DataFrame.From<LineDecision>([]);
        using PolarsSchema want = expected.Schema;

        using (DataFrame none = store.Decisions(Friday))
        using (PolarsSchema got = none.Schema)
            Assert.Equal(expected.Columns.Select(c => want[c].ToString()), none.Columns.Select(c => got[c].ToString()));

        // The first row's reason and note are null, the second's are not.
        Worklist(store).Decide(Ask(Friday, "a", 10), null, "planner");
        Worklist(store).Decide(Ask(Friday, "a", 0, ReasonCodes.Other, "  duplicate of a project order "), null, "planner");
        using DataFrame all = store.Decisions(Friday, history: true);
        using PolarsSchema schema = all.Schema;
        Assert.Equal(expected.Columns.Select(c => want[c].ToString()), all.Columns.Select(c => schema[c].ToString()));
        Assert.Equal("date", schema["PlanDate"].ToString());
        Assert.Null(all.GetValue<string?>(0, "Note"));
        Assert.Equal("duplicate of a project order", all.GetValue<string>(1, "Note"));
        Assert.Equal(Friday, all.GetValue<DateOnly>(1, "PlanDate"));
    }

    [Fact]
    public void Publishing_another_day_leaves_a_days_decisions_current_and_republishing_it_makes_them_stale()
    {
        Plan(Monday, new Line("a", "1", "v", "Vessel", 10));
        Worklist list = Worklist();
        long seen = list.Version(Monday)!.Value;
        Assert.Null(list.Decide(Ask(Monday, "a", 10), seen, "planner").Refusal);

        Plan(Friday, new Line("a", "1", "v", "Vessel", 12));
        Assert.Equal(seen, list.Version(Monday));
        using (DataFrame lines = list.Of(Monday)!)
            Assert.False(lines.GetValue<bool>(0, Core.Decisions.Worklist.Stale));
        Assert.Null(list.Decide(Ask(Monday, "a", 10), seen, "planner").Refusal);

        Plan(Monday, new Line("a", "1", "v", "Vessel", 11));
        using (DataFrame lines = list.Of(Monday)!)
        {
            Assert.True(lines.GetValue<bool>(0, Core.Decisions.Worklist.Stale));
            Assert.Equal(11, lines.GetValue<long>(0, "OrderQty"));
            Assert.Equal(10, lines.GetValue<long>(0, "RecommendedQty"));
        }
        Assert.Equal(DecisionRefusal.Republished, list.Decide(Ask(Monday, "a", 11), seen, "planner").Refusal);
    }

    [Fact]
    public void A_draft_is_not_decided_on()
    {
        using (DataFrame rows = DataFrame.From<Line>([new("a", "1", "v", "Vessel", 10)]))
            new PlanLake(Lake, review: true).Write(MrpTable.Name, rows, Friday);
        Worklist list = Worklist();

        Assert.Null(list.Of(Friday));
        Assert.Equal(DecisionRefusal.NotPublished, list.Decide(Ask(Friday, "a", 10), null, "planner").Refusal);
    }

    [Theory]
    [InlineData("b", 10L, null, null, DecisionRefusal.NoSuchLine)]
    [InlineData("a", 7L, null, null, DecisionRefusal.Invalid)]               // changed without a reason
    [InlineData("a", 0L, null, null, DecisionRefusal.Invalid)]               // rejected without a reason
    [InlineData("a", -1L, ReasonCodes.Budget, null, DecisionRefusal.Invalid)]
    [InlineData("a", 7L, "felt_like_it", null, DecisionRefusal.Invalid)]
    [InlineData("a", 7L, ReasonCodes.Other, " ", DecisionRefusal.Invalid)]   // other, saying nothing
    public void Decisions_that_break_a_rule_are_refused(string item, long qty, string? reason, string? note, DecisionRefusal refusal)
    {
        Plan(Friday, new Line("a", "1", "v", "Vessel", 10));
        DecisionStore store = new(File);

        Assert.Equal(refusal, Worklist(store).Decide(Ask(Friday, item, qty, reason, note), null, "planner").Refusal);
        using DataFrame none = store.Decisions(Friday, history: true);
        Assert.Equal(0, none.Height);
    }

    [Fact]
    public void The_file_keeps_its_rules_and_its_history_whoever_writes_to_it()
    {
        DecisionStore store = new(File);
        store.Record(Ask(Friday, "a", 10), 1, 10, "planner");
        using SqliteConnection connection = new($"Data Source={File}");
        connection.Open();

        foreach (string sql in new[]
        {
            "UPDATE line_decision SET decided_qty = 3",
            "DELETE FROM line_decision",
            "INSERT INTO line_decision (plan_date, ITEMNUM, Warehouse, VendorCode, TransportMode, snapshot_id, recommended_qty, decided_qty, decided_by, decided_at) VALUES ('2025-07-18', 'a', '1', 'v', 'Vessel', 1, 10, 3, 'x', '2025-07-18 00:00:00.000')",
            "INSERT INTO line_decision (plan_date, ITEMNUM, Warehouse, VendorCode, TransportMode, snapshot_id, recommended_qty, decided_qty, decided_by, decided_at) VALUES ('2025-07-18', 'a', '1', 'v', 'Vessel', 'one', 10, 10, 'x', '2025-07-18 00:00:00.000')",
        })
        {
            using SqliteCommand command = connection.CreateCommand();
            command.CommandText = sql;
            Assert.Throws<SqliteException>(() => command.ExecuteNonQuery());
        }
        using SqliteCommand version = connection.CreateCommand();
        version.CommandText = "PRAGMA user_version";
        Assert.Equal((long)DecisionStore.Version, (long)version.ExecuteScalar()!);
    }

    [Fact]
    public void Reasons_are_the_files_added_and_retired_there_and_old_decisions_keep_theirs()
    {
        Plan(Friday, new Line("a", "1", "v", "Vessel", 10), new Line("b", "1", "v", "Vessel", 5));
        DecisionStore store = new(File);
        Worklist list = Worklist(store);
        Assert.Equal(
            [ReasonCodes.KnownDemand, ReasonCodes.ForecastTooHigh, ReasonCodes.VendorTerms, ReasonCodes.CombineOrders, ReasonCodes.DueOnly, ReasonCodes.Budget, ReasonCodes.MasterDataWrong, ReasonCodes.Other],
            store.Reasons().Select(r => r.Code));

        Reason added = store.SaveReason("planner", "shelf_life", "The item ages on the shelf", sort: 15);
        Assert.Equal(["known_demand", "shelf_life"], store.Reasons().Take(2).Select(r => r.Code));
        Assert.Null(list.Decide(Ask(Friday, "a", 4, "shelf_life"), null, "planner").Refusal);
        Assert.Equal(15, store.SaveReason("planner", "shelf_life", "Ages on the shelf", needsNote: true).Sort); // its place kept
        Assert.Equal(DecisionRefusal.Invalid, list.Decide(Ask(Friday, "b", 1, "shelf_life"), null, "planner").Refusal); // a note now needed

        Assert.True(store.RetireReason("planner", "shelf_life"));
        Assert.False(store.RetireReason("planner", "shelf_life"));
        Assert.DoesNotContain(store.Reasons(), r => r.Code == "shelf_life");
        Assert.Contains("inactive", list.Decide(Ask(Friday, "b", 1, "shelf_life", "old"), null, "planner").Message);
        using (DataFrame current = store.Decisions(Friday)) Assert.Equal("shelf_life", current.GetValue<string>(0, "ReasonCode"));
        Assert.Throws<ArgumentException>(() => store.SaveReason("planner", "Shelf Life", "x"));
        Assert.Throws<ArgumentException>(() => store.RetireReason("planner", "no_such"));

        // The file keeps the rules whatever writes to it.
        using SqliteConnection connection = new($"Data Source={File}");
        connection.Open();
        using (SqliteCommand on = connection.CreateCommand())
        {
            on.CommandText = "PRAGMA foreign_keys = ON";
            on.ExecuteNonQuery();
        }
        static string Insert(string reason, string note) =>
            "INSERT INTO line_decision (plan_date, ITEMNUM, Warehouse, VendorCode, TransportMode, snapshot_id, recommended_qty, decided_qty, reason_code, note, decided_by, decided_at) " +
            $"VALUES ('2025-07-18', 'b', '1', 'v', 'Vessel', 1, 5, 1, '{reason}', {note}, 'x', '2025-07-18 00:00:00.000')";
        foreach (string sql in new[] { Insert("no_such", "NULL"), Insert("shelf_life", "'old'"), Insert("other", "' '"), "DELETE FROM reason_code WHERE code = 'budget'", "UPDATE reason_code SET code = 'cash' WHERE code = 'budget'" })
        {
            using SqliteCommand command = connection.CreateCommand();
            command.CommandText = sql;
            Assert.Throws<SqliteException>(() => command.ExecuteNonQuery());
        }
        using (SqliteCommand right = connection.CreateCommand())
        {
            right.CommandText = Insert("budget", "NULL");
            Assert.Equal(1, right.ExecuteNonQuery());
        }
        _ = added;
    }

    [Fact]
    public async Task Writers_at_the_same_time_wait_for_each_other()
    {
        Plan(Friday, [.. Enumerable.Range(0, 8).Select(i => new Line($"i{i}", "1", "v", "Vessel", 10))]);
        _ = new DecisionStore(File);

        await Task.WhenAll(Enumerable.Range(0, 8).Select(i => Task.Run(() =>
        {
            // A store each, as two processes would have.
            DecisionStore store = new(File);
            for (int n = 0; n < 10; n++) store.Record(Ask(Friday, $"i{i}", 10), 1, 10, $"planner{i}");
        })));

        using DataFrame all = new DecisionStore(File).Decisions(Friday, history: true);
        Assert.Equal(80, all.Height);
        using DataFrame current = new DecisionStore(File).Decisions(Friday);
        Assert.Equal(8, current.Height);
    }

    [Fact]
    public void Under_review_a_draft_leaves_decisions_be_until_it_is_published()
    {
        PlanLake lake = new(Lake, review: true);
        void Draft(long qty)
        {
            using DataFrame rows = DataFrame.From<Line>([new("a", "1", "v", "Vessel", qty)]);
            lake.Write(MrpTable.Name, rows, Friday);
        }
        Draft(10);
        lake.Publish(MrpTable.Name, Friday);
        Worklist list = new(lake, new DecisionStore(File));
        long seen = list.Version(Friday)!.Value;
        Assert.Null(list.Decide(Ask(Friday, "a", 10), seen, "planner").Refusal);

        Draft(12);
        Assert.Equal(seen, list.Version(Friday));
        using (DataFrame lines = list.Of(Friday)!)
        {
            Assert.Equal(10, lines.GetValue<long>(0, "OrderQty"));
            Assert.False(lines.GetValue<bool>(0, Core.Decisions.Worklist.Stale));
        }
        Assert.Null(list.Decide(Ask(Friday, "a", 10), seen, "planner").Refusal);

        lake.Publish(MrpTable.Name, Friday);
        using (DataFrame lines = list.Of(Friday)!)
            Assert.True(lines.GetValue<bool>(0, Core.Decisions.Worklist.Stale));
        Assert.Equal(DecisionRefusal.Republished, list.Decide(Ask(Friday, "a", 12), seen, "planner").Refusal);
    }

    [Fact]
    public void The_recommended_quantity_is_found_by_the_engine()
    {
        Core.Decisions.Worklist.PlanLine[] plan = [new("a", "1", "v", "Vessel", 10), new("a", "1", "v", "Air", 2)];

        IQueryable<long> query = Core.Decisions.Worklist.Recommended(plan.AsPolarsQueryable(), new(Friday, "a", "1", "v", "Air"));

        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        Assert.Equal([2L], query.ToList());
    }

    // Through the API.

    private WebApplicationFactory<Program> Api() =>
        new WebApplicationFactory<Program>().WithWebHostBuilder(b => b.UseSetting("Qms:Lake", Lake).UseSetting("Qms:Overrides", File));

    private static async Task<DataFrame> Frame(HttpResponseMessage response) => DataFrame.ReadIpcStream(await response.Content.ReadAsByteArrayAsync());

    private static HttpRequestMessage Post(DecisionPost post, string? ifMatch)
    {
        HttpRequestMessage request = new(HttpMethod.Post, "/api/decisions") { Content = JsonContent.Create(post) };
        if (ifMatch != null) request.Headers.TryAddWithoutValidation("If-Match", ifMatch);
        return request;
    }

    [Fact]
    public async Task A_planner_reads_the_worklist_decides_and_reads_it_again()
    {
        Plan(Friday, new Line("a", "1", "v", "Vessel", 10), new Line("b", "1", "v", "Vessel", 5));
        using WebApplicationFactory<Program> api = Api();
        HttpClient client = api.Asking(File);

        HttpResponseMessage first = await client.GetAsync("/api/worklist?day=2025-07-18");
        Assert.Equal(HttpStatusCode.OK, first.StatusCode);
        string etag = first.Headers.ETag!.Tag;
        // Undecided lines still carry the decision's columns, typed for Arrow readers.
        using (ArrowStreamReader reader = new(new MemoryStream(await first.Content.ReadAsByteArrayAsync())))
        {
            RecordBatch batch = reader.ReadNextRecordBatch();
            Assert.Equal(ArrowTypeId.Int64, batch.Schema.GetFieldByName("DecidedQty").DataType.TypeId);
            Assert.Equal(ArrowTypeId.Timestamp, batch.Schema.GetFieldByName("DecidedAt").DataType.TypeId);
            Assert.Equal(ArrowTypeId.Boolean, batch.Schema.GetFieldByName(Core.Decisions.Worklist.Stale).DataType.TypeId);
            Assert.Equal(ArrowTypeId.StringView, batch.Schema.GetFieldByName("ReasonCode").DataType.TypeId);
        }

        HttpResponseMessage posted = await client.SendAsync(Post(new(Friday, "a", "1", "v", "Vessel", 0, ReasonCodes.MasterDataWrong), etag));
        Assert.Equal(HttpStatusCode.Created, posted.StatusCode);
        LineDecision? recorded = await posted.Content.ReadFromJsonAsync<LineDecision>();
        Assert.Equal(10, recorded!.RecommendedQty);
        Assert.Equal(Someone.Planner.Login, recorded.DecidedBy);

        // A decision sends the list again: the old ETag is not current.
        HttpRequestMessage again = new(HttpMethod.Get, "/api/worklist?day=2025-07-18");
        again.Headers.TryAddWithoutValidation("If-None-Match", etag);
        HttpResponseMessage second = await client.SendAsync(again);
        Assert.Equal(HttpStatusCode.OK, second.StatusCode);
        using DataFrame lines = await Frame(second);
        Assert.Equal(0, lines.GetValue<long>(0, "DecidedQty"));
        Assert.Null(lines.GetValue<long?>(1, "DecidedQty"));

        // The same ETag still decides: only the plan counts for If-Match, not others' decisions.
        HttpResponseMessage another = await client.SendAsync(Post(new(Friday, "b", "1", "v", "Vessel", 5), etag));
        Assert.Equal(HttpStatusCode.Created, another.StatusCode);
        using DataFrame decided = await Frame(await client.GetAsync("/api/decisions?day=2025-07-18"));
        Assert.Equal(2, decided.Height);
    }

    [Fact]
    public async Task Decisions_on_a_plan_since_published_again_or_on_nothing_are_refused()
    {
        Plan(Friday, new Line("a", "1", "v", "Vessel", 10));
        using WebApplicationFactory<Program> api = Api();
        HttpClient client = api.Asking(File);
        string etag = (await client.GetAsync("/api/worklist?day=2025-07-18")).Headers.ETag!.Tag;
        Plan(Friday, new Line("a", "1", "v", "Vessel", 12));

        Assert.Equal(HttpStatusCode.Conflict, (await client.SendAsync(Post(new(Friday, "a", "1", "v", "Vessel", 10), etag))).StatusCode);
        Assert.Equal((HttpStatusCode)428, (await client.SendAsync(Post(new(Friday, "a", "1", "v", "Vessel", 12), null))).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await client.SendAsync(Post(new(Friday, "z", "1", "v", "Vessel", 1), "*"))).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await client.SendAsync(Post(new(Monday, "a", "1", "v", "Vessel", 1), "*"))).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await client.SendAsync(Post(new(Friday, "a", "1", "v", "Vessel", 3), "*"))).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await client.GetAsync("/api/worklist?day=2025-07-14")).StatusCode);

        // A line not named in full is the asker's error, not the server's.
        HttpRequestMessage partial = new(HttpMethod.Post, "/api/decisions")
        {
            Content = new StringContent("""{"day":"2025-07-18","itemNum":"a","decidedQty":10}""", System.Text.Encoding.UTF8, "application/json"),
        };
        partial.Headers.TryAddWithoutValidation("If-Match", "*");
        Assert.Equal(HttpStatusCode.BadRequest, (await client.SendAsync(partial)).StatusCode);
    }
}
