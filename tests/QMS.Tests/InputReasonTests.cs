using Microsoft.Data.Sqlite;
using Polars.CSharp;
using QMS.Core.Decisions;
using QMS.Core.Scenarios;

namespace QMS.Tests;

public sealed class InputReasonTests : IDisposable
{
    private static readonly DateOnly July11 = new(2025, 7, 11), July18 = new(2025, 7, 18);

    private readonly string _root = Directory.CreateTempSubdirectory("qms-reasons-").FullName;

    private string File => Path.Combine(_root, "overrides.db");

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        Directory.Delete(_root, recursive: true);
    }

    private sealed record Vendor(string VendorCode, string TransportMode, long? TransportLeadTimeDays, string? IS_ACTIVE, string? GlobalCode);

    private static RawTables Master() => new(("VENDOR_MASTER", DataFrame.From<Vendor>([new("v", "Truck", 0, "Y", "V")])));

    private static ScenarioOverlay Prepare(string? reason, string? note = null) => new(Overlays.VendorPrepare, null, null, "v", null, Overlays.PrepareDays, "240", note, reason);

    private static ScenarioOverlay Transport(string? reason, string? note = null) => new("VENDOR_MASTER", null, null, "v", "Truck", "TransportLeadTimeDays", "3", note, reason);

    [Fact]
    public void A_reason_chosen_gives_the_cell_its_words_and_only_other_is_written_out()
    {
        ScenarioStore store = new(File);
        Scenario s = store.Create("slow", null, "planner");
        using RawTables master = Master();
        store.Set(s.Id, [Prepare("slower_service"), Transport("other", "a new forwarder")], master, "planner");
        Assert.Equal([("Longer processing time at vendor", "slower_service"), ("a new forwarder", "other")], store.Overlays(s.Id).Select(o => (o.Overlay.Note!, o.Overlay.ReasonCode!)));

        string[] Refused(params ScenarioOverlay[] cells) => [.. Assert.Throws<OverlayException>(() => store.Set(s.Id, cells, master, "planner")).Problems];
        Assert.Contains("Other: an explanation is required", Assert.Single(Refused(Prepare("other", " "))));
        Assert.Contains("Reason code port is not available", Assert.Single(Refused(Prepare("port")))); // the transport's
        // Days that come before the measured say why, the transport's too; other master data may.
        Assert.Contains("a reason is required", Assert.Single(Refused(Transport(null))));
        store.Set(s.Id, [new("VENDOR_MASTER", null, null, "v", "Truck", "IS_ACTIVE", "N")], master, "planner");
        Assert.Equal(3, store.Overlays(s.Id).Count);
    }

    [Fact]
    public void It_goes_with_the_cell_into_production_and_ending_chooses_one_too()
    {
        ScenarioStore store = new(File);
        Scenario s = store.Create("slow", null, "planner");
        using (RawTables master = Master()) store.Set(s.Id, [Prepare("material"), Transport("customs")], master, "planner");
        store.Published(s.Id, new(July11, new Dictionary<string, long?>(), "planner", DateTime.UtcNow), 0, "planner");
        ProductionOverrides production = new(File);
        List<ProductionOverride> made = production.Make(s.Id, [.. store.Overlays(s.Id).Select(o => o.Overlay)], July11, 30, "planner");
        Assert.Equal(["customs", "material"], made.Select(o => o.Cell.ReasonCode!).Order());
        Assert.EndsWith(": Material shortage at vendor", made.Single(o => o.Cell.ReasonCode == "material").Why);

        Assert.Throws<ArgumentException>(() => production.End(made[0].Id, July18, "planner", null));
        Assert.Throws<ArgumentException>(() => production.End(made[0].Id, July18, "planner", null, "other"));
        production.End(made[0].Id, July18, "planner", null, "back_to_normal");
        ProductionOverride ended = production.List().Single(o => o.Id == made[0].Id);
        Assert.Equal((July18, "Situation back to normal", "back_to_normal"), (ended.EndedOn, ended.EndNote, ended.EndReasonCode));
    }

    [Fact]
    public void The_lists_are_the_planners_own()
    {
        InputReasons reasons = new(File);
        Assert.All(InputReasons.Uses, use => Assert.Equal("other", reasons.List(use)[^1].Code));
        Assert.All(InputReasons.Uses, use => Assert.Equal(["other"], reasons.List(use).Where(r => r.NeedsNote).Select(r => r.Code)));
        reasons.Save("planner", InputReasons.Prepare, "tooling", "New tooling", sort: 5);
        Assert.Equal("tooling", reasons.List(InputReasons.Prepare)[0].Code);
        Assert.True(reasons.Retire("planner", InputReasons.Prepare, "tooling"));
        Assert.False(reasons.Retire("planner", InputReasons.Prepare, "tooling"));
        Assert.DoesNotContain(reasons.List(InputReasons.Prepare), r => r.Code == "tooling");
        Assert.Throws<ArgumentException>(() => reasons.Say(InputReasons.Prepare, "tooling", null));
        Assert.Throws<ArgumentException>(() => reasons.List("orders"));
    }

    [Fact]
    public void A_file_of_before_keeps_its_cells_without_a_reason_and_takes_them_from_now_on()
    {
        using (SqliteConnection before = new($"Data Source={File}"))
        {
            before.Open();
            foreach (string migration in OverridesFile.Migrations.Take(22)) OverridesFile.Execute(before, migration);
            OverridesFile.Execute(before, """
                INSERT INTO scenario VALUES (1, 'old', NULL, 'draft', 'p', '2025-07-11 08:00:00.000', '2025-07-11 08:00:00.000');
                INSERT INTO scenario_overlay VALUES (7, 1, 'VENDOR_MASTER', NULL, NULL, 'v', 'Truck', 'TransportLeadTimeDays', '3', NULL, 'p', '2025-07-11 08:00:00.000');
                PRAGMA user_version = 22;
                """);
        }
        ScenarioStore store = new(File);
        ScenarioOverlay kept = Assert.Single(store.Overlays(1)).Overlay;
        Assert.Equal((null, null, "3"), (kept.Note, kept.ReasonCode, kept.Value));
        using RawTables master = Master();
        Assert.Equal(0, store.Set(1, [Transport("season")], master, "planner"));
        Assert.Equal("Peak season or public holidays", Assert.Single(store.Overlays(1)).Overlay.Note);
    }
}
