using System.Diagnostics;
using Bunit;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Polars.CSharp;
using QMS.Core.Decisions;
using QMS.Core.Demand;
using QMS.Core.Storage;
using QMS.Web;
using QMS.Web.Components.Pages;

namespace QMS.Tests;

/// <summary>A plan whose order history is in doubt waits for an approval, of those doubts and by someone who may.</summary>
public sealed class PlanReleasesTests : IDisposable
{
    private static readonly DateOnly Friday = new(2025, 7, 18), Today = DateOnly.FromDateTime(DateTime.Today);

    private readonly string _root = Path.Combine(Path.GetTempPath(), $"qms-release-{Guid.NewGuid():N}");
    private readonly BunitContext _page = new();

    private string Planners => Path.Combine(_root, "overrides.db");
    private PlanLake Lake => new(Path.Combine(_root, "lake"));
    private LakeStore Store => new(Lake, new LakeWarehouse(Lake), Friday);
    private PlanReleases Releases => new(Planners);

    private sealed record Master(string ITEMNUM, string? IDESC, double? ISCST);

    public PlanReleasesTests()
    {
        Directory.CreateDirectory(_root);
        Someone.AtDesk(_page.Services, Path.Combine(_root, "lake"), Planners);
        _page.JSInterop.Mode = JSRuntimeMode.Loose;
        using DataFrame masters = DataFrame.From<Master>([new("a", "SEAL", 100)]);
        Lake.Seed("IIM", masters, byDay: false);
    }

    public void Dispose()
    {
        _page.Dispose();
        PageWaits.DeleteFolder(_root);
    }

    private static DemandAlert Doubt(string kind, double now, double usual, string warehouse = "") =>
        new(kind, "", warehouse, null, null, now, usual, usual, usual, 0, null, null, null, null, null, null, null, Friday);

    /// <summary>A draft with these doubts, and an item's surge, which is none.</summary>
    private void Draft(params DemandAlert[] doubts)
    {
        using DataFrame rows = DataFrame.From<DemandAlert>([.. doubts, Doubt(DemandAlerts.Surge, 9, 1) with { ITEMNUM = "a", Warehouse = "1" }]);
        Store.Overwrite(DemandAlerts.Name, rows);
    }

    private static readonly DemandAlert Missing = Doubt(DemandAlerts.LinesMissing, 8_902, 21_809);

    private long Owner(bool releases = true) => new Approvers(Planners).Save("test", "owner@example.com", "Olive", "Data Owner", 0, flights: !releases, releases: releases).Id;

    [Fact]
    public void A_plan_with_nothing_in_doubt_needs_nobody()
    {
        Draft();
        ReleaseCase found = Releases.Of(Store);
        Assert.Equal((0, false), (found.Doubts.Count, found.Held));
        Assert.Contains("requires no approval", Releases.Record(Store, Approval.Approved, Owner(), Today, "ok", "planner").Message);
        Assert.False(new PlanReleases(null).Of(Store).Held); // no planners' file either
    }

    [Fact]
    public void One_in_doubt_is_held_until_approved_and_an_approval_is_of_those_doubts_alone()
    {
        Draft(Missing);
        Assert.True(Releases.Of(Store).Held);
        Assert.True(new PlanReleases(null).Of(Store).Held);
        long owner = Owner();

        Assert.Null(Releases.Record(Store, Approval.Asked, owner, Today, null, "planner").Message);
        Assert.Equal((Approval.Asked, true), (Releases.Of(Store).State, Releases.Of(Store).Held)); // asked is not answered
        Assert.Null(Releases.Record(Store, Approval.Approved, owner, Today, "Re: go ahead", "planner").Message);
        Assert.Equal((Approval.Approved, false), (Releases.Of(Store).State, Releases.Of(Store).Held));
        Assert.Contains("already approved", Releases.Record(Store, Approval.Asked, owner, Today, null, "planner").Message);

        // Planned again on the same data: the same question. On others: another.
        Draft(Missing);
        Assert.False(Releases.Of(Store).Held);
        Draft(Missing with { Recent = 5_000 });
        Assert.Equal((Approval.Open, true, true), (Releases.Of(Store).State, Releases.Of(Store).Earlier, Releases.Of(Store).Held));
        Draft(Missing, Doubt(DemandAlerts.DataGap, 10, 90, "5"));
        Assert.True(Releases.Of(Store).Held);

        // Taken back.
        Draft(Missing);
        Assert.Null(Releases.Record(Store, Approval.Approved, owner, Today, "yes", "planner").Message);
        Assert.Null(Releases.Record(Store, Approval.Declined, owner, Today, null, "planner").Message);
        Assert.True(Releases.Of(Store).Held);
    }

    [Fact]
    public void Nobody_releases_a_plan_who_may_not_nor_without_saying_why_nor_unseen()
    {
        Draft(Missing);
        // The one approver there is to begin with approves flights; so does this one, for now.
        Assert.Contains("plan approval authority", Releases.Record(Store, Approval.Approved, 1, Today, "ok", "planner").Message);
        Assert.Empty(new Approvers(Planners).OfReleases());
        Assert.Contains("plan approval authority", Releases.Record(Store, Approval.Approved, Owner(releases: false), Today, "ok", "planner").Message);
        long owner = Owner();
        Assert.Equal(["LSC"], new Approvers(Planners).OfFlights().Select(a => a.Name));
        Assert.Contains("the approver's comment", Releases.Record(Store, Approval.Approved, owner, Today, " ", "planner").Message);
        Assert.Contains("in the future", Releases.Record(Store, Approval.Approved, owner, Today.AddDays(1), "ok", "planner").Message);
        Assert.Contains("data has changed", Releases.Record(Store, Approval.Approved, owner, Today, "ok", "planner", seen: "LinesMissing 1/2").Message);
        Assert.Throws<ArgumentException>(() => new Approvers(Planners).Save("test", "x@example.com", "x", "y", 1, flights: false));

        // The file itself says so too, and keeps what was answered.
        Releases.Record(Store, Approval.Declined, owner, Today, null, "planner");
        using SqliteConnection connection = new OverridesFile(Planners).Open();
        Assert.Contains("may not release", Assert.Throws<SqliteException>(() => OverridesFile.Execute(connection,
            "INSERT INTO approval (kind, plan_date, subject, state, approver_id, approver_name, approver_email, approver_title, answered_on, note, recorded_by, recorded_at) SELECT kind, plan_date, subject, 'approved', 1, 'LSC', approver_email, approver_title, answered_on, 'ok', recorded_by, recorded_at FROM approval")).Message);
        Assert.Contains("append-only", Assert.Throws<SqliteException>(() => OverridesFile.Execute(connection, "DELETE FROM approval")).Message);
    }

    [Fact]
    public void The_page_shows_the_doubts_writes_the_letter_and_records_the_answer()
    {
        Assert.Contains("No plan requires approval", Shown().Markup);
        Draft(Missing);
        Assert.Contains("No approver is configured", Shown().Markup);
        Owner();
        IRenderedComponent<PlanRelease> page = Shown();
        Assert.Contains("8,902 of 21,809 numbered lines are present", page.Find(".doubt").TextContent);
        string letter = page.Find("textarea").GetAttribute("value")!;
        Assert.Contains("Dear Olive,", letter);
        Assert.Contains("- Order lines are missing: 8,902 of 21,809 numbered lines are present.", letter);

        AngleSharp.Dom.IElement Button(string text) => page.FindAll("button").Single(b => b.TextContent.StartsWith(text));
        Assert.True(Button("Approve publication").HasAttribute("disabled")); // not without what they wrote
        page.Find("input[type=text]").Input("Re: it is Golden Week");
        Button("Approve publication").Click();
        page.WaitForAssertion(() => Assert.Equal("Approved", page.Find(".state").TextContent));
        Assert.Contains("approved: Olive (Data Owner)", page.Find(".why").TextContent);
        Assert.False(Releases.Of(Store).Held);

        IRenderedComponent<PlanRelease> Shown()
        {
            IRenderedComponent<PlanRelease> shown = _page.Render<PlanRelease>();
            shown.WaitForAssertion(() => Assert.DoesNotContain("Checking the order history", shown.Markup), TimeSpan.FromSeconds(10));
            return shown;
        }
    }
}

/// <summary>The same through the commands: an import that lost seven order lines in ten.</summary>
public sealed class LostImportTests(MockEnvironment mock) : IClassFixture<MockEnvironment>
{
    [Fact]
    public void No_command_publishes_a_plan_of_an_import_that_lost_orders_until_it_is_approved()
    {
        Assert.True(mock.ExitCode == 0, mock.Output);
        const string day = "2026-12-31";
        PlanLake lake = new(Path.Combine(mock.Root, "lake"));
        string database = Path.Combine(mock.Root, "lost.db"), settings = Path.Combine(mock.Root, "qms.toml");
        File.Copy(Path.Combine(mock.Root, "warehouse.db"), database);
        using (SqliteConnection lost = new($"Data Source={database};Pooling=False"))
        {
            lost.Open();
            OverridesFile.Execute(lost, "DELETE FROM DEMANDHISTORY_RAW WHERE (rowid * 2654435761) % 10 < 7");
        }
        (int Code, string Output) Qms(params string[] args)
        {
            ProcessStartInfo start = new("dotnet", [Path.Combine(AppContext.BaseDirectory, "qms.dll"), .. args, "--config", settings]) { RedirectStandardOutput = true };
            using Process qms = Process.Start(start)!;
            string output = qms.StandardOutput.ReadToEnd();
            qms.WaitForExit();
            return (qms.ExitCode, output);
        }
        long? Published(string table) => lake.SnapshotOf(table, PlanLake.Main);

        Assert.Equal(0, Qms("lake", "import", database).Code);
        (long? forecast, long? alerts) = (Published(ForecastTable.Name), Published(DemandAlerts.Name));
        // A step alone, which does not look for lost lines itself; then the one that does; then by hand.
        (int code, string said) = Qms("forecast", day);
        Assert.True(code == 1 && said.Contains("Order history is missing") && said.Contains("is held"), said);
        Assert.Equal(1, Qms("alerts", day).Code);
        Assert.Equal(1, Qms("lake", "publish", day).Code);
        Assert.Equal((forecast, alerts), (Published(ForecastTable.Name), Published(DemandAlerts.Name)));

        Assert.Equal(1, Qms("release", "record", day, "approved", "--approver", "team.lead@example.com", "--note", "ok").Code); // flights only
        Assert.Equal(0, Qms("release", "record", day, "approved", "--approver", "director@example.com", "--note", "Re: known, publish").Code);
        (code, said) = Qms("lake", "publish", day);
        Assert.True(code == 0, said);
        Assert.NotEqual(forecast, Published(ForecastTable.Name));
        Assert.NotEqual(alerts, Published(DemandAlerts.Name));
    }
}
