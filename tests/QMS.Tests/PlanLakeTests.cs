using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Storage;

namespace QMS.Tests;

public sealed class PlanLakeTests : IDisposable
{
    private sealed record Line(string ITEMNUM, long OrderQty, DateOnly CalcDate);

    private static readonly DateOnly Monday = new(2025, 7, 14), Friday = new(2025, 7, 18);

    private readonly string _root = Path.Combine(Path.GetTempPath(), $"qms-lake-{Guid.NewGuid():N}");

    public void Dispose()
    {
        if (Directory.Exists(_root)) Directory.Delete(_root, recursive: true);
    }

    private static List<Line> Lines(DataFrame frame) => [.. frame.AsQueryable<Line>().OrderBy(l => l.CalcDate).ThenBy(l => l.ITEMNUM).ToList()];

    private static string[] Show(IEnumerable<Line> lines) => [.. lines.Select(l => $"{l.CalcDate:MM-dd} {l.ITEMNUM} {l.OrderQty}")];

    [Fact]
    public void A_day_planned_again_replaces_that_day_and_the_others_stay()
    {
        PlanLake lake = new(_root);
        using DataFrame monday = DataFrame.From<Line>([new("a", 1, Monday), new("b", 2, Monday)]);
        using DataFrame friday = DataFrame.From<Line>([new("a", 3, Friday)]);
        using DataFrame again = DataFrame.From<Line>([new("c", 4, Friday), new("d", 5, Friday)]);

        Assert.Equal(2, lake.Write("PLAN", monday, Monday));
        lake.Write("PLAN", friday, Friday);
        lake.Write("PLAN", again, Friday);

        using DataFrame all = DataFrame.ReadIceberg(lake.Location("PLAN"));
        Assert.Equal(["07-14 a 1", "07-14 b 2", "07-18 c 4", "07-18 d 5"], Show(Lines(all)));
        using DataFrame fridays = lake.Read("PLAN", Friday);
        Assert.Equal(["07-18 c 4", "07-18 d 5"], Show(Lines(fridays)));
        // Each write a snapshot: the first Friday's plan is still there to travel back to.
        using DataFrame snapshots = Iceberg.Snapshots(lake.Location("PLAN"));
        Assert.Equal(3, snapshots.Height);
        using DataFrame before = DataFrame.ReadIceberg(lake.Location("PLAN"), snapshotId: snapshots.GetValue<long>(1, "snapshot_id"));
        Assert.Equal(["07-14 a 1", "07-14 b 2", "07-18 a 3"], Show(Lines(before)));
    }

    [Fact]
    public void A_day_planned_again_with_nothing_to_order_is_left_empty()
    {
        PlanLake lake = new(_root);
        using DataFrame friday = DataFrame.From<Line>([new("a", 3, Friday)]);
        using DataFrame none = DataFrame.From<Line>([]);

        lake.Write("PLAN", friday, Friday);
        lake.Write("PLAN", none, Friday);

        using DataFrame rows = lake.Read("PLAN", Friday);
        Assert.Equal(0, rows.Height);
    }

    [Fact]
    public void Rows_of_another_day_or_without_one_are_refused()
    {
        PlanLake lake = new(_root);
        using DataFrame mixed = DataFrame.From<Line>([new("a", 1, Monday), new("b", 2, Friday)]);
        using DataFrame undated = DataFrame.From<Line>([new("a", 1, Monday)]).Drop("CalcDate");

        Assert.Contains("not planned as of 2025-07-18", Assert.Throws<ArgumentException>(() => lake.Write("PLAN", mixed, Friday)).Message);
        Assert.Contains("no CalcDate", Assert.Throws<ArgumentException>(() => lake.Write("PLAN", undated, Friday)).Message);
        Assert.False(Directory.Exists(lake.Location("PLAN")));
    }

    private static string Keys(DataFrame frame) => string.Join(",", frame.AsQueryable<Line>().Select(l => l.ITEMNUM).ToList().Order());

    [Fact]
    public void A_day_published_is_tagged_and_the_tag_keeps_that_plan()
    {
        PlanLake lake = new(_root);
        using DataFrame first = DataFrame.From<Line>([new("a", 1, Friday)]);
        using DataFrame second = DataFrame.From<Line>([new("b", 2, Friday)]);

        lake.Write("PLAN", first, Friday);
        long? tagged = lake.SnapshotOf("PLAN", PlanLake.Tag(Friday));
        lake.Write("PLAN", second, Friday);

        // Planned again, the tag moves to the new plan; the old one is a snapshot of its own still.
        Assert.NotNull(tagged);
        Assert.Equal(lake.SnapshotOf("PLAN", PlanLake.Main), lake.SnapshotOf("PLAN", PlanLake.Tag(Friday)));
        Assert.NotEqual(tagged, lake.SnapshotOf("PLAN", PlanLake.Tag(Friday)));
        using DataFrame published = lake.Read("PLAN", Friday, PlanLake.Tag(Friday));
        Assert.Equal(["07-18 b 2"], Show(Lines(published)));
    }

    [Fact]
    public void Under_review_a_plan_waits_in_the_draft_until_published()
    {
        PlanLake lake = new(_root, review: true);
        using DataFrame first = DataFrame.From<Line>([new("a", 1, Friday), new("b", 2, Friday)]);

        lake.Write("PLAN", first, Friday);

        // Nothing is published yet: main has no snapshot, the draft has the plan.
        using (DataFrame none = lake.Read("PLAN", Friday)) Assert.Equal(0, none.Height);
        using (LakeDiff diff = lake.Diff("PLAN", Friday, ["ITEMNUM"]))
            Assert.Equal((0L, 2L, "a,b", 0L, 0L), (diff.Published, diff.Drafted, Keys(diff.New), diff.Changed.Height, diff.Removed.Height));
        Assert.True(lake.Publish("PLAN", Friday));
        Assert.False(lake.Publish("PLAN", Friday));
        using (DataFrame published = lake.Read("PLAN", Friday)) Assert.Equal(["07-18 a 1", "07-18 b 2"], Show(Lines(published)));
        Assert.Equal(lake.SnapshotOf("PLAN", PlanLake.Main), lake.SnapshotOf("PLAN", PlanLake.Tag(Friday)));

        // Planned again: b changed, a gone, c new; main keeps the published plan until this is published or discarded.
        using DataFrame again = DataFrame.From<Line>([new("b", 5, Friday), new("c", 3, Friday)]);
        lake.Write("PLAN", again, Friday);
        using (LakeDiff diff = lake.Diff("PLAN", Friday, ["ITEMNUM"]))
            Assert.Equal(("c", "b", "a"), (Keys(diff.New), Keys(diff.Changed), Keys(diff.Removed)));
        using (DataFrame published = lake.Read("PLAN", Friday)) Assert.Equal(["07-18 a 1", "07-18 b 2"], Show(Lines(published)));

        Assert.True(lake.Discard("PLAN"));
        Assert.False(lake.Discard("PLAN"));
        using (DataFrame drafted = lake.Read("PLAN", Friday, PlanLake.Draft)) Assert.Equal(["07-18 a 1", "07-18 b 2"], Show(Lines(drafted)));

        lake.Write("PLAN", again, Friday);
        Assert.True(lake.Publish("PLAN", Friday));
        using (DataFrame published = lake.Read("PLAN", Friday)) Assert.Equal(["07-18 b 5", "07-18 c 3"], Show(Lines(published)));
    }

    [Fact]
    public void Maintenance_compacts_the_files_and_keeps_every_tagged_day()
    {
        PlanLake lake = new(_root);
        foreach (int i in Enumerable.Range(0, 6))
        {
            DateOnly day = Monday.AddDays(-7 * (i % 2));
            using DataFrame rows = DataFrame.From<Line>([new($"x{i}", i, day)]);
            lake.Write("PLAN", rows, day);
        }

        LakeUpkeep upkeep = lake.Maintain("PLAN", TimeSpan.Zero);

        Assert.Equal(6, upkeep.SnapshotsBefore);
        Assert.True(upkeep.SnapshotsAfter < upkeep.SnapshotsBefore, $"{upkeep}");
        using DataFrame week = lake.Read("PLAN", Monday.AddDays(-7), PlanLake.Tag(Monday.AddDays(-7)));
        Assert.Equal(["07-07 x5 5"], Show(Lines(week)));
        using DataFrame all = DataFrame.ReadIceberg(lake.Location("PLAN"));
        Assert.Equal(["07-07 x5 5", "07-14 x4 4"], Show(Lines(all)));
    }
}
