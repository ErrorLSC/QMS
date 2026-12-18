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
}
