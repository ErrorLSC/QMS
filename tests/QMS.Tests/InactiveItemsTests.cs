using Microsoft.Data.Sqlite;
using Polars.CSharp;
using QMS.Core.Changes;
using QMS.Core.Decisions;
using QMS.Core.Demand;
using QMS.Core.Storage;

namespace QMS.Tests;

public sealed class InactiveItemsTests : IDisposable
{
    private sealed record Place(string ITEMNUM, string Warehouse, long MOQ);

    private static readonly DateOnly Friday = new(2025, 7, 18);

    private readonly string _root = Path.Combine(Path.GetTempPath(), $"qms-inactive-{Guid.NewGuid():N}");
    private string Planners => Path.Combine(_root, "overrides.db");

    public InactiveItemsTests() => Directory.CreateDirectory(_root);

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        Directory.Delete(_root, recursive: true);
    }

    private static DataFrame Rows() => DataFrame.From<Place>([new("direct", "5", 1), new("a", "5", 2), new("direct", "6", 3), new("half", "5", 4), new("half", "6", 5)]);

    private static string[] Show(DataFrame rows) => [.. Enumerable.Range(0, (int)rows.Height).Select(i => $"{rows.GetValue<string>(i, "ITEMNUM")} {rows.GetValue<string>(i, "Warehouse")}")];

    private List<InactiveItem> Inactive()
    {
        InactiveItems items = new(Planners);
        items.Set(["direct"], null, "sent straight to the customer", "planner");
        items.Set(["half"], "6", "sent straight to the customer", "planner");
        return items.Now();
    }

    [Fact]
    public void An_item_is_left_out_everywhere_or_in_a_warehouse_until_it_is_taken_back()
    {
        InactiveItems items = new(Planners);
        Assert.Equal(2, items.Set(["a", "b", "a"], null, " direct ", "planner"));
        Assert.Equal(1, items.Set(["b", "c"], null, "again", "other"));
        Assert.Equal(1, items.Set(["a"], "5", "there too", "planner")); // of its own
        Assert.Equal(["a  direct", "a 5 there too", "b  direct", "c  again"], items.Now().Select(i => $"{i.ITEMNUM} {i.Warehouse} {i.Reason}"));
        Assert.Equal(1, items.End(["a", "z"], null, "planner"));
        Assert.Equal(["a 5", "b ", "c "], items.Now().Select(i => $"{i.ITEMNUM} {i.Warehouse}"));
        Assert.Equal(1, items.Set(["a"], null, "once more", "planner"));
        Assert.Throws<ArgumentException>(() => items.Set(["d"], null, " ", "planner"));
        using SqliteConnection connection = new OverridesFile(Planners).Open();
        Assert.Contains("not deleted", Assert.Throws<SqliteException>(() => OverridesFile.Execute(connection, "DELETE FROM inactive_item")).Message);
    }

    [Fact]
    public void A_run_reads_no_row_of_them_and_keeps_the_order_and_the_columns_asked_for()
    {
        using RawTables raw = new(("IWI", Rows()), ("IIM", Rows()));
        LakeStore store = new(new PlanLake(Path.Combine(_root, "lake")), raw, Friday) { Inactive = Inactive() };
        using (DataFrame all = store.Read("IWI")) Assert.Equal(["a 5", "half 5"], Show(all));
        using (DataFrame some = store.Read("IWI", "MOQ"))
        {
            Assert.Equal(["MOQ"], some.Columns);
            Assert.Equal([2, 4], Enumerable.Range(0, (int)some.Height).Select(i => some.GetValue<long>(i, "MOQ")));
        }
        using DataFrame masters = store.Read("IIM"); // what an item is stays known
        Assert.Equal(5, masters.Height);
    }

    [Fact]
    public void What_earlier_runs_kept_of_them_is_gone_from_the_next_and_stays_in_theirs()
    {
        PlanLake lake = new(Path.Combine(_root, "lake"));
        using RawTables none = new();
        DeltaRules rules = new(["ITEMNUM", "Warehouse"]);
        using (DataFrame before = Rows()) lake.Write(SafetyTable.Name, before, Friday.AddDays(-7));

        LakeStore store = new(lake, none, Friday) { Inactive = Inactive() };
        using (DataFrame read = store.Read(SafetyTable.Name)) Assert.Equal(["a 5", "half 5"], Show(read));
        using (DataFrame incoming = DataFrame.From<Place>([new("a", "5", 9)]))
        using (store.Update(SafetyTable.Name, incoming, rules, DateTime.Now, "run")) { } // a merge does not carry them on
        using (DataFrame merged = lake.ReadDay(SafetyTable.Name, Friday, PlanLake.Draft)) Assert.Equal(["a 5", "half 5"], Show(merged));
        using (DataFrame old = lake.ReadDay(SafetyTable.Name, Friday.AddDays(-7), PlanLake.Draft)) Assert.Equal(5, old.Height);

        using DataFrame planned = DataFrame.From<Place>([new("a", "5", 9), new("half", "5", 4)]);
        lake.Publish(SafetyTable.Name, Friday);
        LakeStore later = new(lake, none, Friday.AddDays(-7)) { Inactive = Inactive() };
        Assert.Equal(3, later.Replace(SafetyTable.Name, planned, rules).Removed); // said, not silent
    }
}
