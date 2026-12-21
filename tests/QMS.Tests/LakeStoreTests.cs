using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Changes;
using QMS.Core.Demand;
using QMS.Core.Storage;
using Pl = Polars.CSharp.Polars;

namespace QMS.Tests;

public sealed class LakeStoreTests : IDisposable
{
    private sealed record Kind(string ITEMNUM, string Warehouse, string? DemandType, long? WeeksWithDemand);

    private sealed record Change(string ITEMNUM, string Warehouse, string FIELD_NAME, string? OLD_VALUE, string? NEW_VALUE, DateTime CHANGE_DATE, string? CHANGE_REASON);

    /// <summary>A warehouse with nothing but raw tables, which a lake store reads through it.</summary>
    private sealed class Warehouse : ITableStore
    {
        public List<string> Reads { get; } = [];

        public DataFrame Read(string table, params string[] columns)
        {
            Reads.Add(table);
            return DataFrame.From<Kind>([new("raw", "1", "x", 1)]);
        }

        public void Step(Action work) => work();
        public TableReplacement Replace(string table, DataFrame rows, DeltaRules rules) => throw new InvalidOperationException("the warehouse is read only");
        public TableDelta Update(string table, DataFrame incoming, DeltaRules rules, DateTime changedAt, string changeReason, string? logTable = null) =>
            throw new InvalidOperationException("the warehouse is read only");
        public void Overwrite(string table, DataFrame rows) => throw new InvalidOperationException("the warehouse is read only");
    }

    private static readonly DateOnly July11 = new(2025, 7, 11), July18 = new(2025, 7, 18);
    private static readonly DeltaRules Rules = new(["ITEMNUM", "Warehouse"], Monitored: ["DemandType"]);

    private readonly string _root = Path.Combine(Path.GetTempPath(), $"qms-store-{Guid.NewGuid():N}");

    public void Dispose()
    {
        if (Directory.Exists(_root)) Directory.Delete(_root, recursive: true);
    }

    private PlanLake Seeded()
    {
        PlanLake lake = new(_root);
        using DataFrame kinds = DataFrame.From<Kind>([new("a", "1", "Steady", 10), new("b", "1", "Lumpy", 3)]);
        using DataFrame log = DataFrame.From<Change>([new("a", "1", "DemandType", null, "Steady", new(2025, 1, 1), "seed")]);
        lake.Seed(DemandTypeTable.Name, kinds);
        lake.Seed(DemandTypeTable.Log, log, byDay: false);
        return lake;
    }

    private static string[] Show(DataFrame frame) =>
        [.. frame.AsQueryable<Kind>().ToList().Select(k => $"{k.ITEMNUM} {k.DemandType} {k.WeeksWithDemand}")];

    [Fact]
    public void A_merge_updates_rows_where_they_are_puts_new_ones_after_and_logs_the_changes()
    {
        PlanLake lake = Seeded();
        LakeStore store = new(lake, new Warehouse(), July11);
        using DataFrame incoming = DataFrame.From<Kind>([new("c", "1", "Steady", 1), new("a", "1", "Lumpy", 12), new("b", "1", "Lumpy", 3)]);

        using (TableDelta delta = store.Update(DemandTypeTable.Name, incoming, Rules, new(2025, 7, 11, 8, 0, 0), "run", DemandTypeTable.Log))
            Assert.Equal((1L, 1L), (delta.New.Height, delta.Changed.Height));

        using DataFrame read = store.Read(DemandTypeTable.Name);
        Assert.Equal(["a Lumpy 12", "b Lumpy 3", "c Steady 1"], Show(read));
        Assert.Equal(PlanLake.SeedDay, store.DaysRead[DemandTypeTable.Name]);
        using DataFrame log = store.Read(DemandTypeTable.Log);
        // The seed's change and the run's two (the new row's from null): a log is read in no particular order.
        Assert.Equal(["a run", "a seed", "c run"], log.AsQueryable<Change>().ToList().Select(c => $"{c.ITEMNUM} {c.CHANGE_REASON}").Order());
        // Nothing is published until the run is.
        using (DataFrame published = lake.ReadDay(DemandTypeTable.Name, PlanLake.SeedDay, PlanLake.Main)) Assert.Equal(2, published.Height);
        Assert.Equal(PlanLake.SeedDay, lake.LatestDay(DemandTypeTable.Name, July11, PlanLake.Main));
    }

    [Fact]
    public void A_run_reads_the_newest_day_at_or_before_its_own_and_publishing_moves_main_and_tags_it()
    {
        PlanLake lake = Seeded();
        using DataFrame week = DataFrame.From<Kind>([new("a", "1", "Lumpy", 12)]);
        LakeStore eleventh = new(lake, new Warehouse(), July11);
        TableReplacement replaced = eleventh.Replace(DemandTypeTable.Name, week, Rules);

        Assert.Equal(new TableReplacement(1, 0, 1, 1), replaced);
        Assert.Equal([DemandTypeTable.Name], eleventh.Publish()); // the log had nothing to add
        Assert.Equal(lake.SnapshotOf(DemandTypeTable.Name, PlanLake.Main), lake.SnapshotOf(DemandTypeTable.Name, PlanLake.Tag(July11)));

        // A later run reads the eleventh; an earlier one the seed.
        LakeStore eighteenth = new(lake, new Warehouse(), July18), tenth = new(lake, new Warehouse(), July11.AddDays(-1));
        using (DataFrame read = eighteenth.Read(DemandTypeTable.Name, "ITEMNUM", "Warehouse", "DemandType", "WeeksWithDemand")) Assert.Equal(["a Lumpy 12"], Show(read));
        using (DataFrame read = tenth.Read(DemandTypeTable.Name)) Assert.Equal(["a Steady 10", "b Lumpy 3"], Show(read));
        Assert.Equal(July11, eighteenth.DaysRead[DemandTypeTable.Name]);
    }

    private sealed record Level(string ITEMNUM, string Warehouse, double OnHand, double WeeklyDeviation, double? MeasuredOverStock);

    [Fact]
    public void Quantities_are_kept_to_three_places_a_negative_zero_as_zero_and_rates_as_computed()
    {
        PlanLake lake = new(_root);
        using DataFrame computed = DataFrame.From<Level>(
            [new("a", "1", 10.000000000000002, 2.8284271247461903, -1e-15), new("b", "1", 1.23456, 0.1234567, null), new("c", "1", 2.0005000001, 1, 0.0004)]);

        new LakeStore(lake, new Warehouse(), July18).Replace(StockHealth.Name, computed, new(["ITEMNUM", "Warehouse"]));

        using DataFrame kept = lake.ReadDay(StockHealth.Name, July18, PlanLake.Draft);
        Assert.Equal(
        [
            new("a", "1", 10, 2.8284271247461903, 0), new("b", "1", 1.235, 0.1234567, null), new Level("c", "1", 2.001, 1, 0),
        ], kept.AsQueryable<Level>().OrderBy(l => l.ITEMNUM).ToList());
        Assert.False(double.IsNegative(kept.AsQueryable<Level>().ToList().Single(l => l.ITEMNUM == "a").MeasuredOverStock!.Value)); // not -0
    }

    [Fact]
    public void A_new_days_draft_is_compared_with_the_newest_day_published_before_it()
    {
        PlanLake lake = Seeded();
        using DataFrame week = DataFrame.From<Kind>([new("a", "1", "Lumpy", 12), new("c", "1", "Steady", 1)]);

        new LakeStore(lake, new Warehouse(), July18).Overwrite(DemandTypeTable.Name, week);

        // Against the seed (a Steady 10, b Lumpy 3): a changed, c new, b gone; not all new.
        using LakeDiff diff = lake.Diff(DemandTypeTable.Name, July18, ["ITEMNUM", "Warehouse"]);
        Assert.Equal((2L, 2L, 1L, 1L, 1L), (diff.Published, diff.Drafted, diff.New.Height, diff.Changed.Height, diff.Removed.Height));
    }

    [Fact]
    public void A_run_that_fails_leaves_what_is_published_and_the_warehouse_serves_its_raw_tables()
    {
        PlanLake lake = Seeded();
        Warehouse warehouse = new();
        LakeStore store = new(lake, warehouse, July18);
        using DataFrame week = DataFrame.From<Kind>([new("z", "1", "Lumpy", 1)]);

        store.Overwrite(DemandTypeTable.Name, week);
        // The run fails here and never publishes: main is the seed still, the draft has the day.
        using (DataFrame main = lake.ReadDay(DemandTypeTable.Name, PlanLake.SeedDay, PlanLake.Main)) Assert.Equal(2, main.Height);
        Assert.Equal(PlanLake.SeedDay, lake.LatestDay(DemandTypeTable.Name, July18, PlanLake.Main));
        using (DataFrame raw = store.Read("IIM")) Assert.Equal(1, raw.Height);
        Assert.Equal(["IIM"], warehouse.Reads);
    }

    [Fact]
    public void The_chains_tables_need_no_seed_and_the_warehouses_must_have_been_imported()
    {
        PlanLake lake = new(_root);
        LakeStore store = new(lake, new LakeWarehouse(lake), July18);

        foreach (PlanTable table in PlanTables.All)
            using (DataFrame none = store.Read(table.Name))
            {
                Assert.Equal(0, none.Height);
                Assert.Empty(table.Key.Except(none.Columns));
            }
        using DataFrame orders = DataFrame.From<SmartOrder>([]);
        store.Overwrite(MrpTable.Name, orders);
        Assert.Contains("qms lake import", Assert.Throws<InvalidOperationException>(() => store.Read("IIM")).Message);
    }

    /// <summary>On the real warehouse: every row changed and changed back leaves the table as it was, each change logged.</summary>
    [WarehouseFact]
    public void The_warehouse_takes_changes_and_their_reversal()
    {
        PlanLake lake = Tests.Warehouse.InLake(_root);
        DeltaRules rules = new(["ITEMNUM", "Warehouse"], Monitored: ["DemandType", "ActivityLevel"], Excluded: ["ClassifyDate"]);
        using DataFrame original = Tests.Warehouse.Store(lake, July18).Read(DemandTypeTable.Name);
        using DataFrame edited = original.WithColumns(
            Pl.Lit("Test").Alias("DemandType"), (Pl.Col("WeeksWithDemand") + Pl.Lit(1L)).Alias("WeeksWithDemand"));
        long logged = LogRows();

        using (TableDelta there = Tests.Warehouse.Store(lake, July18).Update(DemandTypeTable.Name, edited, rules, new(2025, 7, 18, 9, 0, 0), "Test", DemandTypeTable.Log))
            Assert.Equal((0, original.Height, original.Height), (there.New.Height, there.Changed.Height, there.Log.Height));
        using (TableDelta back = Tests.Warehouse.Store(lake, July18).Update(DemandTypeTable.Name, original, rules, new(2025, 7, 18, 18, 30, 0), "Test", DemandTypeTable.Log))
            Assert.Equal((0, original.Height, original.Height), (back.New.Height, back.Changed.Height, back.Log.Height));

        using DataFrame now = Tests.Warehouse.Store(lake, July18).Read(DemandTypeTable.Name);
        using DataFrame was = original.Sort(["ITEMNUM", "Warehouse"]), @is = now.Sort(["ITEMNUM", "Warehouse"]);
        Assert.True(was.Equals(@is));
        Assert.Equal(logged + 2 * original.Height, LogRows());

        long LogRows()
        {
            using DataFrame log = Tests.Warehouse.Store(lake, July18).Read(DemandTypeTable.Log);
            return log.Height;
        }
    }
}
