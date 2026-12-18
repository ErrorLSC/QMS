using Polars.CSharp;
using QMS.Core.Changes;
using static Polars.CSharp.Polars;

namespace QMS.Core.Storage;

/// <summary>A day's plan in the draft against the published one: the lines new, changed and gone.</summary>
public sealed record LakeDiff(long Published, long Drafted, DataFrame New, DataFrame Changed, DataFrame Removed) : IDisposable
{
    public void Dispose()
    {
        New.Dispose();
        Changed.Dispose();
        Removed.Dispose();
    }
}

/// <summary>What maintenance did to a table: snapshots and data files before and after.</summary>
public sealed record LakeUpkeep(string Table, int SnapshotsBefore, int SnapshotsAfter, long FilesBefore, long FilesAfter, int Orphans);

/// <summary>
/// The plans kept in a local lake: each table of the chain (<see cref="PlanTables"/>) as an Apache Iceberg table under
/// <see cref="Root"/>, as it was after the run of a day, a column <see cref="Day"/> added and partitioned by. A day
/// planned again replaces that day's rows; the other days stay, and every write is a snapshot of its own (time travel).
/// </summary>
/// <remarks>
/// <para>
/// The table's <c>main</c> branch holds the published plans, and each day published is tagged
/// (<see cref="Tag"/>), which keeps its snapshot through maintenance. With <paramref name="review"/>, a plan is written
/// to the <see cref="Draft"/> branch instead and reaches <c>main</c> only when published (<see cref="Publish"/>), or is
/// discarded (<see cref="Discard"/>); without it, a write is published at once.
/// </para>
/// <para>
/// One process writes the lake at a time (a run); the tables are published one by one, not together.
/// </para>
/// </remarks>
public sealed class PlanLake(string root, bool review = false)
{
    /// <summary>The column the lake adds to every table: the day of the run, the as-of date.</summary>
    public const string Day = "PlanDate";

    /// <summary>The branch plans are written to before they are published, with review.</summary>
    public const string Draft = "draft";

    public const string Main = "main";

    public string Root { get; } = Path.GetFullPath(root);

    /// <summary>Whether plans are written to the draft and published by hand.</summary>
    public bool Review { get; } = review;

    /// <summary>The tag of the day published.</summary>
    public static string Tag(DateOnly asOf) => $"plan-{asOf:yyyy-MM-dd}";

    /// <summary>Where a table of the database lies in the lake: its name in lower case.</summary>
    public string Location(string table) => Path.Combine(Root, table.ToLowerInvariant());

    /// <summary>Whether the lake has the table.</summary>
    public bool Has(string table) => Directory.Exists(Path.Combine(Location(table), "metadata"));

    /// <summary>
    /// Puts <paramref name="table"/>'s rows after the run of <paramref name="asOf"/> (<see cref="Day"/> added) in place of
    /// that day's, the table made (partitioned by the day) if it is not there: in the draft with <see cref="Review"/>,
    /// else published. No rows leave the day empty.
    /// </summary>
    /// <returns>The rows written.</returns>
    public long Write(string table, DataFrame rows, DateOnly asOf)
    {
        if (rows.Columns.Contains(Day))
            throw new ArgumentException($"{table} has a column {Day} of its own: the lake adds it, the day of the run.", nameof(rows));
        using DataFrame dated = rows.WithColumns(Lit(asOf).Alias(Day));

        string location = Location(table);
        IcebergPartitionField[] byDay = [IcebergPartitionField.Identity(Day)];
        if (Review)
        {
            // The table is made empty, so that a plan never reaches main unpublished.
            if (!Has(table))
                using (PolarsSchema schema = dated.Schema)
                    Iceberg.CreateTable(location, schema, byDay);
            if (SnapshotOf(table, Draft) == null) Iceberg.CreateBranch(location, Draft, ifNotExists: true);
            dated.WriteIceberg(location, IcebergSaveMode.Overwrite, overwriteWhere: Col(Day) == Lit(asOf), branch: Draft);
            return dated.Height;
        }

        if (Has(table))
            dated.WriteIceberg(location, IcebergSaveMode.Overwrite, overwriteWhere: Col(Day) == Lit(asOf));
        else
            dated.WriteIceberg(location, partitionBy: byDay);
        Iceberg.ReplaceTag(location, Tag(asOf), orCreate: true);
        return dated.Height;
    }

    /// <summary>Copies a table of <paramref name="database"/> to the lake as planned as of <paramref name="asOf"/>.</summary>
    public long Copy(DuckDbAdbc database, string table, DateOnly asOf)
    {
        using DataFrame rows = database.Query($"SELECT * FROM {table}");
        return Write(table, rows, asOf);
    }

    /// <summary>
    /// Publishes the draft: <c>main</c> moves forward to it, and <paramref name="asOf"/> is tagged. False where the
    /// draft holds nothing new (main is there already, or there is no draft).
    /// </summary>
    public bool Publish(string table, DateOnly asOf)
    {
        long? draft = SnapshotOf(table, Draft), main = SnapshotOf(table, Main);
        if (draft == null || draft == main) return false;
        string location = Location(table);
        if (main == null) Iceberg.ReplaceBranch(location, Main, draft, orCreate: true);
        else Iceberg.FastForward(location, Main, Draft);
        Iceberg.ReplaceTag(location, Tag(asOf), orCreate: true);
        return true;
    }

    /// <summary>Discards the draft: it goes back to what is published. False where there was nothing to discard.</summary>
    public bool Discard(string table)
    {
        long? draft = SnapshotOf(table, Draft), main = SnapshotOf(table, Main);
        if (draft == null || draft == main) return false;
        if (main == null) Iceberg.DropBranch(Location(table), Draft);
        else Iceberg.ReplaceBranch(Location(table), Draft, main);
        return true;
    }

    /// <summary>
    /// The rows of a table planned as of <paramref name="asOf"/> (every day's without it): published, or of a branch or
    /// tag (<paramref name="reference"/>). None where the reference has no snapshot yet.
    /// </summary>
    public DataFrame Read(string table, DateOnly? asOf, string? reference = null)
    {
        string location = Location(table);
        if (SnapshotOf(table, reference ?? Main) == null)
        {
            using DataFrame empty = DataFrame.ReadIceberg(location);
            return empty.Slice(0, 0);
        }
        if (asOf is not DateOnly day) return DataFrame.ReadIceberg(location, reference: reference);
        using LazyFrame scan = LazyFrame.ScanIceberg(location, reference: reference);
        return scan.Filter(Col(Day) == Lit(day)).Collect();
    }

    /// <summary>The draft of <paramref name="asOf"/> against what is published, line by line by <paramref name="key"/>.</summary>
    public LakeDiff Diff(string table, DateOnly asOf, IReadOnlyList<string> key)
    {
        using DataFrame published = Read(table, asOf);
        using DataFrame drafted = Read(table, asOf, SnapshotOf(table, Draft) == null ? Main : Draft);
        DeltaRules rules = new(key, Excluded: [Day]);
        TableDelta forward = TableDelta.Between(published, drafted, rules, default, "");
        TableDelta back = TableDelta.Between(drafted, published, rules, default, "");
        back.Changed.Dispose();
        back.Log.Dispose();
        forward.Log.Dispose();
        return new(published.Height, drafted.Height, forward.New, forward.Changed, back.New);
    }

    /// <summary>The snapshot a branch or tag of the table points at; null where it has none (or the table is not there).</summary>
    public long? SnapshotOf(string table, string reference)
    {
        if (!Has(table)) return null;
        using DataFrame refs = Iceberg.Refs(Location(table));
        using DataFrame found = refs.Filter(Col("name") == Lit(reference));
        return found.Height == 0 ? null : found.GetValue<long>(0, "snapshot_id");
    }

    /// <summary>
    /// Keeps the table lean: snapshots older than <paramref name="keep"/> expire (each branch's newest and every tagged
    /// day stay), small data files and the manifests are compacted, and files no snapshot reaches are deleted.
    /// </summary>
    public LakeUpkeep Maintain(string table, TimeSpan keep)
    {
        string location = Location(table);
        IcebergTableDetail before = Iceberg.Detail(location);
        Iceberg.ExpireSnapshots(location, olderThan: keep, retainLast: 1);
        Iceberg.RewriteDataFiles(location);
        Iceberg.RewriteManifests(location);
        int orphans = Iceberg.FindOrphanFiles(location).Count;
        Iceberg.RemoveOrphanFiles(location);
        IcebergTableDetail after = Iceberg.Detail(location);
        return new(table, before.SnapshotCount, after.SnapshotCount, before.NumFiles ?? 0, after.NumFiles ?? 0, orphans);
    }
}
