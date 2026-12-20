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

    /// <summary>The days a table was published for (its tags), the newest first.</summary>
    public List<DateOnly> PublishedDays(string table)
    {
        if (!Has(table)) return [];
        using DataFrame refs = Iceberg.Refs(Location(table));
        List<DateOnly> days = [];
        for (int i = 0; i < refs.Height; i++)
            if (refs.GetValue<string>(i, "name") is string name && name.StartsWith("plan-", StringComparison.Ordinal)
                && DateOnly.TryParseExact(name["plan-".Length..], "yyyy-MM-dd", System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.None, out DateOnly day))
                days.Add(day);
        return [.. days.OrderDescending()];
    }

    /// <summary>Where a table lies in the lake: its name in lower case.</summary>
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

    /// <summary>
    /// Publishes the draft (or another <paramref name="branch"/>, a scenario's): <c>main</c> moves forward to it, and
    /// <paramref name="asOf"/> is tagged. False where the branch holds nothing new (main is there already, or there is none).
    /// </summary>
    public bool Publish(string table, DateOnly asOf, string branch = Draft)
    {
        if (branch == Main) throw new ArgumentException("main is what is published: a branch is published to it.", nameof(branch));
        long? draft = SnapshotOf(table, branch), main = SnapshotOf(table, Main);
        if (draft == null || draft == main) return false;
        string location = Location(table);
        if (main == null) Iceberg.ReplaceBranch(location, Main, draft, orCreate: true);
        else Iceberg.FastForward(location, Main, branch);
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
            return LakeMigration.Named(table, empty.Slice(0, 0));
        }
        if (asOf is not DateOnly day) return LakeMigration.Named(table, DataFrame.ReadIceberg(location, reference: reference));
        using LazyFrame scan = LazyFrame.ScanIceberg(location, reference: reference);
        return LakeMigration.Named(table, scan.Filter(Col(Day) == Lit(day)).Collect());
    }

    /// <summary>
    /// The draft (or another <paramref name="branch"/>, a scenario's) of <paramref name="asOf"/> against what is published
    /// on the newest day at or before it (what a run reads), line by line by <paramref name="key"/>.
    /// </summary>
    public LakeDiff Diff(string table, DateOnly asOf, IReadOnlyList<string> key, string branch = Draft)
    {
        // Against what a run would read as published: the newest day at or before this one.
        using DataFrame published = LatestDay(table, asOf, Main) is DateOnly before ? ReadDay(table, before, Main) : Shape(table);
        string drafts = Current(table, branch);
        using DataFrame drafted = LatestDay(table, asOf, drafts) == asOf ? ReadDay(table, asOf, drafts) : Shape(table);
        DeltaRules rules = new(key);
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

    /// <summary>The day a table is kept under as the warehouse held it before any run (<see cref="Seed"/>): before every as-of.</summary>
    public static readonly DateOnly SeedDay = new(1970, 1, 1);

    /// <summary>The tag of a table as seeded.</summary>
    public const string SeedTag = "seed";

    /// <summary>The branch a run writing to <paramref name="branch"/> reads: that branch where the table has it, else what is published.</summary>
    public string Current(string table, string branch = Draft) => SnapshotOf(table, branch) != null ? branch : Main;

    /// <summary>The newest day kept at or before <paramref name="asOf"/> on <paramref name="reference"/>; null where there is none.</summary>
    public DateOnly? LatestDay(string table, DateOnly asOf, string reference)
    {
        if (SnapshotOf(table, reference) == null) return null;
        using LazyFrame scan = LazyFrame.ScanIceberg(Location(table), reference: reference);
        using LazyFrame days = scan.Select(Col(Day)).Filter(Col(Day) <= Lit(asOf)).Select(Col(Day).Max());
        using DataFrame newest = days.Collect();
        return newest.GetValue<DateOnly?>(0, Day);
    }

    /// <summary>A day's rows of a table, without <see cref="Day"/>.</summary>
    public DataFrame ReadDay(string table, DateOnly day, string reference)
    {
        using LazyFrame scan = LazyFrame.ScanIceberg(Location(table), reference: reference);
        using DataFrame rows = scan.Filter(Col(Day) == Lit(day)).Collect();
        return LakeMigration.Named(table, rows.Drop(Day));
    }

    /// <summary>A table's rows of the plan published for <paramref name="day"/>; null where that plan kept none.</summary>
    public DataFrame? Published(string table, DateOnly day) => SnapshotOf(table, Tag(day)) == null ? null : ReadDay(table, day, Tag(day));

    /// <summary>Every row of a table that is not kept by day (a log), as <paramref name="reference"/> has it.</summary>
    public DataFrame ReadAll(string table, string reference) =>
        SnapshotOf(table, reference) == null ? Shape(table) : DataFrame.ReadIceberg(Location(table), reference: reference);

    /// <summary>A table's columns and their types: no rows, without <see cref="Day"/>.</summary>
    public DataFrame Shape(string table)
    {
        using LazyFrame scan = LazyFrame.ScanIceberg(Location(table));
        using LazyFrame none = scan.Limit(0);
        using DataFrame empty = none.Collect();
        return empty.Columns.Contains(Day) ? empty.Drop(Day) : empty.Clone();
    }

    /// <summary>
    /// Puts <paramref name="rows"/> in place of <paramref name="asOf"/>'s rows of the table in the draft (or another
    /// <paramref name="branch"/>, made from what is published), cast to the table's columns (one the rows lack is null). A
    /// table not in the lake is made by <paramref name="shape"/>'s columns, partitioned by the day.
    /// </summary>
    /// <exception cref="InvalidOperationException">The lake has no such table and no shape is given: it is to be seeded.</exception>
    public void WriteDraft(string table, DataFrame rows, DateOnly asOf, DataFrame? shape = null, string branch = Draft)
    {
        string location = Location(table);
        if (!Has(table))
        {
            if (shape == null) throw new InvalidOperationException($"{table} is not in the lake: import the warehouse into the lake first (qms lake import).");
            using DataFrame dated = shape.Slice(0, 0).WithColumns(Lit(asOf).Alias(Day));
            dated.WriteIceberg(location, partitionBy: [IcebergPartitionField.Identity(Day)]);
        }
        Branch(table, branch);
        using DataFrame columns = Shape(table);
        using DataFrame typed = Conform(rows, columns, table);
        using DataFrame day = typed.WithColumns(Lit(asOf).Alias(Day));
        day.WriteIceberg(location, IcebergSaveMode.Overwrite, overwriteWhere: Col(Day) == Lit(asOf), branch: branch);
    }

    /// <summary>Makes a table not kept by day (a log), by the columns of <paramref name="shape"/>, without rows.</summary>
    internal void Make(string table, DataFrame shape)
    {
        using DataFrame none = shape.Slice(0, 0);
        none.WriteIceberg(Location(table));
    }

    /// <summary>Appends <paramref name="rows"/> to a table not kept by day (a log), in the draft (or another <paramref name="branch"/>), cast to its columns.</summary>
    public void AppendDraft(string table, DataFrame rows, string branch = Draft)
    {
        string location = Location(table);
        if (!Has(table)) throw new InvalidOperationException($"{table} is not in the lake: import the warehouse into the lake first (qms lake import).");
        Branch(table, branch);
        using DataFrame columns = Shape(table);
        using DataFrame typed = Conform(rows, columns, table);
        typed.WriteIceberg(location, IcebergSaveMode.Append, branch: branch);
    }

    /// <summary>Makes the branch, where the table has none of that name, at what is published.</summary>
    private void Branch(string table, string branch)
    {
        if (SnapshotOf(table, branch) == null) Iceberg.CreateBranch(Location(table), branch, snapshotId: SnapshotOf(table, Main), ifNotExists: true);
    }

    /// <summary>
    /// Points <paramref name="branch"/> at what is published (<paramref name="main"/>, the snapshot main had), or drops it
    /// where main had none: a run on it starts again from there. False where the table is not in the lake.
    /// </summary>
    public bool Reset(string table, string branch, long? main)
    {
        if (branch == Main) throw new ArgumentException("main is what is published: it is not reset.", nameof(branch));
        if (!Has(table)) return false;
        if (main is long snapshot) Iceberg.ReplaceBranch(Location(table), branch, snapshot, orCreate: true);
        else Iceberg.DropBranch(Location(table), branch, ifExists: true);
        return true;
    }

    /// <summary>Drops <paramref name="branch"/> of the table, where it has one. False where it had none.</summary>
    public bool Drop(string table, string branch)
    {
        if (branch == Main) throw new ArgumentException("main is what is published: it is not dropped.", nameof(branch));
        if (SnapshotOf(table, branch) == null) return false;
        Iceberg.DropBranch(Location(table), branch);
        return true;
    }

    /// <summary>
    /// Puts a table as the warehouse holds it in the lake before any run, published and tagged <see cref="SeedTag"/>: by
    /// day (<see cref="SeedDay"/>) unless <paramref name="byDay"/> is false (a log).
    /// </summary>
    /// <exception cref="InvalidOperationException">The lake has the table already.</exception>
    public void Seed(string table, DataFrame rows, bool byDay = true)
    {
        if (Has(table)) throw new InvalidOperationException($"{table} is in the lake already: a lake is seeded once.");
        string location = Location(table);
        if (byDay)
        {
            using DataFrame dated = rows.WithColumns(Lit(SeedDay).Alias(Day));
            dated.WriteIceberg(location, partitionBy: [IcebergPartitionField.Identity(Day)]);
        }
        else rows.WriteIceberg(location);
        // A table of no rows has no snapshot to tag.
        if (SnapshotOf(table, Main) != null) Iceberg.ReplaceTag(location, SeedTag, orCreate: true);
    }

    /// <summary>
    /// <paramref name="rows"/> as the table's columns, in their order and of their types (cast strictly); a column the
    /// rows lack is null, one the table lacks is refused.
    /// </summary>
    public static DataFrame Conform(DataFrame rows, DataFrame columns, string table)
    {
        string[] extra = [.. rows.Columns.Except(columns.Columns)];
        if (extra.Length > 0)
            throw new ArgumentException($"{table} has no column {string.Join(", ", extra)}: the lake was written by an earlier QMS (qms lake migrate brings it up to date).", nameof(rows));
        using PolarsSchema schema = columns.Schema;
        return rows.Select([.. columns.Columns.Select(c => (IntoExprColumn)(rows.Columns.Contains(c) ? Col(c).Cast(schema[c]) : Lit((string?)null).Cast(schema[c]).Alias(c)))]);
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
