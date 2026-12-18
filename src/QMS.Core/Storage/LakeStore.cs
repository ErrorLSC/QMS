using Polars.CSharp;
using QMS.Core.Changes;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.Planning;
using static Polars.CSharp.Polars;

namespace QMS.Core.Storage;

/// <summary>
/// The chain's tables in the lake (<see cref="PlanLake"/>), the warehouse's raw tables read from <paramref name="warehouse"/>:
/// a run as of <paramref name="asOf"/> reads each table as it was on the newest day kept at or before it, and writes its
/// day, all to the draft. The draft is published as a whole at the end of the run (or reviewed first), so a run that
/// fails leaves what is published as it was.
/// </summary>
/// <remarks>
/// A table is read from the draft where there is one, else from what is published; a log (<see cref="PlanTables.Logs"/>)
/// whole, in no particular order (its rows are dated). A merge (<see cref="Update"/>) updates the rows of that day in place and puts the new ones after them, as a
/// database's UPDATE and INSERT leave them; a replacement and an overwrite put their rows in its place. The tables the
/// chain adds to the warehouse's are made by their rows' types the first time; the others must have been seeded
/// (<see cref="PlanLake.Seed"/>). Steps are not transactions here: the draft is.
/// </remarks>
public sealed class LakeStore(PlanLake lake, ITableStore warehouse, DateOnly asOf) : ITableStore
{
    /// <summary>The columns of the tables the chain adds, which the warehouse never had.</summary>
    private static readonly IReadOnlyDictionary<string, Func<DataFrame>> Added = new Dictionary<string, Func<DataFrame>>
    {
        [MrpTable.Name] = () => DataFrame.From<SmartOrder>([]),
        [Consolidation.Name] = () => DataFrame.From<ConsolidationLine>([]),
        [PlanCalendar.Name] = () => DataFrame.From<CalendarDay>([]),
        [InventoryPlan.Name] = () => DataFrame.From<InventoryMove>([]),
    };

    private readonly Dictionary<string, DateOnly?> _read = [];

    public PlanLake Lake { get; } = lake;

    public DateOnly AsOf { get; } = asOf;

    /// <summary>The day each table of the lake was read as of (null: it had none yet), in the order first read.</summary>
    public IReadOnlyDictionary<string, DateOnly?> DaysRead => _read;

    private static bool Kept(string table) => PlanTables.Of(table) != null || PlanTables.Logs.Contains(table);

    public DataFrame Read(string table, params string[] columns)
    {
        if (!Kept(table)) return warehouse.Read(table, columns);
        DataFrame rows = Current(table);
        if (columns.Length == 0) return rows;
        using (rows) return rows.Select(columns);
    }

    public void Step(Action work) => work();

    public TableReplacement Replace(string table, DataFrame rows, DeltaRules rules)
    {
        using DataFrame existing = Current(table);
        TableReplacement replaced;
        using (TableDelta delta = TableDelta.Between(existing, rows, rules, default, ""))
        {
            using DataFrame keys = rows.Select([.. rules.Key.Select(k => (IntoExprColumn)Col(k))]);
            using DataFrame kept = existing.Join(keys, rules.Key, JoinType.Semi);
            replaced = new(rows.Height, delta.New.Height, delta.Changed.Height, existing.Height - kept.Height);
        }
        Write(table, rows);
        return replaced;
    }

    public TableDelta Update(string table, DataFrame incoming, DeltaRules rules, DateTime changedAt, string changeReason, string? logTable = null)
    {
        using DataFrame existing = Current(table);
        TableDelta delta = TableDelta.Between(existing, incoming, rules, changedAt, changeReason);
        try
        {
            if (logTable is null && !delta.Log.IsEmpty)
                throw new ArgumentException($"{delta.Log.Height} changes of {table} are to be logged, but no table was named for them.", nameof(logTable));
            // The rows that changed take their new values where they are; the new ones come after, as UPDATE and INSERT leave them.
            using DataFrame changed = PlanLake.Conform(delta.Changed, existing, table);
            using DataFrame updated = existing.Update(changed, rules.Key, JoinType.Left, includeNulls: true);
            using DataFrame added = PlanLake.Conform(delta.New, existing, table);
            using DataFrame all = DataFrame.Concat([updated, added]);
            Write(table, all);
            if (logTable is not null && !delta.Log.IsEmpty) Lake.AppendDraft(logTable, delta.Log);
            return delta;
        }
        catch
        {
            delta.Dispose();
            throw;
        }
    }

    public void Overwrite(string table, DataFrame rows) => Write(table, rows);

    private void Write(string table, DataFrame rows)
    {
        using DataFrame? shape = Added.TryGetValue(table, out Func<DataFrame>? make) ? make() : null;
        Lake.WriteDraft(table, rows, AsOf, shape);
    }

    /// <summary>The table as the run reads it: a log whole, any other on the newest day at or before the as-of.</summary>
    private DataFrame Current(string table)
    {
        if (!Lake.Has(table))
        {
            if (Added.TryGetValue(table, out Func<DataFrame>? make)) return make();
            throw new InvalidOperationException($"{table} is not in the lake: import the warehouse into the lake first (qms lake import).");
        }
        string reference = Lake.Current(table);
        if (PlanTables.Logs.Contains(table)) return Lake.ReadAll(table, reference);
        DateOnly? day = Lake.LatestDay(table, AsOf, reference);
        _read.TryAdd(table, day);
        return day is DateOnly d ? Lake.ReadDay(table, d, reference) : Lake.Shape(table);
    }

    /// <summary>
    /// Publishes the run: each table and log that has a draft moves forward to it and is tagged with the as-of day.
    /// </summary>
    /// <returns>The tables published.</returns>
    public List<string> Publish()
    {
        List<string> published = [];
        foreach (string table in PlanTables.All.Select(t => t.Name).Concat(PlanTables.Logs).Where(Lake.Has))
            if (Lake.Publish(table, AsOf)) published.Add(table);
        return published;
    }
}
