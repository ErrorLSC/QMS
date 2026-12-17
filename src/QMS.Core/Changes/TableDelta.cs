using Polars.CSharp;
using Pl = Polars.CSharp.Polars;

namespace QMS.Core.Changes;

/// <summary>What makes a row of a table new or changed, and which of its changes are logged.</summary>
/// <param name="Key">The columns that identify a row.</param>
/// <param name="Monitored">The columns whose changes are logged; none by default.</param>
/// <param name="Excluded">Columns that do not make a row changed, such as the date of a calculation. They are still written with a row that is.</param>
public sealed record DeltaRules(IReadOnlyList<string> Key, IReadOnlyList<string>? Monitored = null, IReadOnlyList<string>? Excluded = null)
{
    public IReadOnlyList<string> Monitored { get; init; } = Monitored ?? [];
    public IReadOnlyList<string> Excluded { get; init; } = Excluded ?? [];
}

/// <summary>The difference between what a table holds and what it should hold. It touches no database.</summary>
/// <param name="Key">The columns that identify a row.</param>
/// <param name="New">The rows whose key the table does not have, with the columns and in the order of the incoming rows.</param>
/// <param name="Changed">Likewise, the rows the table has with other values.</param>
/// <param name="Log">
/// A row for each monitored value that changed: the key, FIELD_NAME, OLD_VALUE and NEW_VALUE as text, CHANGE_DATE, CHANGE_REASON.
/// Without any column when nothing is monitored.
/// </param>
public sealed record TableDelta(IReadOnlyList<string> Key, DataFrame New, DataFrame Changed, DataFrame Log) : IDisposable
{
    private const string Reserved = "__delta_", Row = Reserved + "row", Exists = Reserved + "exists", Field = Reserved + "field", Old = Reserved + "old_";

    /// <summary>
    /// Compares <paramref name="incoming"/> with <paramref name="existing"/>, the whole table. Null is a value like any
    /// other: a change to or from it counts. Floating values that agree to <see cref="Precision"/> are the same: their last
    /// digits depend on the order in which the engine happened to add them up. Columns that only the table has are not
    /// compared, and rows that only the table has are not reported.
    /// </summary>
    /// <remarks>
    /// The monitored values of a new row are logged as changes from null, as the warehouse's logs have always had them,
    /// except when the table was empty: a first load is not a change.
    /// </remarks>
    /// <param name="changedAt">
    /// CHANGE_DATE of the whole log, a timestamp as written, without a time zone. It is in the key of the log tables:
    /// take it once for a run, and a later run on the same day keeps its own rows.
    /// </param>
    /// <exception cref="ArgumentException">
    /// The rules name a column the table lacks, the columns or types of the frames do not match, or a key is null or not unique.
    /// </exception>
    public static TableDelta Between(DataFrame existing, DataFrame incoming, DeltaRules rules, DateTime changedAt, string changeReason)
    {
        string[] columns = CheckColumns(existing, incoming, rules);
        CheckKeys(existing, rules.Key, "existing");
        CheckKeys(incoming, rules.Key, "incoming");

        string[] compared = [.. columns.Except(rules.Key).Except(rules.Excluded)];
        HashSet<string> floating;
        using (PolarsSchema schema = incoming.Schema)
            floating = [.. compared.Where(c => schema[c].IsFloat)];
        string[] logged = existing.IsEmpty ? [] : [.. rules.Monitored.Where(compared.Contains)];

        using DataFrame known = existing.Select(
            [.. Columns(rules.Key), .. compared.Select(c => (IntoExprColumn)Pl.Col(c).Alias(Old + c)), Pl.Lit(true).Alias(Exists)]);
        using DataFrame numbered = incoming.WithRowIndex(Row);
        using DataFrame joined = numbered.Join(known, rules.Key, JoinType.Left, maintainOrder: JoinMaintainOrder.Left);

        // A constant of the table's side tells a new row: its other columns may be null in the table as well.
        DataFrame added = joined.Filter(Pl.Col(Exists).IsNull()).Select(Columns(columns));
        DataFrame changed = compared.Length == 0
            ? incoming.Slice(0, 0)
            : joined.Filter(Pl.Col(Exists).IsNotNull() & Pl.AnyHorizontal(compared.Select(c => (IntoExprColumn)Differs(c, floating.Contains(c))))).Select(Columns(columns));
        return new(rules.Key, added, changed, rules.Monitored.Count == 0 ? new DataFrame() : LogOf(joined, rules.Key, logged, floating, changedAt, changeReason));
    }

    public void Dispose()
    {
        New.Dispose();
        Changed.Dispose();
        Log.Dispose();
    }

    private static readonly string[] LogColumns = ["FIELD_NAME", "OLD_VALUE", "NEW_VALUE", "CHANGE_DATE", "CHANGE_REASON"];

    /// <summary>The relative difference below which two floating values are the same.</summary>
    public const double Precision = 1e-12;

    private static Expr Differs(string column, bool floating = false)
    {
        Expr now = Pl.Col(column), was = Pl.Col(Old + column), differs = now.NeqMissing(was);
        if (!floating) return differs;
        // An infinity is only the same as itself: the difference from the other is infinite then.
        Expr apart = (now - was).Abs();
        return differs & ~(apart.IsFinite() & (apart <= Pl.MaxHorizontal(now.Abs(), was.Abs()) * Precision)).FillNull(false);
    }

    private static IntoExprColumn[] Columns(IEnumerable<string> names) => [.. names.Select(n => (IntoExprColumn)Pl.Col(n))];

    /// <summary>By incoming row, then in the order the fields are monitored.</summary>
    private static DataFrame LogOf(DataFrame joined, IReadOnlyList<string> key, string[] fields, HashSet<string> floating, DateTime at, string reason)
    {
        if (fields.Length == 0)
        {
            using DataFrame none = joined.Slice(0, 0);
            return none.Select(Entry(Pl.Lit(""), Pl.Lit("")));
        }

        // Each field becomes text from its own type: stacked first, integers among reals would gain a fraction.
        DataFrame[] parts = [.. fields.Select((field, i) => joined.Filter(Differs(field, floating.Contains(field))).Select(
            [Pl.Col(Row), Pl.Lit(i).Alias(Field), .. Entry(Pl.Col(Old + field), Pl.Col(field), field)]))];
        try
        {
            using DataFrame all = DataFrame.Concat(parts);
            using DataFrame sorted = all.Sort([Row, Field]);
            return sorted.Drop(Row, Field);
        }
        finally
        {
            foreach (DataFrame part in parts) part.Dispose();
        }

        IntoExprColumn[] Entry(Expr was, Expr now, string field = "") =>
        [
            .. Columns(key),
            Pl.Lit(field).Alias("FIELD_NAME"),
            was.Cast(DataType.String).Alias("OLD_VALUE"),
            now.Cast(DataType.String).Alias("NEW_VALUE"),
            Pl.Lit(at).Alias("CHANGE_DATE"),
            Pl.Lit(reason).Alias("CHANGE_REASON"),
        ];
    }

    /// <returns>The incoming columns.</returns>
    private static string[] CheckColumns(DataFrame existing, DataFrame incoming, DeltaRules rules)
    {
        using PolarsSchema table = existing.Schema, rows = incoming.Schema;
        string[] known = [.. table.ColumnNames], columns = [.. rows.ColumnNames];

        if (rules.Key.Count == 0) throw new ArgumentException("A table without a key cannot be compared.");
        Refuse(columns.Concat(known).Where(c => c.StartsWith(Reserved, StringComparison.Ordinal)), $"Names starting with {Reserved} are reserved");
        // A misspelt name would otherwise go unnoticed, with every row changed on every run.
        Refuse(rules.Key.Concat(rules.Monitored).Concat(rules.Excluded).Except(known), "The table lacks columns that the rules name");
        foreach (IReadOnlyList<string> named in new[] { rules.Key, rules.Monitored, rules.Excluded })
            Refuse(named.GroupBy(c => c).Where(g => g.Count() > 1).Select(g => g.Key), "The rules name columns twice");
        Refuse(rules.Key.Except(columns), "The incoming rows lack key columns");
        Refuse(columns.Except(known), "The table lacks incoming columns");
        Refuse(rules.Monitored.Intersect(rules.Key.Concat(rules.Excluded)), "Key and excluded columns cannot be monitored");
        Refuse(rules.Excluded.Intersect(rules.Key), "Key columns cannot be excluded");
        if (rules.Monitored.Count > 0) Refuse(rules.Key.Intersect(LogColumns), "Key columns have the name of a column of the log");
        Refuse(columns.Where(c => !rows[c].Equals(table[c])).Select(c => $"{c} ({rows[c]}, in the table {table[c]})"), "Incoming columns have another type");
        return columns;

        static void Refuse(IEnumerable<string> columns, string problem)
        {
            string[] named = [.. columns];
            if (named.Length > 0) throw new ArgumentException($"{problem}: {string.Join(", ", named)}.");
        }
    }

    /// <summary>A null key matches nothing, so its row would be new every time; a repeated one would multiply rows.</summary>
    private static void CheckKeys(DataFrame frame, IReadOnlyList<string> key, string which)
    {
        using DataFrame keys = frame.Select(Columns(key));
        using DataFrame incomplete = keys.Filter(Pl.AnyHorizontal(key.Select(k => (IntoExprColumn)Pl.Col(k).IsNull())));
        if (!incomplete.IsEmpty) throw new ArgumentException($"{incomplete.Height} {which} rows have a null in their key ({string.Join(", ", key)}).");

        using Series repeated = keys.IsDuplicated();
        using DataFrame duplicates = keys.Filter(repeated);
        if (!duplicates.IsEmpty) throw new ArgumentException($"{duplicates.Height} {which} rows share their key ({string.Join(", ", key)}) with another.");
    }
}
