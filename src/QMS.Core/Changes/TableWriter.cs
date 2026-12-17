using Polars.CSharp;
using QMS.Core.Storage;
using Pl = Polars.CSharp.Polars;

namespace QMS.Core.Changes;

/// <summary>What <see cref="TableWriter.Replace"/> did: the rows written, and of them those new and changed; the rows gone.</summary>
public sealed record TableReplacement(long Rows, long New, long Changed, long Removed);

/// <summary>
/// Brings tables up to date. <see cref="Update"/> inserts and updates rows, never deletes them: columns the incoming rows
/// lack keep their values. <see cref="Replace"/> puts a snapshot in place of all rows. A table and its log are written
/// together or not at all; to write several tables so, call this within <see cref="DuckDbAdbc.InTransaction"/>.
/// </summary>
public sealed class TableWriter(DuckDbAdbc database)
{
    // An ordinary table: the driver does not find temporary ones to append to. It lives and dies in the transaction.
    private const string Stage = "__qms_stage";

    /// <summary>Compares <paramref name="incoming"/> with the table and writes the difference, in one transaction.</summary>
    /// <param name="changedAt">See <see cref="TableDelta.Between"/>.</param>
    /// <param name="logTable">Where the changes of monitored columns go; needed if there are any.</param>
    /// <returns>What was written.</returns>
    public TableDelta Update(string table, DataFrame incoming, DeltaRules rules, DateTime changedAt, string changeReason, string? logTable = null)
    {
        TableDelta? delta = null;
        try
        {
            Atomically(() =>
            {
                using DataFrame existing = database.Query($"SELECT * FROM {Sql.Name(table)}");
                delta = TableDelta.Between(existing, incoming, rules, changedAt, changeReason);
                Write(table, delta, logTable);
            });
            return delta!;
        }
        catch
        {
            delta?.Dispose();
            throw;
        }
    }

    /// <summary>
    /// Puts <paramref name="incoming"/> in place of all the table's rows, in one transaction: a snapshot, the same whatever
    /// the table held before. Columns the incoming rows lack take their default.
    /// </summary>
    /// <param name="rules">How the rows are compared with those they replace, for the count only.</param>
    /// <returns>How the new rows differ from the old.</returns>
    public TableReplacement Replace(string table, DataFrame incoming, DeltaRules rules)
    {
        TableReplacement? replaced = null;
        Atomically(() =>
        {
            using DataFrame existing = database.Query($"SELECT * FROM {Sql.Name(table)}");
            using (TableDelta delta = TableDelta.Between(existing, incoming, rules, default, ""))
            {
                using DataFrame kept = existing.Join(incoming.Select(Columns(rules.Key)), rules.Key, JoinType.Semi);
                replaced = new(incoming.Height, delta.New.Height, delta.Changed.Height, existing.Height - kept.Height);
            }
            database.Execute($"DELETE FROM {Sql.Name(table)}");
            Insert(table, incoming);
        });
        return replaced!;

        static IntoExprColumn[] Columns(IEnumerable<string> names) => [.. names.Select(n => (IntoExprColumn)Pl.Col(n))];
    }

    /// <summary>Writes a difference found earlier.</summary>
    /// <exception cref="ArgumentException">There are changes to log and no <paramref name="logTable"/>.</exception>
    /// <exception cref="InvalidOperationException">The table no longer has every row that is to change.</exception>
    public void Write(string table, TableDelta delta, string? logTable = null)
    {
        if (logTable is null && !delta.Log.IsEmpty)
            throw new ArgumentException($"{delta.Log.Height} changes of {table} are to be logged, but no table was named for them.", nameof(logTable));

        Atomically(() =>
        {
            Change(table, delta);
            Insert(table, delta.New);
            if (logTable is not null) Insert(logTable, delta.Log);
        });
    }

    private void Atomically(Action work)
    {
        if (database.IsInTransaction) work();
        else database.InTransaction(work);
    }

    private void Change(string table, TableDelta delta)
    {
        if (delta.Changed.IsEmpty) return;
        IEnumerable<string> values = delta.Changed.Columns.Except(delta.Key).Select(Sql.Name);
        IEnumerable<string> key = delta.Key.Select(Sql.Name);
        long touched = Staged(table, delta.Changed, $"""
            UPDATE {Sql.Name(table)} AS t SET {string.Join(", ", values.Select(c => $"{c} = s.{c}"))}
            FROM {Stage} AS s WHERE {string.Join(" AND ", key.Select(c => $"t.{c} = s.{c}"))}
            """);
        if (touched != delta.Changed.Height)
            throw new InvalidOperationException($"{delta.Changed.Height} rows of {table} were to change, but {touched} did: the table is not the one that was compared.");
    }

    private void Insert(string table, DataFrame rows)
    {
        if (rows.IsEmpty) return;
        string columns = string.Join(", ", rows.Columns.Select(Sql.Name));
        Staged(table, rows, $"INSERT INTO {Sql.Name(table)} ({columns}) SELECT {columns} FROM {Stage}");
    }

    /// <summary>Runs <paramref name="sql"/> with <paramref name="rows"/> in <see cref="Stage"/>, typed as in <paramref name="table"/>.</summary>
    private long Staged(string table, DataFrame rows, string sql)
    {
        database.Execute($"CREATE TABLE {Stage} AS SELECT {string.Join(", ", rows.Columns.Select(Sql.Name))} FROM {Sql.Name(table)} LIMIT 0");
        database.Append(Stage, rows);
        long touched = database.Modify(sql);
        database.Execute($"DROP TABLE {Stage}");
        return touched;
    }
}
