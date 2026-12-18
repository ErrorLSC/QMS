using Polars.CSharp;
using QMS.Core.Changes;
using QMS.Core.Demand;
using QMS.Core.Fcl;

namespace QMS.Core.Storage;

/// <summary>
/// The tables in a DuckDB file (<see cref="DuckDbAdbc"/>): a step is a transaction, a write goes through
/// <see cref="TableWriter"/>. The tables the warehouse did not have are made by their DDL the first time they are written.
/// </summary>
public sealed class DuckDbStore : ITableStore, IDisposable
{
    private readonly bool _owned;

    /// <summary>The DuckDB file at <paramref name="path"/>, opened until disposed.</summary>
    public DuckDbStore(string path) : this(new DuckDbAdbc(path), owned: true) { }

    /// <summary>A database opened already, left open when this is disposed.</summary>
    public DuckDbStore(DuckDbAdbc database) : this(database, owned: false) { }

    private DuckDbStore(DuckDbAdbc database, bool owned)
    {
        Database = database;
        _owned = owned;
    }

    public DuckDbAdbc Database { get; }

    /// <summary>The DDL of the tables the chain adds to the warehouse's: they are made when first written.</summary>
    private static readonly IReadOnlyDictionary<string, string> Created = new Dictionary<string, string>
    {
        [MrpTable.Name] = MrpTable.Create,
        [Consolidation.Name] = ConsolidationTable.Create,
    };

    public DataFrame Read(string table, params string[] columns) =>
        Database.Query($"SELECT {(columns.Length == 0 ? "*" : string.Join(", ", columns.Select(Sql.Name)))} FROM {Sql.Name(table)}");

    public void Step(Action work)
    {
        if (Database.IsInTransaction) work();
        else Database.InTransaction(work);
    }

    public TableReplacement Replace(string table, DataFrame rows, DeltaRules rules)
    {
        TableReplacement? replaced = null;
        Step(() =>
        {
            Make(table);
            replaced = new TableWriter(Database).Replace(table, rows, rules);
        });
        return replaced!;
    }

    public TableDelta Update(string table, DataFrame incoming, DeltaRules rules, DateTime changedAt, string changeReason, string? logTable = null)
    {
        Make(table);
        return new TableWriter(Database).Update(table, incoming, rules, changedAt, changeReason, logTable);
    }

    public void Overwrite(string table, DataFrame rows) => Step(() =>
    {
        Make(table);
        Database.Execute($"DELETE FROM {Sql.Name(table)}");
        if (!rows.IsEmpty) Database.Append(table, rows);
    });

    private void Make(string table)
    {
        if (Created.TryGetValue(table, out string? ddl)) Database.Execute(ddl);
    }

    public void Dispose()
    {
        if (_owned) Database.Dispose();
    }
}
