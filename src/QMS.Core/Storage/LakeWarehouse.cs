using Polars.CSharp;
using QMS.Core.Changes;

namespace QMS.Core.Storage;

/// <summary>The warehouse's raw tables as the lake holds them since the last import (<see cref="LakeImport"/>): read only.</summary>
public sealed class LakeWarehouse(PlanLake lake) : ITableStore
{
    public DataFrame Read(string table, params string[] columns)
    {
        if (!lake.Has(table)) throw new InvalidOperationException($"The lake has no table {table}: import the warehouse into it (qms lake import).");
        using LazyFrame scan = LazyFrame.ScanIceberg(lake.Location(table));
        if (columns.Length == 0) return scan.Collect();
        using LazyFrame some = scan.Select([.. columns.Select(c => (IntoExprColumn)Polars.CSharp.Polars.Col(c))]);
        return some.Collect();
    }

    public IReadOnlyList<string> ColumnsOf(string table)
    {
        if (!lake.Has(table)) throw new InvalidOperationException($"The lake has no table {table}: import the warehouse into it (qms lake import).");
        using DataFrame shape = lake.Shape(table);
        return [.. shape.Columns];
    }

    public void Step(Action work) => work();

    public TableReplacement Replace(string table, DataFrame rows, DeltaRules rules) => throw ReadOnly(table);

    public TableDelta Update(string table, DataFrame incoming, DeltaRules rules, DateTime changedAt, string changeReason, string? logTable = null) => throw ReadOnly(table);

    public void Overwrite(string table, DataFrame rows) => throw ReadOnly(table);

    private static InvalidOperationException ReadOnly(string table) =>
        new($"{table} is the warehouse's: the lake's copy changes only by an import.");
}
