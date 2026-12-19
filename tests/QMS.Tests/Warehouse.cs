using System.Runtime.CompilerServices;
using Polars.CSharp;
using QMS.Core.Changes;
using QMS.Core.Storage;

namespace QMS.Tests;

/// <summary>Facts about the real warehouse database, which is not in the repository.</summary>
public sealed class WarehouseFactAttribute : FactAttribute
{
    public WarehouseFactAttribute()
    {
        if (!File.Exists(Database)) Skip = $"{Database} is not on this machine.";
    }

    public static string Database { get; } = Path.GetFullPath(Path.Combine(Here(), "../../data/WHMaster.db"));

    private static string Here([CallerFilePath] string file = "") => Path.GetDirectoryName(file)!;
}

/// <summary>The real warehouse's tables, read as the lake import reads them (<see cref="WarehouseSource"/>).</summary>
internal static class Warehouse
{
    public static IReadOnlyList<SourceTable> Tables()
    {
        using var source = WarehouseSource.Open(WarehouseFactAttribute.Database);
        return SourceTable.ReadAll(source);
    }

    public static DataFrame Table(string name)
    {
        using var source = WarehouseSource.Open(WarehouseFactAttribute.Database);
        SourceTable table = SourceTable.ReadAll(source).Single(t => t.Name == name);
        return WarehouseSource.Typed(source, table);
    }

    /// <summary>The warehouse imported into a new lake at <paramref name="root"/>, as `qms lake import` does.</summary>
    public static PlanLake InLake(string root)
    {
        PlanLake lake = new(root);
        LakeImport.Run(WarehouseFactAttribute.Database, lake);
        return lake;
    }

    /// <summary>The store a run as of <paramref name="asOf"/> reads and writes on <paramref name="lake"/>, as the CLI opens it.</summary>
    public static LakeStore Store(PlanLake lake, DateOnly asOf) => new(lake, new LakeWarehouse(lake), asOf);
}

/// <summary>
/// Raw tables a test gives, read only, as a lake store's warehouse: the frames by name (each read a copy), or the real
/// warehouse's tables read from its SQLite file where none is given.
/// </summary>
internal sealed class RawTables(params (string Name, DataFrame Rows)[] tables) : ITableStore, IDisposable
{
    private readonly Dictionary<string, DataFrame> _tables = tables.ToDictionary(t => t.Name, t => t.Rows);

    public DataFrame Read(string table, params string[] columns)
    {
        DataFrame rows = _tables.TryGetValue(table, out DataFrame? given) ? given.Clone() : Warehouse.Table(table);
        if (columns.Length == 0) return rows;
        using (rows) return rows.Select(columns);
    }

    public void Step(Action work) => work();

    public TableReplacement Replace(string table, DataFrame rows, DeltaRules rules) => throw ReadOnly(table);

    public TableDelta Update(string table, DataFrame incoming, DeltaRules rules, DateTime changedAt, string changeReason, string? logTable = null) =>
        throw ReadOnly(table);

    public void Overwrite(string table, DataFrame rows) => throw ReadOnly(table);

    private static InvalidOperationException ReadOnly(string table) => new($"{table}: the warehouse is only read.");

    public void Dispose()
    {
        foreach (DataFrame rows in _tables.Values) rows.Dispose();
    }
}

/// <summary>A row of DEMANDHISTORY_RAW, for tests that make their own: an order line, changed in the ERP or not.</summary>
internal sealed record HistoryRow(
    string ITEMNUM, string Warehouse, DateOnly LODTE, double LQORD, string? SBSWKT = null, string LORD = "", string LLINE = "", long IS_CHANGED = 0,
    DateOnly? CHANGE_DATE = null, DateOnly? LRDTE = null);

/// <summary>A row of a change log (CHANGELOG_...).</summary>
internal sealed record ChangeRow(string ITEMNUM, string Warehouse, string FIELD_NAME, string? OLD_VALUE, string? NEW_VALUE, DateTime CHANGE_DATE, string? CHANGE_REASON);

/// <summary>A lake of a test's own: chain tables seeded as the warehouse held them, raw tables read from frames.</summary>
internal sealed class TestLake(string root, RawTables raw) : IDisposable
{
    public PlanLake Lake { get; } = new(root);

    /// <summary>Puts a chain table as the warehouse held it before any run (a log: not by day).</summary>
    public TestLake Seed(string table, DataFrame rows)
    {
        using (rows) Lake.Seed(table, rows, byDay: !PlanTables.Logs.Contains(table));
        return this;
    }

    /// <summary>The store of a run as of <paramref name="asOf"/>.</summary>
    public LakeStore Store(DateOnly asOf) => new(Lake, raw, asOf);

    /// <summary>A table as a run as of <paramref name="asOf"/> reads it, a row a line: its columns by "|", nulls "null", days yyyy-MM-dd; sorted.</summary>
    public string[] Show(string table, DateOnly asOf, params string[] columns)
    {
        using DataFrame rows = Store(asOf).Read(table, columns);
        return [.. Enumerable.Range(0, (int)rows.Height)
            .Select(r => string.Join("|", rows.Columns.Select(c => rows[c][r] switch
            {
                null => "null",
                DateOnly d => d.ToString("yyyy-MM-dd"),
                DateTime t => t.ToString("yyyy-MM-dd HH:mm:ss"),
                IFormattable f => f.ToString(null, System.Globalization.CultureInfo.InvariantCulture),
                object o => o.ToString(),
            })))
            .Order(StringComparer.Ordinal)];
    }

    public void Dispose()
    {
        raw.Dispose();
        if (Directory.Exists(root)) Directory.Delete(root, recursive: true);
    }
}
