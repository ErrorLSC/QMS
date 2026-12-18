using System.Runtime.CompilerServices;
using Polars.CSharp;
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

    /// <summary>
    /// A DuckDB copy of the warehouse at <paramref name="path"/>, for the tests of what still runs on DuckDB; they go with
    /// it (step 5 of its retirement).
    /// </summary>
    public static DuckDbAdbc InDuckDb(string path)
    {
        using (var source = WarehouseSource.Open(WarehouseFactAttribute.Database))
        using (DuckDbAdbc target = new(path))
            foreach (SourceTable table in SourceTable.ReadAll(source))
            {
                IEnumerable<string> parts = table.Columns.Select(c =>
                    $"\"{c.Name}\" {c.Kind.ToString().ToUpperInvariant()}{(c.NotNull ? " NOT NULL" : "")}{(c.Default is { } value ? $" DEFAULT {value}" : "")}");
                if (table.PrimaryKey.Count > 0) parts = parts.Append($"PRIMARY KEY ({string.Join(", ", table.PrimaryKey.Select(k => $"\"{k}\""))})");
                target.Execute($"CREATE TABLE \"{table.Name}\" ({string.Join(", ", parts)})");
                using DataFrame rows = WarehouseSource.Typed(source, table);
                if (!rows.IsEmpty) target.Append(table.Name, rows);
            }
        // Closed first, so that the file holds everything (a copy of it too).
        return new DuckDbAdbc(path);
    }
}
