using Microsoft.Data.Sqlite;
using Polars.CSharp;

namespace QMS.Core.Storage;

/// <summary>What an import did with a table: its rows and columns, and whether it was <see cref="LakeImport.Imported"/>, <see cref="LakeImport.Seeded"/> or <see cref="LakeImport.Kept"/>.</summary>
/// <param name="Rows">The rows read back from the lake.</param>
/// <param name="SourceRows">The rows the source says it has, counted by itself; null where the table was not read.</param>
public sealed record LakeImported(string Name, long Rows, int Columns, string Done, long? SourceRows = null);

/// <summary>
/// Imports the warehouse's SQLite database, which is only read, into the lake: each raw table as an Iceberg table of the
/// lake, in place of what it held (a snapshot of its own); the chain's tables and logs only where the lake has none yet
/// (<see cref="PlanLake.Seed"/>), as they belong to the chain once there. Types as <see cref="WarehouseSource"/> has them;
/// every cell is read back from the lake and compared with the source. Tables the lake had are written to the
/// <see cref="Branch"/> first and published together once every cell was compared: an import that fails leaves them as
/// they were.
/// </summary>
public static class LakeImport
{
    /// <summary>The branch an import is written to before it is published.</summary>
    public const string Branch = "import";

    public const string Imported = "imported", Seeded = "seeded", Kept = "kept", Retired = "retired";

    /// <summary>
    /// The warehouse's tables the chain has replaced (Python's, kept in the SQLite file), left out; and the columns of the
    /// chain's own left out when seeded (see <see cref="LakeMigration"/>).
    /// </summary>
    private static readonly HashSet<string> RetiredTables = [LakeMigration.VirtualStock];

    private static readonly Dictionary<string, string[]> RetiredColumns = new() { [Eta.EtaTable.Name] = [LakeMigration.EtaWeek] };

    /// <param name="told">Told each table as it is begun: its number, of how many, and what is done with it.</param>
    public static IReadOnlyList<LakeImported> Run(string sourcePath, PlanLake lake, Action<int, int, string>? told = null)
    {
        using SqliteConnection source = WarehouseSource.Open(sourcePath);
        IReadOnlyList<SourceTable> tables = SourceTable.ReadAll(source);
        List<(SourceTable Table, string Reference, string Done)> written = [];
        List<LakeImported> done = [];
        try
        {
            foreach (var (found, number) in tables.Select((t, i) => (t, i + 1)))
            {
                told?.Invoke(number, 2 * tables.Count, $"import {found.Name}");
                if (RetiredTables.Contains(found.Name))
                {
                    done.Add(new(found.Name, 0, found.Columns.Count, Retired));
                    continue;
                }
                SourceTable table = RetiredColumns.TryGetValue(found.Name, out string[]? gone)
                    ? found with { Columns = [.. found.Columns.Where(c => !gone.Contains(c.Name))] }
                    : found;
                bool chain = PlanTables.Of(table.Name) != null || PlanTables.Logs.Contains(table.Name);
                if (chain && lake.Has(table.Name))
                {
                    done.Add(new(table.Name, 0, table.Columns.Count, Kept));
                    continue;
                }
                using DataFrame typed = WarehouseSource.Typed(source, table);
                string location = lake.Location(table.Name);
                if (chain)
                {
                    lake.Seed(table.Name, typed, byDay: !PlanTables.Logs.Contains(table.Name));
                    written.Add((table, PlanLake.Main, Seeded));
                }
                else if (!lake.Has(table.Name))
                {
                    typed.WriteIceberg(location);
                    written.Add((table, PlanLake.Main, Imported));
                }
                else if (lake.SnapshotOf(table.Name, PlanLake.Main) == null)
                {
                    // Imported empty before: no snapshot, nothing to keep; written as it is.
                    typed.WriteIceberg(location, IcebergSaveMode.Overwrite);
                    written.Add((table, PlanLake.Main, Imported));
                }
                else
                {
                    Iceberg.ReplaceBranch(location, Branch, lake.SnapshotOf(table.Name, PlanLake.Main), orCreate: true);
                    typed.WriteIceberg(location, IcebergSaveMode.Overwrite, branch: Branch);
                    written.Add((table, Branch, Imported));
                }
            }

            foreach (var ((table, reference, how), number) in written.Select((w, i) => (w, i + 1)))
            {
                told?.Invoke(tables.Count + number, 2 * tables.Count, $"verify {table.Name}");
                // A table made of no rows has no snapshot, so no main: it is read as it is.
                using DataFrame stored = DataFrame.ReadIceberg(lake.Location(table.Name), reference: reference == PlanLake.Main ? null : reference);
                using DataFrame columns = stored.Select([.. table.Columns.Select(c => c.Name)]);
                using var reader = columns.AsDataReader();
                done.Add(new(table.Name, WarehouseSource.Compare(source, table, reader), table.Columns.Count, how, Count(source, table.Name)));
            }
            foreach (var (table, _, _) in written.Where(w => w.Reference == Branch))
                Iceberg.FastForward(lake.Location(table.Name), PlanLake.Main, Branch);
        }
        finally
        {
            foreach (var (table, _, _) in written.Where(w => w.Reference == Branch))
                Iceberg.DropBranch(lake.Location(table.Name), Branch, ifExists: true);
        }
        // The chain's tables seeded as the warehouse held them, in this QMS's shape (its columns added since).
        if (written.Any(w => w.Done == Seeded)) LakeMigration.Run(lake);
        return [.. done.OrderBy(d => d.Name, StringComparer.Ordinal)];
    }

    private static long Count(SqliteConnection source, string table)
    {
        using SqliteCommand count = source.CreateCommand();
        count.CommandText = $"SELECT COUNT(*) FROM {Sql.Name(table)}";
        return (long)count.ExecuteScalar()!;
    }
}
