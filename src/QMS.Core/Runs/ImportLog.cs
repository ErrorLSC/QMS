using Microsoft.Data.Sqlite;
using QMS.Core.Decisions;
using QMS.Core.Storage;

namespace QMS.Core.Runs;

/// <summary>An import that was completed: from which file, last written when, by whom.</summary>
public sealed record ImportRun(long Id, string Source, DateTime SourceWritten, string By, DateTime At);

/// <summary>A table as an import left it: the rows the source counted, and those read back from the lake.</summary>
public sealed record ImportedTable(string Table, long SourceRows, long Rows);

/// <summary>The imports, in the planners' file: how many rows each table had, so that the next can be held against it.</summary>
public sealed class ImportLog(string overrides)
{
    /// <summary>The imports and their tables (migration 35).</summary>
    public const string Schema = """
        CREATE TABLE import_run (
            id INTEGER PRIMARY KEY,
            source TEXT NOT NULL,
            source_written TEXT NOT NULL,
            imported_by TEXT NOT NULL CHECK (imported_by <> ''),
            imported_at TEXT NOT NULL
        ) STRICT;
        CREATE TABLE import_table (
            import_id INTEGER NOT NULL REFERENCES import_run (id),
            name TEXT NOT NULL,
            source_rows INTEGER NOT NULL,
            lake_rows INTEGER NOT NULL,
            PRIMARY KEY (import_id, name)
        ) STRICT;
        """;

    private readonly Lazy<OverridesFile> _file = new(() => new(overrides));

    /// <summary>Keeps an import: the tables it wrote, not those it left alone.</summary>
    public void Add(string source, DateTime written, string by, IEnumerable<LakeImported> tables)
    {
        using SqliteConnection connection = _file.Value.Open();
        using SqliteTransaction transaction = connection.BeginTransaction();
        using SqliteCommand insert = connection.Command(
            "INSERT INTO import_run (source, source_written, imported_by, imported_at) VALUES ($source, $written, $by, $at) RETURNING id",
            ("$source", source), ("$written", PlannersSql.Text(written)), ("$by", by), ("$at", PlannersSql.Now()));
        insert.Transaction = transaction;
        long id = (long)insert.ExecuteScalar()!;
        foreach (LakeImported t in tables)
            if (t.SourceRows is long counted)
            {
                using SqliteCommand row = connection.Command(
                    "INSERT INTO import_table (import_id, name, source_rows, lake_rows) VALUES ($id, $name, $source, $lake)", ("$id", id), ("$name", t.Name), ("$source", counted), ("$lake", t.Rows));
                row.Transaction = transaction;
                row.ExecuteNonQuery();
            }
        transaction.Commit();
    }

    /// <summary>The imports, the newest first.</summary>
    public List<ImportRun> Runs(int most = 2)
    {
        using SqliteConnection connection = _file.Value.Open();
        using SqliteCommand command = connection.Command($"SELECT id, source, source_written, imported_by, imported_at FROM import_run ORDER BY id DESC LIMIT {most}");
        return command.Rows(r => new ImportRun(r.GetInt64(0), r.GetString(1), PlannersSql.Time(r.GetString(2)), r.GetString(3), PlannersSql.Time(r.GetString(4))));
    }

    public List<ImportedTable> Tables(long run)
    {
        using SqliteConnection connection = _file.Value.Open();
        using SqliteCommand command = connection.Command("SELECT name, source_rows, lake_rows FROM import_table WHERE import_id = $id ORDER BY name", ("$id", run));
        return command.Rows(r => new ImportedTable(r.GetString(0), r.GetInt64(1), r.GetInt64(2)));
    }
}
