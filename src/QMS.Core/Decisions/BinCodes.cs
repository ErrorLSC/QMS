using System.Globalization;
using Microsoft.Data.Sqlite;

namespace QMS.Core.Decisions;

/// <summary>A bin code of a warehouse that names no proper bin: <see cref="BinCodes.None"/> or <see cref="BinCodes.Floor"/>.</summary>
public sealed record BinCode(string Warehouse, string Code, string Meaning, string SetBy, DateTime SetAt);

/// <summary>
/// The bin codes of the ERP that are no bins, in the planners' file: a code that stands for no place at all, or for the
/// floor, where goods lie for want of one. Goods at home there are without a place. Any other code not on the map is taken
/// for a bin that is real but not drawn.
/// </summary>
/// <remarks>One taken back ends, and is never deleted.</remarks>
public sealed class BinCodes(string path)
{
    public const string None = "none", Floor = "floor";

    /// <summary>The sixteenth migration.</summary>
    public const string Schema = """
        CREATE TABLE bin_code (
            id INTEGER PRIMARY KEY,
            Warehouse TEXT NOT NULL CHECK (Warehouse <> ''),
            WLOC TEXT NOT NULL CHECK (trim(WLOC) <> ''),
            meaning TEXT NOT NULL CHECK (meaning IN ('none', 'floor')),
            set_by TEXT NOT NULL CHECK (set_by <> ''),
            set_at TEXT NOT NULL,
            ended_by TEXT,
            ended_at TEXT,
            CHECK ((ended_by IS NULL) = (ended_at IS NULL))
        ) STRICT;
        CREATE UNIQUE INDEX bin_code_now ON bin_code (Warehouse, WLOC) WHERE ended_at IS NULL;
        CREATE TRIGGER bin_code_no_delete BEFORE DELETE ON bin_code BEGIN SELECT RAISE(ABORT, 'a bin code is taken back, not deleted'); END;
        """;

    private const string TimeFormat = "yyyy-MM-dd HH:mm:ss.fff";

    private readonly OverridesFile _file = new(path);

    /// <summary>The codes that are no bins now.</summary>
    public List<BinCode> Now()
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = "SELECT Warehouse, WLOC, meaning, set_by, set_at FROM bin_code WHERE ended_at IS NULL ORDER BY Warehouse, WLOC";
        using SqliteDataReader r = command.ExecuteReader();
        List<BinCode> found = [];
        while (r.Read())
            found.Add(new(r.GetString(0), r.GetString(1), r.GetString(2), r.GetString(3),
                DateTime.SpecifyKind(DateTime.ParseExact(r.GetString(4), TimeFormat, CultureInfo.InvariantCulture), DateTimeKind.Utc)));
        return found;
    }

    /// <summary>Says what the codes stand for, all or none; null: they are bins after all. What was said of them before ends.</summary>
    public void Mark(string warehouse, IEnumerable<string> codes, string? meaning, string by)
    {
        if (meaning is not (null or None or Floor)) throw new ArgumentException($"A code stands for {None} or {Floor}, not {meaning}.", nameof(meaning));
        string at = DateTime.UtcNow.ToString(TimeFormat, CultureInfo.InvariantCulture);
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        foreach (string code in codes.Select(c => c.Trim()).Distinct())
            foreach (string sql in new[]
                {
                    "UPDATE bin_code SET ended_by = $by, ended_at = $at WHERE Warehouse = $warehouse AND WLOC = $code AND ended_at IS NULL",
                    "INSERT INTO bin_code (Warehouse, WLOC, meaning, set_by, set_at) SELECT $warehouse, $code, $meaning, $by, $at WHERE $meaning IS NOT NULL",
                })
            {
                using SqliteCommand command = connection.CreateCommand();
                command.Transaction = transaction;
                command.CommandText = sql;
                command.Parameters.AddWithValue("$warehouse", warehouse);
                command.Parameters.AddWithValue("$code", code);
                command.Parameters.AddWithValue("$by", by);
                command.Parameters.AddWithValue("$at", at);
                if (sql.Contains("$meaning")) command.Parameters.AddWithValue("$meaning", (object?)meaning ?? DBNull.Value);
                command.ExecuteNonQuery();
            }
        transaction.Commit();
    }
}
