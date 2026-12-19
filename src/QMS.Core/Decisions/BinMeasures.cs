using System.Globalization;
using Microsoft.Data.Sqlite;

namespace QMS.Core.Decisions;

/// <summary>What somebody says of a bin: its kind (null: as guessed) and its inside, in metres (all null: as guessed).</summary>
public sealed record BinMeasure(string Warehouse, string Code, string? Kind, double? Width, double? Depth, double? Height, string SetBy, DateTime SetAt);

/// <summary>
/// The bins' kinds and sizes where they were looked at, in the planners' file: they come before what the places say
/// (<see cref="Bins.BinSizes"/>). The ERP's bin master has no column for them, and an import replaces the lake's copy.
/// </summary>
/// <remarks>One said anew or taken back ends, and is never deleted.</remarks>
public sealed class BinMeasures(string path)
{
    /// <summary>The kinds to choose from; whether a rack's bin takes a forklift is its height's to say.</summary>
    public static readonly IReadOnlyList<string> Kinds = [Bins.Slotting.Rack, Bins.Slotting.Shelf, Bins.Slotting.Box, Bins.Slotting.Drawer];

    /// <summary>The seventeenth migration.</summary>
    public const string Schema = """
        CREATE TABLE bin_measure (
            id INTEGER PRIMARY KEY,
            Warehouse TEXT NOT NULL CHECK (Warehouse <> ''),
            WLOC TEXT NOT NULL CHECK (trim(WLOC) <> ''),
            kind TEXT CHECK (kind IN ('rack', 'shelf', 'box', 'drawer')),
            width_m REAL CHECK (width_m > 0), depth_m REAL CHECK (depth_m > 0), height_m REAL CHECK (height_m > 0),
            set_by TEXT NOT NULL CHECK (set_by <> ''),
            set_at TEXT NOT NULL,
            ended_by TEXT,
            ended_at TEXT,
            CHECK ((width_m IS NULL) = (depth_m IS NULL) AND (width_m IS NULL) = (height_m IS NULL)),
            CHECK (kind IS NOT NULL OR width_m IS NOT NULL),
            CHECK ((ended_by IS NULL) = (ended_at IS NULL))
        ) STRICT;
        CREATE UNIQUE INDEX bin_measure_now ON bin_measure (Warehouse, WLOC) WHERE ended_at IS NULL;
        CREATE TRIGGER bin_measure_no_delete BEFORE DELETE ON bin_measure BEGIN SELECT RAISE(ABORT, 'a bin measure is taken back, not deleted'); END;
        """;

    private const string TimeFormat = "yyyy-MM-dd HH:mm:ss.fff";

    private readonly OverridesFile _file = new(path);

    /// <summary>What holds now.</summary>
    public List<BinMeasure> Now()
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = "SELECT Warehouse, WLOC, kind, width_m, depth_m, height_m, set_by, set_at FROM bin_measure WHERE ended_at IS NULL ORDER BY Warehouse, WLOC";
        using SqliteDataReader r = command.ExecuteReader();
        List<BinMeasure> found = [];
        double? Metres(int column) => r.IsDBNull(column) ? null : r.GetDouble(column);
        while (r.Read())
            found.Add(new(r.GetString(0), r.GetString(1), r.IsDBNull(2) ? null : r.GetString(2), Metres(3), Metres(4), Metres(5), r.GetString(6),
                DateTime.SpecifyKind(DateTime.ParseExact(r.GetString(7), TimeFormat, CultureInfo.InvariantCulture), DateTimeKind.Utc)));
        return found;
    }

    /// <summary>Says the kind and the size of the bins, all or none, in place of what was said before; with neither, they are as guessed again.</summary>
    /// <param name="size">Width, depth and height of each, in metres.</param>
    public void Set(string warehouse, IEnumerable<string> codes, string? kind, (double Width, double Depth, double Height)? size, string by)
    {
        if (kind != null && !Kinds.Contains(kind)) throw new ArgumentException($"A bin is a {string.Join(", ", Kinds)}, not a {kind}.", nameof(kind));
        if (size is { } s && !(s.Width > 0 && s.Depth > 0 && s.Height > 0)) throw new ArgumentException("A bin measures more than 0 each way.", nameof(size));
        string at = DateTime.UtcNow.ToString(TimeFormat, CultureInfo.InvariantCulture);
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        foreach (string code in codes.Distinct())
        {
            Run("UPDATE bin_measure SET ended_by = $by, ended_at = $at WHERE Warehouse = $warehouse AND WLOC = $code AND ended_at IS NULL", code);
            if (kind != null || size != null)
                Run("INSERT INTO bin_measure (Warehouse, WLOC, kind, width_m, depth_m, height_m, set_by, set_at) VALUES ($warehouse, $code, $kind, $width, $depth, $height, $by, $at)", code,
                    ("$kind", kind), ("$width", size?.Width), ("$depth", size?.Depth), ("$height", size?.Height));
        }
        transaction.Commit();

        void Run(string sql, string code, params (string Name, object? Value)[] more)
        {
            using SqliteCommand command = connection.CreateCommand();
            command.Transaction = transaction;
            command.CommandText = sql;
            foreach (var (name, value) in more.Concat([("$warehouse", warehouse), ("$code", code), ("$by", by), ("$at", at)])) command.Parameters.AddWithValue(name, value ?? DBNull.Value);
            command.ExecuteNonQuery();
        }
    }
}
