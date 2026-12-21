using Microsoft.Data.Sqlite;
using QMS.Core.Decisions;
using QMS.Core.Demand;

namespace QMS.Core.Runs;

/// <summary>
/// A set of calibration factors adopted from a backtest (<see cref="SafetyCalibration"/>), by whom and when. A set without
/// a backtest ends the calibration: every group is 1 again.
/// </summary>
public sealed record CalibrationSet(long Id, long? Backtest, string By, DateTime At, IReadOnlyList<GroupFactor> Factors);

/// <summary>
/// The safety stock's calibration factors in force, in the planners' file: each adoption replaces the whole set before it,
/// as all of a backtest's groups were fitted together; nothing is changed or deleted, so the file says what held when.
/// </summary>
public sealed class SafetyCalibrations(string overrides)
{
    /// <summary>The sets and their factors (migration 41).</summary>
    public const string Schema = """
        CREATE TABLE safety_calibration (
            id INTEGER PRIMARY KEY,
            backtest_id INTEGER REFERENCES backtest_run (id),
            set_by TEXT NOT NULL CHECK (set_by <> ''),
            set_at TEXT NOT NULL
        ) STRICT;
        CREATE TABLE safety_calibration_factor (
            calibration_id INTEGER NOT NULL REFERENCES safety_calibration (id),
            demand_type TEXT NOT NULL CHECK (demand_type <> ''),
            lead_band TEXT NOT NULL CHECK (lead_band IN ('1-4', '5-8', '9+')),
            factor REAL NOT NULL CHECK (factor > 0),
            PRIMARY KEY (calibration_id, demand_type, lead_band)
        ) STRICT;
        CREATE TRIGGER safety_calibration_no_update BEFORE UPDATE ON safety_calibration BEGIN SELECT RAISE(ABORT, 'safety_calibration is append-only'); END;
        CREATE TRIGGER safety_calibration_no_delete BEFORE DELETE ON safety_calibration BEGIN SELECT RAISE(ABORT, 'safety_calibration is append-only'); END;
        CREATE TRIGGER safety_calibration_factor_no_update BEFORE UPDATE ON safety_calibration_factor BEGIN SELECT RAISE(ABORT, 'safety_calibration_factor is append-only'); END;
        CREATE TRIGGER safety_calibration_factor_no_delete BEFORE DELETE ON safety_calibration_factor BEGIN SELECT RAISE(ABORT, 'safety_calibration_factor is append-only'); END;
        """;

    private readonly Lazy<OverridesFile> _file = new(() => new(overrides));

    /// <summary>The set in force; null where none was ever adopted.</summary>
    public CalibrationSet? Now()
    {
        using SqliteConnection connection = _file.Value.Open();
        using SqliteCommand last = connection.Command("SELECT id, backtest_id, set_by, set_at FROM safety_calibration ORDER BY id DESC LIMIT 1");
        var found = last.Rows(r => (Id: r.GetInt64(0), Backtest: r.IsDBNull(1) ? (long?)null : r.GetInt64(1), By: r.GetString(2), At: PlannersSql.Time(r.GetString(3)))).FirstOrDefault();
        if (found.By == null) return null;
        using SqliteCommand factors = connection.Command(
            "SELECT demand_type, lead_band, factor FROM safety_calibration_factor WHERE calibration_id = $id ORDER BY demand_type, lead_band", ("$id", found.Id));
        return new(found.Id, found.Backtest, found.By, found.At, factors.Rows(r => new GroupFactor(r.GetString(0), r.GetString(1), r.GetDouble(2))));
    }

    /// <summary>The factors in force: none where no set is, or the last ended the calibration.</summary>
    public IReadOnlyList<GroupFactor> Factors() => Now()?.Factors ?? [];

    /// <summary>Puts <paramref name="factors"/> in force in place of the set before, as of backtest <paramref name="backtest"/>; null and none to end the calibration.</summary>
    public long Set(long? backtest, IReadOnlyList<GroupFactor> factors, string by)
    {
        using SqliteConnection connection = _file.Value.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        using SqliteCommand insert = connection.Command(
            "INSERT INTO safety_calibration (backtest_id, set_by, set_at) VALUES ($backtest, $by, $at) RETURNING id",
            ("$backtest", backtest), ("$by", by), ("$at", PlannersSql.Now()));
        long id = (long)insert.ExecuteScalar()!;
        foreach (GroupFactor f in factors)
        {
            using SqliteCommand add = connection.Command(
                "INSERT INTO safety_calibration_factor (calibration_id, demand_type, lead_band, factor) VALUES ($id, $type, $band, $factor)",
                ("$id", id), ("$type", f.DemandType), ("$band", f.LeadBand), ("$factor", f.Factor));
            add.ExecuteNonQuery();
        }
        transaction.Commit();
        return id;
    }
}
