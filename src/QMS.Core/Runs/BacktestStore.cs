using System.Text.Json;
using Microsoft.Data.Sqlite;
using QMS.Core.Decisions;
using QMS.Core.Demand;

namespace QMS.Core.Runs;

/// <summary>The settings a backtest was made with, as far as they decide what it finds.</summary>
/// <param name="DemandDate">The day the history counts demand on, as the settings file says it: requested or ordered.</param>
/// <param name="Calibration">The calibration factors in force (<see cref="SafetyCalibrations"/>), which the plan's analyses measure with and the policies' do not; null for none.</param>
/// <param name="ServiceLevels">The target service levels by class (<see cref="PlanParameters.Matrix"/>); null where the minimum and maximum were taken, and for runs before them.</param>
public sealed record BacktestBasis(
    string DemandDate, double SafetyFactor, double MinServiceLevel, double MaxServiceLevel, Dictionary<string, string> ForecastMethods, Dictionary<string, string> SafetyFormulas,
    int ConsumeBackwardWeeks, int ConsumeForwardWeeks, string? ServiceLevels = null, List<GroupFactor>? Calibration = null)
{
    public static BacktestBasis Of(QmsConfig file)
    {
        ForecastParams forecast = file.ForecastParams;
        SafetyParams safety = file.SafetyParams;
        return new(file.DemandDate == Demand.DemandDate.Ordered ? "ordered" : "requested", safety.Scale, safety.MinServiceLevel, safety.MaxServiceLevel,
            new(forecast.MethodsByType), new(safety.MethodsByType), forecast.ConsumeBackwardWeeks, forecast.ConsumeForwardWeeks,
            safety.Matrix == null ? null : PlanParameters.Matrix(safety.Matrix), safety.Calibration.Count == 0 ? null : [.. safety.Calibration]);
    }
}

/// <summary>A backtest that was made: which analysis, of which cuts, on data up to which day, by whom.</summary>
/// <param name="Job">The job that made it (<see cref="LakeJob.Id"/>).</param>
public sealed record BacktestRun(long Id, long Job, string Analysis, DateOnly FirstCutoff, DateOnly LastCutoff, int Cutoffs, DateOnly DataDay, string By, DateTime At);

/// <summary>A backtest, the settings it was made with and what it found.</summary>
public sealed record BacktestResult(BacktestRun Run, BacktestBasis Basis, BacktestReport Report);

/// <summary>The backtests made, in the planners' file, each kept as it was found: the summaries, not the items.</summary>
public sealed class BacktestStore(string overrides)
{
    /// <summary>The backtests (migration 34).</summary>
    public const string Schema = """
        CREATE TABLE backtest_run (
            id INTEGER PRIMARY KEY,
            job_id INTEGER NOT NULL REFERENCES lake_job (id),
            analysis TEXT NOT NULL CHECK (analysis <> ''),
            first_cut TEXT NOT NULL,
            last_cut TEXT NOT NULL,
            cuts INTEGER NOT NULL CHECK (cuts > 0),
            data_day TEXT NOT NULL,
            run_by TEXT NOT NULL CHECK (run_by <> ''),
            run_at TEXT NOT NULL,
            basis TEXT NOT NULL,
            report TEXT NOT NULL
        ) STRICT;
        CREATE TRIGGER backtest_run_no_update BEFORE UPDATE ON backtest_run BEGIN SELECT RAISE(ABORT, 'backtest_run is append-only'); END;
        CREATE TRIGGER backtest_run_no_delete BEFORE DELETE ON backtest_run BEGIN SELECT RAISE(ABORT, 'backtest_run is append-only'); END;
        """;

    private const string Columns = "id, job_id, analysis, first_cut, last_cut, cuts, data_day, run_by, run_at";

    private readonly Lazy<OverridesFile> _file = new(() => new(overrides));

    /// <summary>Keeps what a job found.</summary>
    public long Add(LakeJob job, string analysis, IReadOnlyList<DateOnly> cuts, DateOnly dataDay, BacktestBasis basis, BacktestReport report)
    {
        using SqliteConnection connection = _file.Value.Open();
        using SqliteCommand insert = connection.Command(
            """
            INSERT INTO backtest_run (job_id, analysis, first_cut, last_cut, cuts, data_day, run_by, run_at, basis, report)
            VALUES ($job, $analysis, $first, $last, $cuts, $data, $by, $at, $basis, $report) RETURNING id
            """,
            ("$job", job.Id), ("$analysis", analysis), ("$first", PlannersSql.Text(cuts[0])), ("$last", PlannersSql.Text(cuts[^1])), ("$cuts", cuts.Count), ("$data", PlannersSql.Text(dataDay)),
            ("$by", job.By), ("$at", PlannersSql.Now()), ("$basis", JsonSerializer.Serialize(basis)), ("$report", JsonSerializer.Serialize(report)));
        return (long)insert.ExecuteScalar()!;
    }

    /// <summary>The backtests, the newest first.</summary>
    public List<BacktestRun> List()
    {
        using SqliteConnection connection = _file.Value.Open();
        using SqliteCommand command = connection.Command($"SELECT {Columns} FROM backtest_run ORDER BY id DESC");
        return command.Rows(Run);
    }

    public BacktestResult? Find(long id)
    {
        using SqliteConnection connection = _file.Value.Open();
        using SqliteCommand command = connection.Command($"SELECT {Columns}, basis, report FROM backtest_run WHERE id = $id", ("$id", id));
        return command.Rows(r => new BacktestResult(Run(r), JsonSerializer.Deserialize<BacktestBasis>(r.GetString(9))!, JsonSerializer.Deserialize<BacktestReport>(r.GetString(10))!)).FirstOrDefault();
    }

    private static BacktestRun Run(SqliteDataReader r) => new(
        r.GetInt64(0), r.GetInt64(1), r.GetString(2), PlannersSql.Date(r.GetString(3)), PlannersSql.Date(r.GetString(4)), r.GetInt32(5), PlannersSql.Date(r.GetString(6)), r.GetString(7), PlannersSql.Time(r.GetString(8)));
}
