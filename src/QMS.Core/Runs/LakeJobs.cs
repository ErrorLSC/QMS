using Microsoft.Data.Sqlite;
using QMS.Core.Decisions;

namespace QMS.Core.Runs;

/// <summary>Something that takes the lake's turn, as it is recorded: what, by whom, how far it is, and how it ended.</summary>
/// <param name="Kind">One of <see cref="LakeJobs"/>' kinds.</param>
/// <param name="Subject">What it is of, for people to read: a day, a scenario's name, a file.</param>
/// <param name="Result">What it did, in words, once it is done.</param>
public sealed record LakeJob(
    long Id, string Kind, string Subject, long? Scenario, DateOnly? Day, string By, DateTime StartedAt, int Step, int Of, string Doing, DateTime? EndedAt, string? Failure, string? Result)
{
    public bool Running => EndedAt == null;

    /// <summary>Its process ended before it did: what it wrote last may be half written.</summary>
    public bool Interrupted => Failure == LakeJobs.Interruption;

    public bool Done => EndedAt != null && Failure == null;
}

/// <summary>The lake is being written by another: one at a time.</summary>
public sealed class LakeBusyException(string message) : InvalidOperationException(message);

/// <summary>
/// Who writes the lake, one at a time, whatever process it is in: the pages, the API or the command line. The turn is a
/// lock on a file in the lake, which the system gives back when its process ends, however it ends; the jobs are kept in the
/// planners' file, where every process sees them. A job without an end whose lock nobody holds was interrupted.
/// </summary>
/// <param name="overrides">The planners' file; without one jobs take their turn and are not recorded.</param>
public sealed class LakeJobs(string lake, string? overrides)
{
    public const string Import = "import", Plan = "plan", Publish = "publish", Discard = "discard", Scenario = "scenario", PublishScenario = "publish_scenario", DiscardScenario = "discard_scenario", Upkeep = "upkeep",
        Backtest = "backtest"; // writes nothing there, but nothing may be run beside it

    public const string Interruption = "The process ended before the job was complete.";

    public const string LockFile = ".writing";

    /// <summary>The jobs that write the lake, each kept (migration 32).</summary>
    public const string Schema = """
        CREATE TABLE lake_job (
            id INTEGER PRIMARY KEY,
            kind TEXT NOT NULL CHECK (kind <> ''),
            subject TEXT NOT NULL,
            scenario_id INTEGER,
            plan_date TEXT,
            started_by TEXT NOT NULL CHECK (started_by <> ''),
            started_at TEXT NOT NULL,
            step INTEGER NOT NULL DEFAULT 0,
            steps INTEGER NOT NULL DEFAULT 0,
            doing TEXT NOT NULL DEFAULT '',
            ended_at TEXT,
            failure TEXT,
            result TEXT
        ) STRICT;
        """;

    private const string Columns = "id, kind, subject, scenario_id, plan_date, started_by, started_at, step, steps, doing, ended_at, failure, result";

    private readonly Lazy<OverridesFile>? _file = overrides == null ? null : new(() => new(overrides));

    private string LockPath => Path.Combine(lake, LockFile);

    /// <summary>Takes the turn and records the job.</summary>
    /// <exception cref="LakeBusyException">Another has the turn.</exception>
    public LakeWork Begin(string kind, string subject, string by, DateOnly? day = null, long? scenario = null)
    {
        // Someone who looks whether a job is still alive holds the lock for a moment: that is waited for.
        FileStream? turn = Turn();
        for (int tries = 0; turn == null && tries < 10; tries++)
        {
            Thread.Sleep(50);
            turn = Turn();
        }
        if (turn == null) throw new LakeBusyException(Busy());
        try
        {
            LakeJob job = new(0, kind, subject, scenario, day, by, DateTime.UtcNow, 0, 0, "", null, null, null);
            if (_file == null) return new(this, turn, job);
            using SqliteConnection connection = _file.Value.Open();
            Close(connection);
            using SqliteCommand insert = connection.Command(
                "INSERT INTO lake_job (kind, subject, scenario_id, plan_date, started_by, started_at) VALUES ($kind, $subject, $scenario, $day, $by, $at) RETURNING id",
                ("$kind", kind), ("$subject", subject), ("$scenario", scenario), ("$day", day is DateOnly d ? PlannersSql.Text(d) : null), ("$by", by), ("$at", PlannersSql.Text(job.StartedAt)));
            return new(this, turn, job with { Id = (long)insert.ExecuteScalar()! });
        }
        catch
        {
            turn.Dispose();
            throw;
        }
    }

    /// <summary>Does <paramref name="work"/> in its turn, recorded: done, or failed with what it threw.</summary>
    /// <exception cref="LakeBusyException">Another has the turn.</exception>
    public T Do<T>(string kind, string subject, string by, Func<LakeWork, T> work, DateOnly? day = null, long? scenario = null)
    {
        using LakeWork job = Begin(kind, subject, by, day, scenario);
        try
        {
            T done = work(job);
            job.End();
            return done;
        }
        catch (Exception e)
        {
            job.End(e.Message);
            throw;
        }
    }

    /// <summary>The job going on, in whatever process; null where none is.</summary>
    public LakeJob? Current()
    {
        if (_file == null || Find("ended_at IS NULL", 1) is not [LakeJob open]) return null;
        using FileStream? turn = Turn();
        if (turn == null) return open;
        using SqliteConnection connection = _file.Value.Open();
        Close(connection);
        return null;
    }

    /// <summary>The jobs, the newest first; one whose process is gone is shown interrupted.</summary>
    public List<LakeJob> List(int most = 50)
    {
        Current();
        return Find("TRUE", most);
    }

    public LakeJob? Find(long id)
    {
        Current();
        return Find("id = $id", 1, ("$id", id)).FirstOrDefault();
    }

    /// <summary>The newest job of a kind; null where there was none.</summary>
    public LakeJob? Last(string kind)
    {
        Current();
        return Find("kind = $kind", 1, ("$kind", kind)).FirstOrDefault();
    }

    /// <summary>The newest run of a scenario; null where none is recorded.</summary>
    public LakeJob? LastOf(long scenario)
    {
        Current();
        return Find("kind = $kind AND scenario_id = $id", 1, ("$kind", Scenario), ("$id", scenario)).FirstOrDefault();
    }

    /// <summary>Why one may not begin now.</summary>
    internal string Busy() => Current() is LakeJob j
        ? $"{Say(j)} is currently running (started by {j.By}). Only one job can run at a time; please wait until it has finished."
        : "The planning data is being updated by another job. Please try again shortly.";

    /// <summary>A job in words.</summary>
    public static string Say(LakeJob job) => job.Kind switch
    {
        Import => "Data import",
        Plan => $"Planning run {job.Subject}",
        Publish => $"Publication of plan {job.Subject}",
        Discard => $"Discarding draft {job.Subject}".TrimEnd(),
        Scenario => $"Simulation of {job.Subject}",
        PublishScenario => $"Publication of scenario {job.Subject}",
        DiscardScenario => $"Discarding scenario {job.Subject}",
        Backtest => $"Backtest ({job.Subject})",
        _ => $"Maintenance ({job.Subject})",
    };

    /// <summary>The lock, if nobody has it.</summary>
    private FileStream? Turn()
    {
        Directory.CreateDirectory(lake);
        try { return new FileStream(LockPath, FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None); }
        catch (IOException e) when (e is not (DirectoryNotFoundException or PathTooLongException)) { return null; }
    }

    /// <summary>Ends the jobs left open: whoever calls it has the turn, so nobody works on them.</summary>
    private static void Close(SqliteConnection connection) =>
        connection.Run("UPDATE lake_job SET ended_at = $at, failure = $why WHERE ended_at IS NULL", ("$at", PlannersSql.Now()), ("$why", Interruption));

    private List<LakeJob> Find(string where, int most, params ReadOnlySpan<(string Name, object? Value)> values)
    {
        if (_file == null) return [];
        using SqliteConnection connection = _file.Value.Open();
        using SqliteCommand command = connection.Command($"SELECT {Columns} FROM lake_job WHERE {where} ORDER BY id DESC LIMIT {most}", values);
        return command.Rows(r => new LakeJob(
            r.GetInt64(0), r.GetString(1), r.GetString(2), r.LongOrNull(3), r.TextOrNull(4) is string day ? PlannersSql.Date(day) : null, r.GetString(5), PlannersSql.Time(r.GetString(6)),
            r.GetInt32(7), r.GetInt32(8), r.GetString(9), r.TextOrNull(10) is string ended ? PlannersSql.Time(ended) : null, r.TextOrNull(11), r.TextOrNull(12)));
    }

    internal void Write(string sql, params ReadOnlySpan<(string Name, object? Value)> values)
    {
        if (_file == null) return;
        using SqliteConnection connection = _file.Value.Open();
        connection.Run(sql, values);
    }
}

/// <summary>A job that has its turn at the lake, until it is disposed of.</summary>
public sealed class LakeWork : IDisposable
{
    private readonly LakeJobs _jobs;
    private readonly FileStream _turn;

    internal LakeWork(LakeJobs jobs, FileStream turn, LakeJob job) => (_jobs, _turn, Job) = (jobs, turn, job);

    public LakeJob Job { get; private set; }

    /// <summary>It is a step further.</summary>
    public event Action? Stepped;

    /// <summary>Records how far it is.</summary>
    public void Step(int number, int of, string doing)
    {
        Job = Job with { Step = number, Of = of, Doing = doing };
        // How far it is is for people to look at: no run fails because it could not be written.
        try { _jobs.Write("UPDATE lake_job SET step = $step, steps = $of, doing = $doing WHERE id = $id", ("$step", number), ("$of", of), ("$doing", doing), ("$id", Job.Id)); }
        catch (SqliteException) { }
        Stepped?.Invoke();
    }

    public void Step(ChainProgress p)
    {
        if (p.Took == null) Step(p.Number, p.Of, p.Step);
    }

    /// <summary>Ends it: done with <paramref name="result"/>, or failed. Only the first end counts.</summary>
    public void End(string? failure = null, string? result = null)
    {
        if (!Job.Running) return;
        Job = Job with { EndedAt = DateTime.UtcNow, Failure = failure, Result = result };
        _jobs.Write("UPDATE lake_job SET ended_at = $at, failure = $failure, result = $result WHERE id = $id",
            ("$at", PlannersSql.Text(Job.EndedAt!.Value)), ("$failure", failure), ("$result", result), ("$id", Job.Id));
    }

    /// <summary>Gives the turn back; a job not ended by then is recorded as interrupted by whoever looks next.</summary>
    public void Dispose() => _turn.Dispose();
}
