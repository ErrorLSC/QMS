using System.Globalization;
using Microsoft.Data.Sqlite;
using QMS.Core.Decisions;

namespace QMS.Core.Runs;

/// <summary>From where the data summary marks what it finds.</summary>
/// <param name="HistoryLoss">The per cent of its records a table that only grows may lack against the import before.</param>
/// <param name="OtherLoss">The same of every other table.</param>
/// <param name="StaleDays">The days data may be behind the rest, or behind today.</param>
public sealed record DataLimits(double HistoryLoss = 1, double OtherLoss = 20, int StaleDays = 7)
{
    public static readonly DataLimits Default = new();

    /// <summary>What is wrong with them, else null.</summary>
    public string? Wrong() =>
        !(HistoryLoss is >= 0 and < 100 && OtherLoss is >= 0 and < 100) ? "The loss of records must be at least 0% and less than 100%."
        : StaleDays is < 0 or > 365 ? "The number of days must be between 0 and 365." : null;

    public string Said => string.Create(CultureInfo.InvariantCulture, $"history tables {HistoryLoss:0.##}%, other tables {OtherLoss:0.##}%, {StaleDays} {(StaleDays == 1 ? "day" : "days")}");
}

/// <summary>The limits in the planners' file: the defaults until an administrator sets others, each change noted.</summary>
public sealed class DataLimitStore(string overrides)
{
    /// <summary>The limits, one row at most (migration 36).</summary>
    public const string Schema = """
        CREATE TABLE data_limit (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            history_loss REAL NOT NULL CHECK (history_loss >= 0 AND history_loss < 100),
            other_loss REAL NOT NULL CHECK (other_loss >= 0 AND other_loss < 100),
            stale_days INTEGER NOT NULL CHECK (stale_days BETWEEN 0 AND 365)
        ) STRICT;
        """;

    private readonly Lazy<OverridesFile> _file = new(() => new(overrides));

    public DataLimits Now()
    {
        using SqliteConnection connection = _file.Value.Open();
        using SqliteCommand command = connection.Command("SELECT history_loss, other_loss, stale_days FROM data_limit");
        return command.Rows(r => new DataLimits(r.GetDouble(0), r.GetDouble(1), r.GetInt32(2))).FirstOrDefault() ?? DataLimits.Default;
    }

    /// <summary>Sets them; the same again is no change.</summary>
    public void Set(DataLimits limits, string by)
    {
        DataLimits before = Now();
        if (limits == before) return;
        using SqliteConnection connection = _file.Value.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        connection.Run("INSERT INTO data_limit (id, history_loss, other_loss, stale_days) VALUES (1, $history, $other, $days) ON CONFLICT (id) DO UPDATE SET history_loss = $history, other_loss = $other, stale_days = $days",
            ("$history", limits.HistoryLoss), ("$other", limits.OtherLoss), ("$days", limits.StaleDays));
        ChangeLog.Note(connection, ChangeLog.Limits, $"Limits changed from {before.Said} to {limits.Said}", by);
        transaction.Commit();
    }

    public List<ChangeEntry> Changes() => ChangeLog.Of(_file.Value, ChangeLog.Limits);
}
