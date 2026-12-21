using Microsoft.Data.Sqlite;
using QMS.Core.Demand;

namespace QMS.Core.Decisions;

/// <summary>A customer type's rank as kept: by whom and when, and why.</summary>
public sealed record KeptCustomerTypeRank(string CustomerType, long Rank, string? Note, string SetBy, DateTime SetAt);

/// <summary>
/// The planners' ranks of the customer types (CUSTOMER_MASTER.CustomerType, the ERP's), 1 the first served, which the
/// Demand Priority module serves by where supply falls short (<see cref="DemandPriorityParams.Customer"/>). The types are
/// the ERP's; the order they are served in is planning's, and the ERP does not keep it. Each change is logged.
/// </summary>
public sealed class CustomerTypeRanks(string path)
{
    /// <summary>The ranks and their log (migration 43).</summary>
    public const string Schema = """
        CREATE TABLE customer_type_rank (
            customer_type TEXT PRIMARY KEY CHECK (trim(customer_type) <> ''),
            rank INTEGER NOT NULL CHECK (rank BETWEEN 1 AND 99),
            note TEXT,
            set_by TEXT NOT NULL CHECK (set_by <> ''),
            set_at TEXT NOT NULL
        ) STRICT;
        CREATE TABLE customer_type_rank_event (
            id INTEGER PRIMARY KEY,
            customer_type TEXT NOT NULL,
            rank INTEGER,
            note TEXT,
            done_by TEXT NOT NULL CHECK (done_by <> ''),
            done_at TEXT NOT NULL
        ) STRICT;
        CREATE TRIGGER customer_type_rank_event_no_update BEFORE UPDATE ON customer_type_rank_event BEGIN SELECT RAISE(ABORT, 'the log is append-only'); END;
        CREATE TRIGGER customer_type_rank_event_no_delete BEFORE DELETE ON customer_type_rank_event BEGIN SELECT RAISE(ABORT, 'the log is append-only'); END;
        """;

    public const long Least = 1, Most = 99;

    private readonly OverridesFile _file = new(path);

    /// <summary>The ranks, the first served first.</summary>
    public List<KeptCustomerTypeRank> All()
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command("SELECT customer_type, rank, note, set_by, set_at FROM customer_type_rank ORDER BY rank, customer_type");
        return command.Rows(r => new KeptCustomerTypeRank(r.GetString(0), r.GetInt64(1), r.IsDBNull(2) ? null : r.GetString(2), r.GetString(3), PlannersSql.Time(r.GetString(4))));
    }

    /// <summary>The ranks as the engine takes them.</summary>
    public List<CustomerTypeRank> Ranks() => [.. All().Select(k => new CustomerTypeRank(k.CustomerType, k.Rank))];

    /// <summary>Ranks a customer type, or ranks it again.</summary>
    /// <exception cref="ArgumentException">No type, or a rank out of range.</exception>
    public void Set(string customerType, long rank, string? note, string by)
    {
        if (string.IsNullOrWhiteSpace(customerType)) throw new ArgumentException("A customer type is required.", nameof(customerType));
        if (rank is < Least or > Most) throw new ArgumentException($"A rank is from {Least} (served first) to {Most}, not {rank}.", nameof(rank));
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        connection.Run("""
            INSERT INTO customer_type_rank (customer_type, rank, note, set_by, set_at) VALUES ($type, $rank, $note, $by, $at)
            ON CONFLICT (customer_type) DO UPDATE SET rank = excluded.rank, note = excluded.note, set_by = excluded.set_by, set_at = excluded.set_at
            """, ("$type", customerType.Trim()), ("$rank", rank), ("$note", PlannersSql.Trimmed(note)), ("$by", by), ("$at", PlannersSql.Now()));
        Log(connection, customerType.Trim(), rank, note, by);
        transaction.Commit();
    }

    /// <summary>Takes a type's rank away: its customers are served as those of no rank. Whether there was one.</summary>
    public bool Remove(string customerType, string? note, string by)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        using SqliteCommand delete = connection.Command("DELETE FROM customer_type_rank WHERE customer_type = $type", ("$type", customerType.Trim()));
        bool removed = delete.ExecuteNonQuery() > 0;
        if (removed) Log(connection, customerType.Trim(), null, note, by);
        transaction.Commit();
        return removed;
    }

    /// <summary>What was done, the newest first: a rank null where it was taken away.</summary>
    public List<KeptCustomerTypeRank?> Log()
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command("SELECT customer_type, rank, note, done_by, done_at FROM customer_type_rank_event ORDER BY id DESC");
        return command.Rows(r => (KeptCustomerTypeRank?)new KeptCustomerTypeRank(r.GetString(0), r.IsDBNull(1) ? 0 : r.GetInt64(1), r.IsDBNull(2) ? null : r.GetString(2), r.GetString(3), PlannersSql.Time(r.GetString(4))));
    }

    private static void Log(SqliteConnection connection, string type, long? rank, string? note, string by) =>
        connection.Run("INSERT INTO customer_type_rank_event (customer_type, rank, note, done_by, done_at) VALUES ($type, $rank, $note, $by, $at)",
            ("$type", type), ("$rank", rank), ("$note", PlannersSql.Trimmed(note)), ("$by", by), ("$at", PlannersSql.Now()));
}
