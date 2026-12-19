using System.Globalization;
using Microsoft.Data.Sqlite;

namespace QMS.Core.Decisions;

/// <summary>
/// Someone who may approve exceptions: flights the rule stops (<paramref name="Flights"/>), up to
/// <paramref name="AmountLimit"/> yen; large orders (<see cref="OrderApprovals"/>) up to <paramref name="OrdersLimit"/> yen,
/// null: none; plans whose history is in doubt (<paramref name="Releases"/>). Retired: asked no more, what they approved stays.
/// </summary>
public sealed record Approver(long Id, string Name, string Email, string Title, long AmountLimit, DateTime? RetiredAt, bool Flights = true, bool Releases = false, long? OrdersLimit = null);

/// <summary>What was recorded of a question: that an approver was asked, or how they answered, with who they were then.</summary>
public sealed record ApprovalAnswer(
    long Id, DateOnly Day, string Subject, string State, long ApproverId, string ApproverName, string ApproverEmail, string ApproverTitle, DateOnly On, string? Note,
    string RecordedBy, DateTime RecordedAt, long? Quantity = null, long? Amount = null);

/// <summary>What a request or an answer is of, and where it counts how many and what they come to in yen.</summary>
public sealed record ApprovalEntry(string Subject, long? Quantity = null, long? Amount = null);

/// <summary>
/// The states and rules every approval has, whatever it is of: someone entitled to is asked by e-mail, outside this
/// system; the planner records here that they asked, and how it was answered.
/// </summary>
public static class Approval
{
    /// <summary>Nobody asked; asked; answered.</summary>
    public const string Open = "open", Asked = "asked", Approved = "approved", Declined = "declined";

    /// <summary>An approval without a word of the approver's.</summary>
    internal const string Unsaid = "An approval says what the approver wrote, or which e-mail it is in.";

    internal const string DateFormat = "yyyy-MM-dd", TimeFormat = "yyyy-MM-dd HH:mm:ss.fff";

    /// <summary>What is wrong with an answer, else null: it is one of the states, and not given tomorrow.</summary>
    public static string? Broken(string state, DateOnly on, DateTime now) =>
        state is not (Asked or Approved or Declined) ? $"An answer is {Asked}, {Approved} or {Declined}, not {state}."
        : on > DateOnly.FromDateTime(now.ToLocalTime()) ? $"{on:yyyy-MM-dd} is still to come." : null;

    internal static string Text(DateOnly day) => day.ToString(DateFormat, CultureInfo.InvariantCulture);

    internal static string Text(DateTime at) => at.ToString(TimeFormat, CultureInfo.InvariantCulture);

    internal static DateOnly Date(string text) => DateOnly.ParseExact(text, DateFormat, CultureInfo.InvariantCulture);

    internal static DateTime Time(string text) => DateTime.SpecifyKind(DateTime.ParseExact(text, TimeFormat, CultureInfo.InvariantCulture), DateTimeKind.Utc);
}

/// <summary>Who may approve what, in the planners' file.</summary>
public sealed class Approvers(string path)
{
    /// <summary>The eighteenth migration: what each approver may approve; those there before approve flights.</summary>
    public const string Schema = """
        ALTER TABLE approver ADD COLUMN flights INTEGER NOT NULL DEFAULT 1 CHECK (flights IN (0, 1));
        ALTER TABLE approver ADD COLUMN releases INTEGER NOT NULL DEFAULT 0 CHECK (releases IN (0, 1));
        """;

    private readonly OverridesFile _file = new(path);

    /// <summary>The approvers by name; the retired too with <paramref name="retired"/>.</summary>
    public List<Approver> All(bool retired = false)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = $"SELECT id, name, email, title, amount_limit, retired_at, flights, releases, orders_limit FROM approver {(retired ? "" : "WHERE retired_at IS NULL")} ORDER BY name, id";
        using SqliteDataReader r = command.ExecuteReader();
        List<Approver> found = [];
        while (r.Read())
            found.Add(new(r.GetInt64(0), r.GetString(1), r.GetString(2), r.GetString(3), r.GetInt64(4), r.IsDBNull(5) ? null : Approval.Time(r.GetString(5)), r.GetInt64(6) == 1, r.GetInt64(7) == 1, r.IsDBNull(8) ? null : r.GetInt64(8)));
        return found;
    }

    /// <summary>Those who may approve a flight.</summary>
    public List<Approver> OfFlights() => [.. All().Where(a => a.Flights)];

    /// <summary>Those who may approve a plan whose history is in doubt.</summary>
    public List<Approver> OfReleases() => [.. All().Where(a => a.Releases)];

    /// <summary>Those who may approve large orders, up to <see cref="Approver.OrdersLimit"/>.</summary>
    public List<Approver> OfOrders() => [.. All().Where(a => a.OrdersLimit != null)];

    /// <summary>Adds an approver, or gives the one of that e-mail their new name, title, limit and rights; a retired one comes back. What they answered before keeps who they were.</summary>
    /// <exception cref="ArgumentException">The e-mail is none, the name or title is empty, the limit is below 0, or they may approve nothing.</exception>
    public Approver Save(string email, string name, string title, long amountLimit, bool flights = true, bool releases = false, long? ordersLimit = null)
    {
        (email, name, title) = (email.Trim(), name.Trim(), title.Trim());
        int at = email.IndexOf('@');
        if (at < 1 || at == email.Length - 1 || email.Any(char.IsWhiteSpace)) throw new ArgumentException($"'{email}' is no e-mail address.", nameof(email));
        if (name.Length == 0) throw new ArgumentException("An approver has a name.", nameof(name));
        if (title.Length == 0) throw new ArgumentException("An approver has a title.", nameof(title));
        if (amountLimit < 0) throw new ArgumentException($"The most an approver may approve is 0 yen or more, not {amountLimit}.", nameof(amountLimit));
        if (ordersLimit < 0) throw new ArgumentException($"The most an approver may approve is 0 yen or more, not {ordersLimit}.", nameof(ordersLimit));
        if (!flights && !releases && ordersLimit == null) throw new ArgumentException("An approver may approve something, flights, orders or releases: retire one who may not.", nameof(flights));
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = """
            INSERT INTO approver (name, email, title, amount_limit, flights, releases, orders_limit) VALUES ($name, $email, $title, $limit, $flights, $releases, $orders)
            ON CONFLICT (email) DO UPDATE SET name = excluded.name, title = excluded.title, amount_limit = excluded.amount_limit, flights = excluded.flights,
                releases = excluded.releases, orders_limit = excluded.orders_limit, retired_at = NULL
            """;
        foreach (var (parameter, value) in new (string, object?)[] { ("$orders", ordersLimit), ("$name", name), ("$email", email), ("$title", title), ("$limit", amountLimit), ("$flights", flights ? 1 : 0), ("$releases", releases ? 1 : 0) })
            command.Parameters.AddWithValue(parameter, value ?? DBNull.Value);
        command.ExecuteNonQuery();
        return All().Single(a => Same(a, email));
    }

    /// <summary>Retires an approver: asked no more. False where they were already.</summary>
    /// <exception cref="ArgumentException">There is none of that e-mail.</exception>
    public bool Retire(string email)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = "UPDATE approver SET retired_at = $at WHERE email = $email AND retired_at IS NULL";
        command.Parameters.AddWithValue("$email", email.Trim());
        command.Parameters.AddWithValue("$at", Approval.Text(DateTime.UtcNow));
        if (command.ExecuteNonQuery() == 1) return true;
        if (All(retired: true).Any(a => Same(a, email.Trim()))) return false;
        throw new ArgumentException($"There is no approver {email}.", nameof(email));
    }

    private static bool Same(Approver approver, string email) => string.Equals(approver.Email, email, StringComparison.OrdinalIgnoreCase);
}

/// <summary>
/// Questions asked and answered about a plan's day, of any <paramref name="kind"/>, each of a subject: what exactly was
/// approved. Another subject is another question.
/// </summary>
/// <remarks>
/// Append-only, and the file itself refuses an answer of someone who may not give it. The flights keep answers of their
/// own (<see cref="FlightApprovals"/>): theirs make decisions on lines, and have quantities and amounts.
/// </remarks>
public sealed class ApprovalLog(string path, string kind)
{
    /// <summary>A plan whose history is in doubt (<see cref="PlanReleases"/>).</summary>
    public const string Release = "release";

    /// <summary>A large replenishment order (<see cref="OrderApprovals"/>).</summary>
    public const string Order = "order";

    /// <summary>The nineteenth migration.</summary>
    public const string Schema = """
        CREATE TABLE approval (
            id INTEGER PRIMARY KEY,
            kind TEXT NOT NULL CHECK (kind IN ('release')),
            plan_date TEXT NOT NULL CHECK (plan_date GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            subject TEXT NOT NULL CHECK (subject <> ''),
            state TEXT NOT NULL CHECK (state IN ('asked', 'approved', 'declined')),
            approver_id INTEGER NOT NULL REFERENCES approver (id),
            approver_name TEXT NOT NULL, approver_email TEXT NOT NULL, approver_title TEXT NOT NULL,
            answered_on TEXT NOT NULL CHECK (answered_on GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            note TEXT,
            recorded_by TEXT NOT NULL CHECK (recorded_by <> ''),
            recorded_at TEXT NOT NULL,
            CHECK (state <> 'approved' OR trim(coalesce(note, '')) <> '')
        ) STRICT;
        CREATE INDEX approval_day ON approval (kind, plan_date, id);
        CREATE TRIGGER approval_release_right BEFORE INSERT ON approval
            WHEN NEW.kind = 'release' AND NOT EXISTS (SELECT 1 FROM approver WHERE id = NEW.approver_id AND releases = 1 AND retired_at IS NULL)
            BEGIN SELECT RAISE(ABORT, 'this approver may not release a plan'); END;
        CREATE TRIGGER approval_no_update BEFORE UPDATE ON approval BEGIN SELECT RAISE(ABORT, 'approval is append-only'); END;
        CREATE TRIGGER approval_no_delete BEFORE DELETE ON approval BEGIN SELECT RAISE(ABORT, 'approval is append-only'); END;
        """;

    /// <summary>The twenty-first migration: orders too, with quantities, amounts and the limits they are within; the table made again, its rows kept.</summary>
    public const string OrderSchema = """
        CREATE TABLE approval_2 (
            id INTEGER PRIMARY KEY,
            kind TEXT NOT NULL CHECK (kind IN ('release', 'order')),
            plan_date TEXT NOT NULL CHECK (plan_date GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            subject TEXT NOT NULL CHECK (subject <> ''),
            state TEXT NOT NULL CHECK (state IN ('asked', 'approved', 'declined')),
            approver_id INTEGER NOT NULL REFERENCES approver (id),
            approver_name TEXT NOT NULL, approver_email TEXT NOT NULL, approver_title TEXT NOT NULL,
            answered_on TEXT NOT NULL CHECK (answered_on GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            note TEXT,
            recorded_by TEXT NOT NULL CHECK (recorded_by <> ''),
            recorded_at TEXT NOT NULL,
            quantity INTEGER, amount INTEGER, approver_limit INTEGER, batch_id INTEGER, batch_amount INTEGER,
            CHECK (state <> 'approved' OR trim(coalesce(note, '')) <> ''),
            CHECK (kind <> 'order' OR (quantity IS NOT NULL AND quantity > 0 AND amount IS NOT NULL AND amount >= 0 AND approver_limit IS NOT NULL
                                       AND batch_id IS NOT NULL AND batch_amount IS NOT NULL AND batch_amount >= amount)),
            CHECK (kind <> 'order' OR state <> 'approved' OR batch_amount <= approver_limit)
        ) STRICT;
        INSERT INTO approval_2 (id, kind, plan_date, subject, state, approver_id, approver_name, approver_email, approver_title, answered_on, note, recorded_by, recorded_at)
            SELECT id, kind, plan_date, subject, state, approver_id, approver_name, approver_email, approver_title, answered_on, note, recorded_by, recorded_at FROM approval;
        DROP TABLE approval;
        ALTER TABLE approval_2 RENAME TO approval;
        CREATE INDEX approval_day ON approval (kind, plan_date, id);
        CREATE TRIGGER approval_release_right BEFORE INSERT ON approval
            WHEN NEW.kind = 'release' AND NOT EXISTS (SELECT 1 FROM approver WHERE id = NEW.approver_id AND releases = 1 AND retired_at IS NULL)
            BEGIN SELECT RAISE(ABORT, 'this approver may not release a plan'); END;
        CREATE TRIGGER approval_order_right BEFORE INSERT ON approval
            WHEN NEW.kind = 'order' AND NOT EXISTS (SELECT 1 FROM approver WHERE id = NEW.approver_id AND orders_limit = NEW.approver_limit AND retired_at IS NULL)
            BEGIN SELECT RAISE(ABORT, 'this approver may not approve orders up to that limit'); END;
        CREATE TRIGGER approval_no_update BEFORE UPDATE ON approval BEGIN SELECT RAISE(ABORT, 'approval is append-only'); END;
        CREATE TRIGGER approval_no_delete BEFORE DELETE ON approval BEGIN SELECT RAISE(ABORT, 'approval is append-only'); END;
        """;

    private readonly OverridesFile _file = new(path);

    /// <summary>Everything asked and answered of the day, in the order recorded.</summary>
    public List<ApprovalAnswer> Of(DateOnly day)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = """
            SELECT id, subject, state, approver_id, approver_name, approver_email, approver_title, answered_on, note, recorded_by, recorded_at, quantity, amount
            FROM approval WHERE kind = $kind AND plan_date = $day ORDER BY id
            """;
        command.Parameters.AddWithValue("$kind", kind);
        command.Parameters.AddWithValue("$day", Approval.Text(day));
        using SqliteDataReader r = command.ExecuteReader();
        List<ApprovalAnswer> found = [];
        while (r.Read())
            found.Add(new(
                r.GetInt64(0), day, r.GetString(1), r.GetString(2), r.GetInt64(3), r.GetString(4), r.GetString(5), r.GetString(6), Approval.Date(r.GetString(7)),
                r.IsDBNull(8) ? null : r.GetString(8), r.GetString(9), Approval.Time(r.GetString(10)), r.IsDBNull(11) ? null : r.GetInt64(11),
                r.IsDBNull(12) ? null : r.GetInt64(12)));
        return found;
    }

    /// <summary>Records one request or answer for everything in it, all or none.</summary>
    /// <param name="limit">The approver's, where the kind has amounts.</param>
    internal IReadOnlyList<ApprovalAnswer> Insert(
        DateOnly day, IReadOnlyList<ApprovalEntry> entries, string state, Approver approver, long? limit, DateOnly on, string? note, string by, DateTime at)
    {
        List<ApprovalAnswer> made = [];
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        using SqliteCommand next = connection.CreateCommand();
        next.Transaction = transaction;
        next.CommandText = "SELECT coalesce(max(id), 0) + 1 FROM approval";
        long batch = (long)next.ExecuteScalar()!;
        foreach (ApprovalEntry entry in entries)
        {
            using SqliteCommand insert = connection.CreateCommand();
            insert.Transaction = transaction;
            insert.CommandText = """
                INSERT INTO approval (kind, plan_date, subject, state, approver_id, approver_name, approver_email, approver_title, answered_on, note, recorded_by, recorded_at,
                                      quantity, amount, approver_limit, batch_id, batch_amount)
                VALUES ($kind, $day, $subject, $state, $approver, $name, $email, $title, $on, $note, $by, $at, $quantity, $amount, $limit, $batch, $together) RETURNING id
                """;
            foreach (var (name, value) in new (string, object?)[]
                {
                    ("$kind", kind), ("$day", Approval.Text(day)), ("$subject", entry.Subject), ("$state", state), ("$approver", approver.Id), ("$name", approver.Name), ("$email", approver.Email),
                    ("$title", approver.Title), ("$on", Approval.Text(on)), ("$note", note), ("$by", by), ("$at", Approval.Text(at)), ("$quantity", entry.Quantity), ("$amount", entry.Amount),
                    ("$limit", limit), ("$batch", batch), ("$together", entry.Amount == null ? null : entries.Sum(e => e.Amount)),
                })
                insert.Parameters.AddWithValue(name, value ?? DBNull.Value);
            made.Add(new(
                (long)insert.ExecuteScalar()!, day, entry.Subject, state, approver.Id, approver.Name, approver.Email, approver.Title, on, note, by, at, entry.Quantity, entry.Amount));
        }
        transaction.Commit();
        return made;
    }
}
