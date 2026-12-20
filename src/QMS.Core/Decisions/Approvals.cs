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

/// <summary>What was changed of an approver, or of the amount above which an order needs one (no e-mail), and by whom.</summary>
public sealed record ApproverEvent(string? Email, string What, string By, DateTime At);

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
    internal const string Unsaid = "An approval requires the approver's comment or a reference to the email.";

    /// <summary>Who put the answer down: the approver themselves, signed in, or someone for them, from what they wrote.</summary>
    public static string Recorded(string state, string approverEmail, string by) =>
        state == Asked ? $"Requested by {by}." : string.Equals(approverEmail, by, StringComparison.OrdinalIgnoreCase) ? "Decided in QMS by the approver." : $"Recorded on behalf of the approver by {by}.";

    /// <summary>Why this approver may not approve what <paramref name="asker"/> wants, else null: nobody approves what they asked for themselves.</summary>
    internal static string? Own(string state, Approver approver, string? asker, string what) =>
        state == Approved && string.Equals(approver.Email, asker, StringComparison.OrdinalIgnoreCase) ? $"{approver.Name} {what} and cannot approve it. Select another approver." : null;

    /// <summary>What is wrong with an answer, else null: it is one of the states, and not given tomorrow.</summary>
    public static string? Broken(string state, DateOnly on, DateTime now) =>
        state is not (Asked or Approved or Declined) ? $"Invalid response '{state}'. Allowed: {Asked}, {Approved}, {Declined}."
        : on > DateOnly.FromDateTime(now.ToLocalTime()) ? $"The response date {on:yyyy-MM-dd} is in the future." : null;
}

/// <summary>Who may approve what, in the planners' file.</summary>
public sealed class Approvers(string path)
{
    /// <summary>The eighteenth migration: what each approver may approve; those there before approve flights.</summary>
    public const string Schema = """
        ALTER TABLE approver ADD COLUMN flights INTEGER NOT NULL DEFAULT 1 CHECK (flights IN (0, 1));
        ALTER TABLE approver ADD COLUMN releases INTEGER NOT NULL DEFAULT 0 CHECK (releases IN (0, 1));
        """;

    /// <summary>The twenty-ninth migration: what was changed of the approvers, and by whom, from then on.</summary>
    public const string EventSchema = """
        CREATE TABLE approver_event (
            id INTEGER PRIMARY KEY,
            email TEXT NOT NULL COLLATE NOCASE REFERENCES approver (email),
            what TEXT NOT NULL CHECK (what <> ''),
            done_by TEXT NOT NULL CHECK (done_by <> ''),
            done_at TEXT NOT NULL
        ) STRICT;
        CREATE TRIGGER approver_event_no_update BEFORE UPDATE ON approver_event BEGIN SELECT RAISE(ABORT, 'approver_event is append-only'); END;
        CREATE TRIGGER approver_event_no_delete BEFORE DELETE ON approver_event BEGIN SELECT RAISE(ABORT, 'approver_event is append-only'); END;
        """;

    private readonly OverridesFile _file = new(path);

    /// <summary>What was changed of them, and of the amount above which an order needs one, the newest first.</summary>
    public List<ApproverEvent> Events()
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command("""
            SELECT email, what, done_by, done_at, id FROM approver_event
            UNION ALL SELECT NULL, 'an order above ' || above || ' yen of replenishment needs an approval', set_by, set_at, id FROM order_approval_rule
            ORDER BY 4 DESC, 5 DESC
            """);
        return command.Rows(r => new ApproverEvent(r.TextOrNull(0), r.GetString(1), r.GetString(2), PlannersSql.Time(r.GetString(3))));
    }

    private static void Note(SqliteConnection connection, string email, string what, string by) =>
        connection.Run("INSERT INTO approver_event (email, what, done_by, done_at) VALUES ($email, $what, $by, $at)", ("$email", email), ("$what", what), ("$by", by), ("$at", PlannersSql.Now()));

    /// <summary>The approvers by name; the retired too with <paramref name="retired"/>.</summary>
    public List<Approver> All(bool retired = false)
    {
        using SqliteConnection connection = _file.Open();
        return All(connection, retired);
    }

    private static List<Approver> All(SqliteConnection connection, bool retired)
    {
        using SqliteCommand command = connection.Command($"SELECT id, name, email, title, amount_limit, retired_at, flights, releases, orders_limit FROM approver {(retired ? "" : "WHERE retired_at IS NULL")} ORDER BY name, id");
        return command.Rows(r => new Approver(r.GetInt64(0), r.GetString(1), r.GetString(2), r.GetString(3), r.GetInt64(4), r.IsDBNull(5) ? null : PlannersSql.Time(r.GetString(5)), r.GetInt64(6) == 1, r.GetInt64(7) == 1, r.LongOrNull(8)));
    }

    /// <summary>Those who may approve a flight.</summary>
    public List<Approver> OfFlights() => [.. All().Where(a => a.Flights)];

    /// <summary>Those who may approve a plan whose history is in doubt.</summary>
    public List<Approver> OfReleases() => [.. All().Where(a => a.Releases)];

    /// <summary>Those who may approve large orders, up to <see cref="Approver.OrdersLimit"/>.</summary>
    public List<Approver> OfOrders() => [.. All().Where(a => a.OrdersLimit != null)];

    /// <summary>Adds an approver, or gives the one of that e-mail their new name, title, limit and rights; a retired one comes back. What they answered before keeps who they were.</summary>
    /// <exception cref="ArgumentException">The e-mail is none, the name or title is empty, the limit is below 0, or they may approve nothing.</exception>
    public Approver Save(string by, string email, string name, string title, long amountLimit, bool flights = true, bool releases = false, long? ordersLimit = null)
    {
        (email, name, title) = (email.Trim(), name.Trim(), title.Trim());
        int at = email.IndexOf('@');
        if (at < 1 || at == email.Length - 1 || email.Any(char.IsWhiteSpace)) throw new ArgumentException($"'{email}' is not a valid email address.", nameof(email));
        if (name.Length == 0) throw new ArgumentException("Name is required.", nameof(name));
        if (title.Length == 0) throw new ArgumentException("Job title is required.", nameof(title));
        if (amountLimit < 0) throw new ArgumentException($"The approval limit must be 0 yen or more, not {amountLimit}.", nameof(amountLimit));
        if (ordersLimit < 0) throw new ArgumentException($"The approval limit must be 0 yen or more, not {ordersLimit}.", nameof(ordersLimit));
        if (!flights && !releases && ordersLimit == null) throw new ArgumentException("Assign at least one approval authority: air freight, orders or plan approval.", nameof(flights));
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        Approver? before = All(connection, retired: true).FirstOrDefault(a => Same(a, email));
        connection.Run("""
            INSERT INTO approver (name, email, title, amount_limit, flights, releases, orders_limit) VALUES ($name, $email, $title, $limit, $flights, $releases, $orders)
            ON CONFLICT (email) DO UPDATE SET name = excluded.name, title = excluded.title, amount_limit = excluded.amount_limit, flights = excluded.flights,
                releases = excluded.releases, orders_limit = excluded.orders_limit, retired_at = NULL
            """, ("$orders", ordersLimit), ("$name", name), ("$email", email), ("$title", title), ("$limit", amountLimit), ("$flights", flights ? 1 : 0), ("$releases", releases ? 1 : 0));
        Approver saved = All(connection, retired: false).Single(a => Same(a, email));
        if (saved != before) Note(connection, email, $"{(before == null ? "added" : before.RetiredAt != null ? "reactivated" : "changed")}: {saved.Name}, {saved.Title}, {ApproverDesk.Say(saved)}", by);
        transaction.Commit();
        return saved;
    }

    /// <summary>Retires an approver: asked no more. False where they were already.</summary>
    /// <exception cref="ArgumentException">There is none of that e-mail.</exception>
    public bool Retire(string by, string email)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        using SqliteCommand command = connection.Command("UPDATE approver SET retired_at = $at WHERE email = $email AND retired_at IS NULL",
            ("$email", email.Trim()), ("$at", PlannersSql.Text(DateTime.UtcNow)));
        if (command.ExecuteNonQuery() == 1)
        {
            Note(connection, email.Trim(), "deactivated", by);
            transaction.Commit();
            return true;
        }
        if (All(connection, retired: true).Any(a => Same(a, email.Trim()))) return false;
        throw new ArgumentException($"Approver {email} does not exist.", nameof(email));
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
        using SqliteCommand command = connection.Command("""
            SELECT id, subject, state, approver_id, approver_name, approver_email, approver_title, answered_on, note, recorded_by, recorded_at, quantity, amount
            FROM approval WHERE kind = $kind AND plan_date = $day ORDER BY id
            """, ("$kind", kind), ("$day", PlannersSql.Text(day)));
        return command.Rows(r => new ApprovalAnswer(
                r.GetInt64(0), day, r.GetString(1), r.GetString(2), r.GetInt64(3), r.GetString(4), r.GetString(5), r.GetString(6), PlannersSql.Date(r.GetString(7)),
                r.TextOrNull(8), r.GetString(9), PlannersSql.Time(r.GetString(10)), r.LongOrNull(11),
                r.LongOrNull(12)));
    }

    /// <summary>Records one request or answer for everything in it, all or none.</summary>
    /// <param name="limit">The approver's, where the kind has amounts.</param>
    internal IReadOnlyList<ApprovalAnswer> Insert(
        DateOnly day, IReadOnlyList<ApprovalEntry> entries, string state, Approver approver, long? limit, DateOnly on, string? note, string by, DateTime at)
    {
        List<ApprovalAnswer> made = [];
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        using SqliteCommand next = connection.Command("SELECT coalesce(max(id), 0) + 1 FROM approval");
        long batch = (long)next.ExecuteScalar()!;
        foreach (ApprovalEntry entry in entries)
        {
            using SqliteCommand insert = connection.Command("""
                INSERT INTO approval (kind, plan_date, subject, state, approver_id, approver_name, approver_email, approver_title, answered_on, note, recorded_by, recorded_at,
                                      quantity, amount, approver_limit, batch_id, batch_amount)
                VALUES ($kind, $day, $subject, $state, $approver, $name, $email, $title, $on, $note, $by, $at, $quantity, $amount, $limit, $batch, $together) RETURNING id
                """,
                ("$kind", kind), ("$day", PlannersSql.Text(day)), ("$subject", entry.Subject), ("$state", state), ("$approver", approver.Id), ("$name", approver.Name), ("$email", approver.Email),
                ("$title", approver.Title), ("$on", PlannersSql.Text(on)), ("$note", note), ("$by", by), ("$at", PlannersSql.Text(at)), ("$quantity", entry.Quantity), ("$amount", entry.Amount),
                ("$limit", limit), ("$batch", batch), ("$together", entry.Amount == null ? null : entries.Sum(e => e.Amount)));
            made.Add(new(
                (long)insert.ExecuteScalar()!, day, entry.Subject, state, approver.Id, approver.Name, approver.Email, approver.Title, on, note, by, at, entry.Quantity, entry.Amount));
        }
        transaction.Commit();
        return made;
    }
}
