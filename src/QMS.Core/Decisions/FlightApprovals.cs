using System.Globalization;
using Microsoft.Data.Sqlite;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Fcl;

namespace QMS.Core.Decisions;

/// <summary>Someone who may approve a flight the rule stops, up to <paramref name="AmountLimit"/> yen; retired: asked no more, what they approved stays.</summary>
public sealed record Approver(long Id, string Name, string Email, string Title, long AmountLimit, DateTime? RetiredAt);

/// <summary>
/// What was recorded of a blocked flight: that an approver was asked, or how they answered, with who they were then
/// (name, title, limit) and the decision on the line it made (<paramref name="DecisionId"/>, none for a question).
/// </summary>
public sealed record FlightAnswer(
    long Id, PlanLineKey Line, long Snapshot, string State, long Quantity, long Amount, long ApproverId, string ApproverName, string ApproverEmail,
    string ApproverTitle, DateOnly On, string? Note, long? DecisionId, string RecordedBy, DateTime RecordedAt);

/// <summary>A blocked flight as it stands: one of <see cref="FlightApprovals"/>' states, its last answer, and who decided it.</summary>
/// <param name="Earlier">The answer was given on a version of the plan published again since: to be asked again.</param>
public sealed record FlightRow(BlockedFlight Flight, string State, FlightAnswer? Answer, bool Earlier, long? DecidedQty);

/// <summary>An answer to record: for how many pieces, whose, when, and what they wrote.</summary>
public sealed record AnswerRequest(PlanLineKey Line, string State, long Quantity, long ApproverId, DateOnly On, string? Note);

/// <summary>A flight of a request for several: the line, and how many pieces.</summary>
public sealed record AskedFlight(PlanLineKey Line, long Quantity);

/// <summary>One answer to one e-mail, for every flight in it (<see cref="AnswerRequest"/>).</summary>
public sealed record BatchRequest(DateOnly Day, IReadOnlyList<AskedFlight> Flights, string State, long ApproverId, DateOnly On, string? Note);

/// <summary>
/// The exceptions to the rule on goods that never fly (<see cref="Flights"/>): the planner asks an approver by e-mail,
/// outside this system, and records here that they asked and how it was answered. Only an approval orders the flight, at
/// the quantity approved, by an approver whose limit its amount is within.
/// </summary>
/// <remarks>
/// Append-only, as the decisions are; the file itself refuses an approval above the approver's limit. An answer and the
/// decision it makes on the line are recorded together or not at all.
/// </remarks>
public sealed class FlightApprovals(Worklist worklist, DecisionStore decisions)
{
    /// <summary>A flight's states: nobody asked; asked; answered; or the planner did not think it worth asking.</summary>
    public const string Open = "open", Asked = "asked", Approved = "approved", Declined = "declined", Dropped = "dropped";

    private const string DateFormat = "yyyy-MM-dd", TimeFormat = "yyyy-MM-dd HH:mm:ss.fff";

    /// <summary>The twelfth migration: who may approve, with one to start with, and what was asked and answered.</summary>
    public const string Schema = """
        CREATE TABLE approver (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL CHECK (trim(name) <> ''),
            email TEXT NOT NULL COLLATE NOCASE UNIQUE CHECK (email LIKE '_%@_%'),
            title TEXT NOT NULL CHECK (trim(title) <> ''),
            amount_limit INTEGER NOT NULL CHECK (amount_limit >= 0),
            retired_at TEXT
        ) STRICT;
        INSERT INTO approver (name, email, title, amount_limit) VALUES ('LSC', 'lsc@example.com', 'Sales Manager', 2147483647);
        CREATE TRIGGER approver_no_delete BEFORE DELETE ON approver BEGIN SELECT RAISE(ABORT, 'an approver is retired, not deleted'); END;
        CREATE TABLE flight_answer (
            id INTEGER PRIMARY KEY,
            plan_date TEXT NOT NULL CHECK (plan_date GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            ITEMNUM TEXT NOT NULL, Warehouse TEXT NOT NULL, VendorCode TEXT NOT NULL, TransportMode TEXT NOT NULL,
            snapshot_id INTEGER NOT NULL,
            state TEXT NOT NULL CHECK (state IN ('asked', 'approved', 'declined')),
            quantity INTEGER NOT NULL CHECK (quantity > 0),
            amount INTEGER NOT NULL CHECK (amount >= 0),
            approver_id INTEGER NOT NULL REFERENCES approver (id),
            approver_name TEXT NOT NULL, approver_email TEXT NOT NULL, approver_title TEXT NOT NULL, approver_limit INTEGER NOT NULL,
            answered_on TEXT NOT NULL CHECK (answered_on GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            note TEXT,
            decision_id INTEGER REFERENCES line_decision (id),
            recorded_by TEXT NOT NULL CHECK (recorded_by <> ''),
            recorded_at TEXT NOT NULL,
            CHECK (state <> 'approved' OR amount <= approver_limit),
            CHECK ((state = 'asked') = (decision_id IS NULL))
        ) STRICT;
        CREATE INDEX flight_answer_line ON flight_answer (plan_date, ITEMNUM, Warehouse, VendorCode, TransportMode, id);
        CREATE TRIGGER flight_answer_no_update BEFORE UPDATE ON flight_answer BEGIN SELECT RAISE(ABORT, 'flight_answer is append-only'); END;
        CREATE TRIGGER flight_answer_no_delete BEFORE DELETE ON flight_answer BEGIN SELECT RAISE(ABORT, 'flight_answer is append-only'); END;
        """;

    /// <summary>
    /// The thirteenth migration: the flights asked for or answered together, by the first one's id, and what they come to:
    /// the approver's limit is on that, so that a large amount is not split under it.
    /// </summary>
    public const string BatchSchema = """
        ALTER TABLE flight_answer ADD COLUMN batch_id INTEGER;
        ALTER TABLE flight_answer ADD COLUMN batch_amount INTEGER CHECK (batch_amount IS NULL OR (batch_amount >= amount AND (state <> 'approved' OR batch_amount <= approver_limit)));
        """;

    private readonly OverridesFile _file = new(decisions.Path);

    /// <summary>The approvers by name; the retired too with <paramref name="retired"/>.</summary>
    public List<Approver> Approvers(bool retired = false)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = $"SELECT id, name, email, title, amount_limit, retired_at FROM approver {(retired ? "" : "WHERE retired_at IS NULL")} ORDER BY name, id";
        using SqliteDataReader r = command.ExecuteReader();
        List<Approver> found = [];
        while (r.Read()) found.Add(new(r.GetInt64(0), r.GetString(1), r.GetString(2), r.GetString(3), r.GetInt64(4), r.IsDBNull(5) ? null : Time(r.GetString(5))));
        return found;
    }

    /// <summary>Adds an approver, or gives the one of that e-mail their new name, title and limit; a retired one comes back. What they answered before keeps who they were.</summary>
    /// <exception cref="ArgumentException">The e-mail is none, the name or title is empty, or the limit is below 0.</exception>
    public Approver Save(string email, string name, string title, long amountLimit)
    {
        (email, name, title) = (email.Trim(), name.Trim(), title.Trim());
        int at = email.IndexOf('@');
        if (at < 1 || at == email.Length - 1 || email.Any(char.IsWhiteSpace)) throw new ArgumentException($"'{email}' is no e-mail address.", nameof(email));
        if (name.Length == 0) throw new ArgumentException("An approver has a name.", nameof(name));
        if (title.Length == 0) throw new ArgumentException("An approver has a title.", nameof(title));
        if (amountLimit < 0) throw new ArgumentException($"The most an approver may approve is 0 yen or more, not {amountLimit}.", nameof(amountLimit));
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = """
            INSERT INTO approver (name, email, title, amount_limit) VALUES ($name, $email, $title, $limit)
            ON CONFLICT (email) DO UPDATE SET name = excluded.name, title = excluded.title, amount_limit = excluded.amount_limit, retired_at = NULL
            """;
        command.Parameters.AddWithValue("$name", name);
        command.Parameters.AddWithValue("$email", email);
        command.Parameters.AddWithValue("$title", title);
        command.Parameters.AddWithValue("$limit", amountLimit);
        command.ExecuteNonQuery();
        return Approvers().Single(a => string.Equals(a.Email, email, StringComparison.OrdinalIgnoreCase));
    }

    /// <summary>Retires an approver: asked no more. False where they were already.</summary>
    /// <exception cref="ArgumentException">There is none of that e-mail.</exception>
    public bool Retire(string email)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = "UPDATE approver SET retired_at = $at WHERE email = $email AND retired_at IS NULL";
        command.Parameters.AddWithValue("$email", email.Trim());
        command.Parameters.AddWithValue("$at", DateTime.UtcNow.ToString(TimeFormat, CultureInfo.InvariantCulture));
        if (command.ExecuteNonQuery() == 1) return true;
        if (Approvers(retired: true).Any(a => string.Equals(a.Email, email.Trim(), StringComparison.OrdinalIgnoreCase))) return false;
        throw new ArgumentException($"There is no approver {email}.", nameof(email));
    }

    /// <summary>The day's blocked flights as they stand; null where the day is not published.</summary>
    public List<FlightRow>? Of(DateOnly day)
    {
        if (worklist.Version(day) is not long version) return null;
        using DataFrame? flights = worklist.Flights(day);
        if (flights == null) return [];
        using DataFrame current = decisions.Decisions(day);
        Dictionary<PlanLineKey, LineDecision> decided = current.AsQueryable<LineDecision>().ToList()
            .ToDictionary(d => new PlanLineKey(day, d.ITEMNUM, d.Warehouse, d.VendorCode, d.TransportMode));
        Dictionary<PlanLineKey, FlightAnswer> answers = Answers(day).GroupBy(a => a.Line).ToDictionary(g => g.Key, g => g.Last());
        return
        [
            .. flights.AsQueryable<BlockedFlight>().ToList().Select(f =>
            {
                PlanLineKey key = new(day, f.ITEMNUM, f.Warehouse, f.VendorCode, f.TransportMode);
                LineDecision? decision = decided.TryGetValue(key, out LineDecision? d) && d.Snapshot == version ? d : null;
                FlightAnswer? answer = answers.GetValueOrDefault(key);
                bool earlier = answer != null && answer.Snapshot != version;
                // Dropped after it was asked or answered: the decision is the later word.
                bool dropped = decision is { DecidedQty: 0 } && (answer == null || earlier || (answer.DecisionId != decision.DecisionId && decision.DecidedAt > answer.RecordedAt));
                return new FlightRow(f, dropped ? Dropped : answer == null || earlier ? Open : answer.State, answer, earlier, decision?.DecidedQty);
            }),
        ];
    }

    /// <summary>Everything asked and answered of the day's flights, in the order recorded.</summary>
    public List<FlightAnswer> Answers(DateOnly day)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = """
            SELECT id, ITEMNUM, Warehouse, VendorCode, TransportMode, snapshot_id, state, quantity, amount, approver_id, approver_name, approver_email, approver_title,
                   answered_on, note, decision_id, recorded_by, recorded_at
            FROM flight_answer WHERE plan_date = $day ORDER BY id
            """;
        command.Parameters.AddWithValue("$day", day.ToString(DateFormat, CultureInfo.InvariantCulture));
        using SqliteDataReader r = command.ExecuteReader();
        List<FlightAnswer> found = [];
        while (r.Read())
            found.Add(new(
                r.GetInt64(0), new(day, r.GetString(1), r.GetString(2), r.GetString(3), r.GetString(4)), r.GetInt64(5), r.GetString(6), r.GetInt64(7), r.GetInt64(8), r.GetInt64(9),
                r.GetString(10), r.GetString(11), r.GetString(12), DateOnly.ParseExact(r.GetString(13), DateFormat, CultureInfo.InvariantCulture), r.IsDBNull(14) ? null : r.GetString(14),
                r.IsDBNull(15) ? null : r.GetInt64(15), r.GetString(16), Time(r.GetString(17))));
        return found;
    }

    /// <summary>
    /// Records that an approver was asked, or their answer: approved, the flight is ordered at the quantity approved;
    /// declined, it is decided at none. On the plan version <paramref name="seen"/>, as decisions are.
    /// </summary>
    public (FlightAnswer? Answer, DecisionRefusal? Refusal, string? Message) Record(AnswerRequest request, long? seen, string by, DateTime? at = null)
    {
        var (answers, refusal, message) = RecordAll(
            new(request.Line.PlanDate, [new(request.Line, request.Quantity)], request.State, request.ApproverId, request.On, request.Note), seen, by, at);
        return (answers.Count == 0 ? null : answers[0], refusal, message);
    }

    /// <summary>
    /// Records one request or answer for several flights, all or none. The approver's limit is on what they come to
    /// together.
    /// </summary>
    public (IReadOnlyList<FlightAnswer> Answers, DecisionRefusal? Refusal, string? Message) RecordAll(BatchRequest request, long? seen, string by, DateTime? at = null)
    {
        (IReadOnlyList<FlightAnswer>, DecisionRefusal?, string?) No(DecisionRefusal refusal, string why) => ([], refusal, why);
        if (request.State is not (Asked or Approved or Declined)) return No(DecisionRefusal.Invalid, $"An answer is {Asked}, {Approved} or {Declined}, not {request.State}.");
        if (request.Flights.Count == 0) return No(DecisionRefusal.Invalid, "Choose a flight to ask for.");
        if (request.Flights.Any(f => f.Quantity < 1)) return No(DecisionRefusal.Invalid, "A flight is of one piece at least.");
        if (request.Flights.Select(f => f.Line).Distinct().Count() < request.Flights.Count) return No(DecisionRefusal.Invalid, "A flight is in the request twice.");
        DateTime now = at ?? DateTime.UtcNow;
        if (request.On > DateOnly.FromDateTime(now.ToLocalTime())) return No(DecisionRefusal.Invalid, $"{request.On:yyyy-MM-dd} is still to come.");
        if (worklist.Version(request.Day) is not long version || Of(request.Day) is not List<FlightRow> rows) return No(DecisionRefusal.NotPublished, $"No plan of {request.Day:yyyy-MM-dd} is published.");
        if (seen is long s && s != version) return No(DecisionRefusal.Republished, $"The plan of {request.Day:yyyy-MM-dd} was published again since: read it again.");

        Dictionary<PlanLineKey, FlightRow> known = rows.ToDictionary(r => new PlanLineKey(request.Day, r.Flight.ITEMNUM, r.Flight.Warehouse, r.Flight.VendorCode, r.Flight.TransportMode));
        foreach (AskedFlight f in request.Flights)
        {
            if (!known.TryGetValue(f.Line, out FlightRow? row)) return No(DecisionRefusal.NoSuchLine, NoFlight(f.Line));
            // A question would hide that the flight is ordered.
            if (request.State == Asked && row.State == Approved)
                return No(DecisionRefusal.Invalid, $"{f.Line.ITEMNUM} is approved already: record that it was declined to take it back, or approved at another quantity.");
        }
        if (Approvers().FirstOrDefault(a => a.Id == request.ApproverId) is not Approver approver) return No(DecisionRefusal.Invalid, "Say who was asked: an approver who is not retired.");
        long together = request.Flights.Sum(f => known[f.Line].Flight.Amount(f.Quantity));
        if (together > approver.AmountLimit)
            return No(DecisionRefusal.Invalid, string.Create(CultureInfo.InvariantCulture, $"{approver.Name} may approve up to {approver.AmountLimit:#,0} yen, and this is {together:#,0}: ask someone who may."));
        string? note = string.IsNullOrWhiteSpace(request.Note) ? null : request.Note.Trim();

        List<FlightAnswer> answers = [];
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        using (SqliteCommand next = connection.CreateCommand())
        {
            next.Transaction = transaction;
            next.CommandText = "SELECT coalesce(max(id), 0) + 1 FROM flight_answer";
            long batch = (long)next.ExecuteScalar()!;
            foreach (AskedFlight f in request.Flights) answers.Add(Insert(connection, transaction, request, f, known[f.Line].Flight, approver, batch, together, note, version, by, now));
        }
        transaction.Commit();
        return (answers, null, null);
    }

    private static FlightAnswer Insert(
        SqliteConnection connection, SqliteTransaction transaction, BatchRequest request, AskedFlight asked, BlockedFlight flight, Approver approver, long batch, long together,
        string? note, long version, string by, DateTime now)
    {
        PlanLineKey line = asked.Line;
        long amount = flight.Amount(asked.Quantity);
        long? decision = null;
        if (request.State != Asked)
        {
            long quantity = request.State == Approved ? asked.Quantity : 0;
            string said = $"flight {request.State} by {approver.Name}{(note == null ? "" : ": " + note)}";
            decision = DecisionStore.Insert(
                connection, transaction, new(line, quantity, quantity == flight.OrderQty ? null : ReasonCodes.Other, said), version, flight.OrderQty, by, now).DecisionId;
        }
        using SqliteCommand insert = connection.CreateCommand();
        insert.Transaction = transaction;
        insert.CommandText = """
            INSERT INTO flight_answer (plan_date, ITEMNUM, Warehouse, VendorCode, TransportMode, snapshot_id, state, quantity, amount, approver_id, approver_name, approver_email,
                                       approver_title, approver_limit, answered_on, note, decision_id, recorded_by, recorded_at, batch_id, batch_amount)
            VALUES ($day, $item, $warehouse, $vendor, $mode, $snapshot, $state, $quantity, $amount, $approver, $name, $email, $title, $limit, $on, $note, $decision, $by, $at, $batch, $together)
            RETURNING id
            """;
        foreach (var (name, value) in new (string, object?)[]
            {
                ("$day", line.PlanDate.ToString(DateFormat, CultureInfo.InvariantCulture)), ("$item", line.ITEMNUM), ("$warehouse", line.Warehouse), ("$vendor", line.VendorCode),
                ("$mode", line.TransportMode), ("$snapshot", version), ("$state", request.State), ("$quantity", asked.Quantity), ("$amount", amount), ("$approver", approver.Id),
                ("$name", approver.Name), ("$email", approver.Email), ("$title", approver.Title), ("$limit", approver.AmountLimit),
                ("$on", request.On.ToString(DateFormat, CultureInfo.InvariantCulture)), ("$note", note), ("$decision", decision), ("$by", by),
                ("$at", now.ToString(TimeFormat, CultureInfo.InvariantCulture)), ("$batch", batch), ("$together", together),
            })
            insert.Parameters.AddWithValue(name, value ?? DBNull.Value);
        long id = (long)insert.ExecuteScalar()!;
        return new(id, line, version, request.State, asked.Quantity, amount, approver.Id, approver.Name, approver.Email, approver.Title, request.On, note, decision, by, now);
    }

    /// <summary>Records that a flight is not worth asking for, and why: it is decided at none, with nobody asked.</summary>
    public (LineDecision? Decision, DecisionRefusal? Refusal, string? Message) Drop(PlanLineKey line, string reason, string? note, long? seen, string by)
    {
        (BlockedFlight? flight, long version, DecisionRefusal? refusal, string? message) = Find(line, seen);
        if (flight == null) return (null, refusal, message);
        DecisionRequest request = new(line, 0, reason, note);
        return decisions.Check(request, flight.OrderQty) is string broken ? (null, DecisionRefusal.Invalid, broken)
            : (decisions.Record(request, version, flight.OrderQty, by), null, null);
    }

    private (BlockedFlight? Flight, long Version, DecisionRefusal? Refusal, string? Message) Find(PlanLineKey key, long? seen)
    {
        if (worklist.Version(key.PlanDate) is not long version) return (null, 0, DecisionRefusal.NotPublished, $"No plan of {key.PlanDate:yyyy-MM-dd} is published.");
        if (seen is long s && s != version) return (null, version, DecisionRefusal.Republished, $"The plan of {key.PlanDate:yyyy-MM-dd} was published again since: read it again.");
        using DataFrame? flights = worklist.Flights(key.PlanDate);
        BlockedFlight? flight = flights?.AsQueryable<BlockedFlight>()
            .Where(f => f.ITEMNUM == key.ITEMNUM && f.Warehouse == key.Warehouse && f.VendorCode == key.VendorCode && f.TransportMode == key.TransportMode).ToList().FirstOrDefault();
        return flight != null ? (flight, version, null, null)
            : (null, version, DecisionRefusal.NoSuchLine, NoFlight(key));
    }

    private static string NoFlight(PlanLineKey key) =>
        $"The plan of {key.PlanDate:yyyy-MM-dd} has no blocked flight {key.ITEMNUM} {key.Warehouse} {key.VendorCode} {key.TransportMode}.";

    private static DateTime Time(string text) => DateTime.SpecifyKind(DateTime.ParseExact(text, TimeFormat, CultureInfo.InvariantCulture), DateTimeKind.Utc);
}
