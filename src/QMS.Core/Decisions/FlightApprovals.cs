using System.Globalization;
using Microsoft.Data.Sqlite;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Fcl;

namespace QMS.Core.Decisions;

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
    public const string Open = Approval.Open, Asked = Approval.Asked, Approved = Approval.Approved, Declined = Approval.Declined, Dropped = "dropped";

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

    /// <summary>The day's flights that need an approval, those not asked for first, the most pieces it is sooner for before; null where it is not published.</summary>
    public (long Version, List<FlightCase> Cases)? Cases(DateOnly day)
    {
        if (worklist.Version(day) is not long version || Of(day) is not List<FlightRow> rows) return null;
        if (rows.Count == 0) return (version, []);
        using DataFrame? pegs = worklist.Pegs(day);
        string[] items = [.. rows.Select(r => r.Flight.ITEMNUM).Distinct()];
        ILookup<(string, string), Peg> byItem = (pegs == null ? [] : pegs.AsQueryable<Peg>().Where(p => items.Contains(p.ITEMNUM) && p.DemandKind != "").ToList()).ToLookup(p => (p.ITEMNUM, p.Warehouse));
        return (version,
        [
            .. rows.Select(r => new FlightCase(r, Waiting.Of(byItem[(r.Flight.ITEMNUM, r.Flight.Warehouse)], r.Flight.ArrivalDate, r.Flight.OrderQty)))
                .OrderBy(c => c.Row.State == Open ? 0 : c.Row.State == Asked ? 1 : 2).ThenByDescending(c => c.Waiting.Helped),
        ]);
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
        using SqliteCommand command = connection.Command("""
            SELECT id, ITEMNUM, Warehouse, VendorCode, TransportMode, snapshot_id, state, quantity, amount, approver_id, approver_name, approver_email, approver_title,
                   answered_on, note, decision_id, recorded_by, recorded_at
            FROM flight_answer WHERE plan_date = $day ORDER BY id
            """, ("$day", PlannersSql.Text(day)));
        return command.Rows(r => new FlightAnswer(
                r.GetInt64(0), new(day, r.GetString(1), r.GetString(2), r.GetString(3), r.GetString(4)), r.GetInt64(5), r.GetString(6), r.GetInt64(7), r.GetInt64(8), r.GetInt64(9),
                r.GetString(10), r.GetString(11), r.GetString(12), PlannersSql.Date(r.GetString(13)), r.TextOrNull(14),
                r.LongOrNull(15), r.GetString(16), PlannersSql.Time(r.GetString(17))));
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
        DateTime now = at ?? DateTime.UtcNow;
        if (Approval.Broken(request.State, request.On, now) is string broken) return No(DecisionRefusal.Invalid, broken);
        if (request.Flights.Count == 0) return No(DecisionRefusal.Invalid, "Select at least one item.");
        if (request.Flights.Any(f => f.Quantity < 1)) return No(DecisionRefusal.Invalid, "The quantity must be at least 1.");
        if (request.Flights.Select(f => f.Line).Distinct().Count() < request.Flights.Count) return No(DecisionRefusal.Invalid, "The request contains duplicate items.");
        if (worklist.Version(request.Day) is not long version || Of(request.Day) is not List<FlightRow> rows) return No(DecisionRefusal.NotPublished, $"No published plan exists for {request.Day:yyyy-MM-dd}.");
        if (seen is long s && s != version) return No(DecisionRefusal.Republished, $"The plan of {request.Day:yyyy-MM-dd} has been republished. Reload it and try again.");

        Dictionary<PlanLineKey, FlightRow> known = rows.ToDictionary(r => new PlanLineKey(request.Day, r.Flight.ITEMNUM, r.Flight.Warehouse, r.Flight.VendorCode, r.Flight.TransportMode));
        foreach (AskedFlight f in request.Flights)
        {
            if (!known.TryGetValue(f.Line, out FlightRow? row)) return No(DecisionRefusal.NoSuchLine, NoFlight(f.Line));
            // A question would hide that the flight is ordered.
            if (request.State == Asked && row.State == Approved)
                return No(DecisionRefusal.Invalid, $"{f.Line.ITEMNUM} is already approved. To revoke the approval, record it as declined, or approve a different quantity.");
        }
        if (new Approvers(decisions.Path).OfFlights().FirstOrDefault(a => a.Id == request.ApproverId) is not Approver approver) return No(DecisionRefusal.Invalid, "Select an active approver with air freight authority.");
        // Who asked last, whatever was answered since: the flight is theirs to want, not to approve.
        ILookup<PlanLineKey, FlightAnswer> asked = Answers(request.Day).Where(a => a.State == Asked).ToLookup(a => a.Line);
        if (request.Flights.Select(f => Approval.Own(request.State, approver, asked[f.Line].LastOrDefault()?.RecordedBy, $"requested {f.Line.ITEMNUM}")).FirstOrDefault(no => no != null) is string own)
            return No(DecisionRefusal.Invalid, own);
        long together = request.Flights.Sum(f => known[f.Line].Flight.Amount(f.Quantity));
        if (together > approver.AmountLimit)
            return No(DecisionRefusal.Invalid, string.Create(CultureInfo.InvariantCulture, $"{approver.Name} is authorized up to {approver.AmountLimit:#,0} yen. The request totals {together:#,0} yen."));
        string? note = string.IsNullOrWhiteSpace(request.Note) ? null : request.Note.Trim();

        List<FlightAnswer> answers = [];
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        using (SqliteCommand next = connection.Command("SELECT coalesce(max(id), 0) + 1 FROM flight_answer"))
        {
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
            string said = $"air freight {request.State} by {approver.Name}{(note == null ? "" : ": " + note)}";
            decision = DecisionStore.Insert(
                connection, transaction, new(line, quantity, quantity == flight.OrderQty ? null : ReasonCodes.Other, said), version, flight.OrderQty, by, now).DecisionId;
        }
        using SqliteCommand insert = connection.Command("""
            INSERT INTO flight_answer (plan_date, ITEMNUM, Warehouse, VendorCode, TransportMode, snapshot_id, state, quantity, amount, approver_id, approver_name, approver_email,
                                       approver_title, approver_limit, answered_on, note, decision_id, recorded_by, recorded_at, batch_id, batch_amount)
            VALUES ($day, $item, $warehouse, $vendor, $mode, $snapshot, $state, $quantity, $amount, $approver, $name, $email, $title, $limit, $on, $note, $decision, $by, $at, $batch, $together)
            RETURNING id
            """,
            ("$day", PlannersSql.Text(line.PlanDate)), ("$item", line.ITEMNUM), ("$warehouse", line.Warehouse), ("$vendor", line.VendorCode),
            ("$mode", line.TransportMode), ("$snapshot", version), ("$state", request.State), ("$quantity", asked.Quantity), ("$amount", amount), ("$approver", approver.Id),
            ("$name", approver.Name), ("$email", approver.Email), ("$title", approver.Title), ("$limit", approver.AmountLimit),
            ("$on", PlannersSql.Text(request.On)), ("$note", note), ("$decision", decision), ("$by", by),
            ("$at", PlannersSql.Text(now)), ("$batch", batch), ("$together", together));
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
        if (worklist.Version(key.PlanDate) is not long version) return (null, 0, DecisionRefusal.NotPublished, $"No published plan exists for {key.PlanDate:yyyy-MM-dd}.");
        if (seen is long s && s != version) return (null, version, DecisionRefusal.Republished, $"The plan of {key.PlanDate:yyyy-MM-dd} has been republished. Reload it and try again.");
        using DataFrame? flights = worklist.Flights(key.PlanDate);
        BlockedFlight? flight = flights?.AsQueryable<BlockedFlight>()
            .Where(f => f.ITEMNUM == key.ITEMNUM && f.Warehouse == key.Warehouse && f.VendorCode == key.VendorCode && f.TransportMode == key.TransportMode).ToList().FirstOrDefault();
        return flight != null ? (flight, version, null, null)
            : (null, version, DecisionRefusal.NoSuchLine, NoFlight(key));
    }

    private static string NoFlight(PlanLineKey key) =>
        $"The plan of {key.PlanDate:yyyy-MM-dd} contains no air shipment requiring approval for {key.ITEMNUM} {key.Warehouse} {key.VendorCode} {key.TransportMode}.";
}
