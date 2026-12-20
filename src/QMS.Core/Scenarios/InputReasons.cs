using Microsoft.Data.Sqlite;
using QMS.Core.Decisions;

namespace QMS.Core.Scenarios;

/// <summary>What was changed of a list of reasons (<paramref name="Use"/>), and by whom.</summary>
public sealed record ReasonEvent(string Use, string What, string By, DateTime At);

/// <summary>
/// The reasons a planner chooses from for what they enter, as the planners' file keeps them (table <c>input_reason</c>), a
/// list for each use (<see cref="Uses"/>). Only one that needs a note (Other) has to be written out; of the rest the plan
/// shows the label. A reason is retired, never deleted: what gave it keeps it.
/// </summary>
public sealed class InputReasons(string path)
{
    /// <summary>What a reason is for: prepare days, transport days, a cell of the master data, a route priority, a forecast of the planner's own, ending an override early, withdrawing a change asked of the ERP, leaving an item out of planning.</summary>
    public const string Prepare = "prepare", Transport = "transport", Master = "master", Priority = "priority", Forecast = "forecast", End = "end", Withdraw = "withdraw", Inactive = "inactive";

    public static readonly IReadOnlyList<string> Uses = [Prepare, Transport, Master, Priority, Forecast, End, Withdraw, Inactive];

    private readonly OverridesFile _file = new(path);

    /// <summary>
    /// The file's twenty-third migration: the reasons, and the one chosen beside the words the plan shows (the note), of a
    /// scenario's cells and the production overrides. Never edit it: add the next.
    /// </summary>
    public const string Schema = """
        CREATE TABLE input_reason (
            use TEXT NOT NULL CHECK (use GLOB '[a-z]*' AND use NOT GLOB '*[^a-z0-9_]*'),
            code TEXT NOT NULL CHECK (code GLOB '[a-z]*' AND code NOT GLOB '*[^a-z0-9_]*'),
            label TEXT NOT NULL CHECK (trim(label) <> ''),
            needs_note INTEGER NOT NULL DEFAULT 0 CHECK (needs_note IN (0, 1)),
            sort INTEGER NOT NULL,
            retired_at TEXT,
            PRIMARY KEY (use, code)
        ) STRICT;
        INSERT INTO input_reason (use, code, label, needs_note, sort) VALUES
            ('prepare', 'slower_service', 'The vendor has become slower', 0, 10),
            ('prepare', 'material', 'The vendor waits for material', 0, 20),
            ('prepare', 'capacity', 'The vendor has no capacity', 0, 30),
            ('prepare', 'agreed', 'Days agreed with the vendor', 0, 40),
            ('prepare', 'shutdown', 'A holiday or shutdown at the vendor', 0, 50),
            ('prepare', 'other', 'Other', 1, 90),
            ('transport', 'port', 'Port congestion or a strike', 0, 10),
            ('transport', 'carrier', 'The carrier changed its schedule or route', 0, 20),
            ('transport', 'customs', 'Customs takes longer', 0, 30),
            ('transport', 'season', 'Peak season or holidays', 0, 40),
            ('transport', 'little_history', 'Too few shipments to measure', 0, 50),
            ('transport', 'other', 'Other', 1, 90),
            ('master', 'erp_wrong', 'The ERP has it wrong', 0, 10),
            ('master', 'terms', 'New terms with the vendor', 0, 20),
            ('master', 'stock_policy', 'More or less stock wanted', 0, 30),
            ('master', 'trial', 'Only to see what it would do', 0, 40),
            ('master', 'other', 'Other', 1, 90),
            ('end', 'back_to_normal', 'Back to normal', 0, 10),
            ('end', 'measured', 'The measured days have caught up', 0, 20),
            ('end', 'replaced', 'Replaced by another', 0, 30),
            ('end', 'mistake', 'Entered by mistake', 0, 40),
            ('end', 'other', 'Other', 1, 90);
        CREATE TRIGGER input_reason_no_delete BEFORE DELETE ON input_reason BEGIN SELECT RAISE(ABORT, 'a reason is retired, not deleted'); END;
        CREATE TRIGGER input_reason_same_code BEFORE UPDATE OF use, code ON input_reason BEGIN SELECT RAISE(ABORT, 'a reason keeps its code'); END;
        ALTER TABLE scenario_overlay ADD COLUMN reason_code TEXT;
        ALTER TABLE production_override ADD COLUMN reason_code TEXT;
        ALTER TABLE production_override ADD COLUMN end_reason_code TEXT;
        """;

    /// <summary>The twenty-fourth migration: the reasons of route priorities and of changes withdrawn, kept with them. Never edit it: add the next.</summary>
    public const string MoreSchema = """
        INSERT INTO input_reason (use, code, label, needs_note, sort) VALUES
            ('priority', 'cheaper', 'Cheaper than the route the plan takes', 0, 10),
            ('priority', 'faster', 'Faster than the route the plan takes', 0, 20),
            ('priority', 'agreed', 'Volume agreed with the vendor or carrier', 0, 30),
            ('priority', 'capacity', 'No room on the other route', 0, 40),
            ('priority', 'quality', 'Trouble with quality or damage on the other route', 0, 50),
            ('priority', 'other', 'Other', 1, 90),
            ('withdraw', 'erp_keeps', 'The ERP is to keep its value', 0, 10),
            ('withdraw', 'not_needed', 'No longer needed', 0, 20),
            ('withdraw', 'replaced', 'Replaced by another', 0, 30),
            ('withdraw', 'mistake', 'Entered by mistake', 0, 40),
            ('withdraw', 'other', 'Other', 1, 90)
        ON CONFLICT (use, code) DO NOTHING;
        ALTER TABLE scenario_priority ADD COLUMN reason_code TEXT;
        ALTER TABLE production_priority ADD COLUMN reason_code TEXT;
        ALTER TABLE change_request ADD COLUMN withdraw_reason_code TEXT;
        """;

    /// <summary>The thirtieth migration: the reasons to leave an item out, kept with it; and what is changed of the lists, and by whom, from then on. Never edit it: add the next.</summary>
    public const string EventSchema = """
        INSERT INTO input_reason (use, code, label, needs_note, sort) VALUES
            ('inactive', 'direct_shipment', 'Goes straight to the customer, not through the warehouse', 0, 10),
            ('inactive', 'discontinued', 'No longer sold', 0, 20),
            ('inactive', 'not_stocked', 'Bought for an order only, never kept in stock', 0, 30),
            ('inactive', 'not_a_part', 'No goods: a service, a fee or a document', 0, 40),
            ('inactive', 'other', 'Other', 1, 90)
        ON CONFLICT (use, code) DO NOTHING;
        ALTER TABLE inactive_item ADD COLUMN reason_code TEXT;
        CREATE TABLE reason_event (
            id INTEGER PRIMARY KEY,
            use TEXT NOT NULL CHECK (use <> ''),
            what TEXT NOT NULL CHECK (what <> ''),
            done_by TEXT NOT NULL CHECK (done_by <> ''),
            done_at TEXT NOT NULL
        ) STRICT;
        CREATE TRIGGER reason_event_no_update BEFORE UPDATE ON reason_event BEGIN SELECT RAISE(ABORT, 'reason_event is append-only'); END;
        CREATE TRIGGER reason_event_no_delete BEFORE DELETE ON reason_event BEGIN SELECT RAISE(ABORT, 'reason_event is append-only'); END;
        """;

    /// <summary>What was changed of all the lists, the decisions' too, the newest first.</summary>
    public List<ReasonEvent> Events()
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command("SELECT use, what, done_by, done_at FROM reason_event ORDER BY id DESC");
        return command.Rows(r => new ReasonEvent(r.GetString(0), r.GetString(1), r.GetString(2), PlannersSql.Time(r.GetString(3))));
    }

    internal static void Note(SqliteConnection connection, string use, string what, string by) =>
        connection.Run("INSERT INTO reason_event (use, what, done_by, done_at) VALUES ($use, $what, $by, $at)", ("$use", use), ("$what", what), ("$by", by), ("$at", PlannersSql.Now()));

    /// <summary>Notes a reason saved, where that changed something.</summary>
    internal static void NoteSaved(SqliteConnection connection, string use, Reason? before, string code, string label, bool needsNote, long? sort, string by)
    {
        if (before is { RetiredAt: null } && before.Label == label && before.NeedsNote == needsNote && (sort == null || sort == before.Sort)) return;
        Note(connection, use, $"{code} {(before == null ? "added" : before.RetiredAt != null ? "taken back" : "changed")}: {label}{(needsNote ? ", to be written out" : "")}{(sort == null ? "" : $", place {sort}")}", by);
    }

    /// <summary>Every list keeps its Other, with a note: there is always a reason to give, and QMS gives it itself where an approver's answer decides a flight.</summary>
    internal static void KeepOther(string code, bool needsNote = false)
    {
        if (code == ReasonCodes.Other && !needsNote) throw new ArgumentException("Every list keeps Other, to be written out: what no other reason says has to go somewhere.");
    }

    /// <summary>What a cell's reason is chosen from.</summary>
    public static string UseOf(ScenarioOverlay cell) =>
        !Overlays.Overrides(cell) ? Master : cell.Table == Overlays.VendorPrepare ? Prepare : Transport;

    /// <summary>The reasons for <paramref name="use"/>, in the order a planner sees them.</summary>
    public List<Reason> List(string use, bool retired = false)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command($"SELECT code, label, needs_note, sort, retired_at FROM input_reason WHERE use = $use {(retired ? "" : "AND retired_at IS NULL")} ORDER BY code = 'other', sort, code",
            ("$use", Known(use)));
        return command.Rows(r => new Reason(r.GetString(0), r.GetString(1), r.GetInt64(2) == 1, r.GetInt64(3),
                r.IsDBNull(4) ? null : PlannersSql.Time(r.GetString(4))));
    }

    /// <summary>
    /// What the plan shows for a reason chosen: its label, and the note after it where one is given; the note alone for one
    /// that needs it. Without a code, the note as it is.
    /// </summary>
    /// <exception cref="ArgumentException">There is no such reason for the use, it is retired, or its note is missing.</exception>
    public string? Say(string use, string? code, string? note)
    {
        note = string.IsNullOrWhiteSpace(note) ? null : note.Trim();
        if (code == null) return note;
        List<Reason> reasons = List(use);
        Reason reason = reasons.FirstOrDefault(r => r.Code == code)
            ?? throw new ArgumentException($"there is no reason {code} to choose for it: {string.Join(", ", reasons.Select(r => r.Code))}.");
        if (reason.NeedsNote) return note ?? throw new ArgumentException($"{reason.Label}: say what it is.");
        return note == null || note == reason.Label ? reason.Label : $"{reason.Label}: {note}";
    }

    /// <summary>Adds a reason to a use, or gives one its new label, note rule and place (after the others where null); a retired one comes back.</summary>
    /// <exception cref="ArgumentException">The use is unknown, the code is not lower case letters, digits and underscores, or the label is empty.</exception>
    public Reason Save(string by, string use, string code, string label, bool needsNote = false, long? sort = null)
    {
        code = code.Trim();
        if (code.Length == 0 || !char.IsAsciiLetterLower(code[0]) || !code.All(c => char.IsAsciiLetterLower(c) || char.IsAsciiDigit(c) || c == '_'))
            throw new ArgumentException($"A reason's code is lower case letters, digits and _, starting with a letter: not '{code}'.");
        if (string.IsNullOrWhiteSpace(label)) throw new ArgumentException("A reason has a label saying what it means.");
        KeepOther(code, needsNote);
        Reason? before = List(use, retired: true).FirstOrDefault(r => r.Code == code);
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        connection.Run("""
            INSERT INTO input_reason (use, code, label, needs_note, sort)
            VALUES ($use, $code, $label, $needs, coalesce($sort, (SELECT coalesce(max(sort), 0) + 10 FROM input_reason WHERE use = $use)))
            ON CONFLICT (use, code) DO UPDATE SET label = excluded.label, needs_note = excluded.needs_note, sort = coalesce($sort, sort), retired_at = NULL
            """, ("$use", Known(use)), ("$code", code), ("$label", label.Trim()), ("$needs", needsNote ? 1 : 0), ("$sort", sort));
        NoteSaved(connection, use, before, code, label.Trim(), needsNote, sort, by);
        transaction.Commit();
        return List(use).Single(r => r.Code == code);
    }

    /// <summary>Retires a reason: it can no longer be chosen. False where it was retired already.</summary>
    /// <exception cref="ArgumentException">There is no such reason.</exception>
    public bool Retire(string by, string use, string code)
    {
        if (List(use, retired: true).All(r => r.Code != code)) throw new ArgumentException($"There is no reason {code} for {use}.");
        KeepOther(code);
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        if (connection.Run("UPDATE input_reason SET retired_at = $at WHERE use = $use AND code = $code AND retired_at IS NULL",
            ("$at", PlannersSql.Now()), ("$use", use), ("$code", code)) == 0) return false;
        Note(connection, use, $"{code} retired", by);
        transaction.Commit();
        return true;
    }

    private static string Known(string use) => Uses.Contains(use) ? use : throw new ArgumentException($"Reasons are for {string.Join(", ", Uses)}, not '{use}'.");
}
