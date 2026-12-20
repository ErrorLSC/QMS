using System.Globalization;
using Microsoft.Data.Sqlite;
using QMS.Core.Decisions;

namespace QMS.Core.Scenarios;

/// <summary>
/// The reasons a planner chooses from for what they enter, as the planners' file keeps them (table <c>input_reason</c>), a
/// list for each use (<see cref="Uses"/>). Only one that needs a note (Other) has to be written out; of the rest the plan
/// shows the label. A reason is retired, never deleted: what gave it keeps it.
/// </summary>
public sealed class InputReasons(string path)
{
    /// <summary>What a reason is for: prepare days, transport days, a cell of the master data, a route priority, a forecast of the planner's own, ending an override early, withdrawing a change asked of the ERP.</summary>
    public const string Prepare = "prepare", Transport = "transport", Master = "master", Priority = "priority", Forecast = "forecast", End = "end", Withdraw = "withdraw";

    public static readonly IReadOnlyList<string> Uses = [Prepare, Transport, Master, Priority, Forecast, End, Withdraw];

    private const string TimeFormat = "yyyy-MM-dd HH:mm:ss.fff";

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

    /// <summary>What a cell's reason is chosen from.</summary>
    public static string UseOf(ScenarioOverlay cell) =>
        !Overlays.Overrides(cell) ? Master : cell.Table == Overlays.VendorPrepare ? Prepare : Transport;

    /// <summary>The reasons for <paramref name="use"/>, in the order a planner sees them.</summary>
    public List<Reason> List(string use, bool retired = false)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = $"SELECT code, label, needs_note, sort, retired_at FROM input_reason WHERE use = $use {(retired ? "" : "AND retired_at IS NULL")} ORDER BY sort, code";
        command.Parameters.AddWithValue("$use", Known(use));
        using SqliteDataReader r = command.ExecuteReader();
        List<Reason> found = [];
        while (r.Read())
            found.Add(new(r.GetString(0), r.GetString(1), r.GetInt64(2) == 1, r.GetInt64(3),
                r.IsDBNull(4) ? null : DateTime.SpecifyKind(DateTime.ParseExact(r.GetString(4), TimeFormat, CultureInfo.InvariantCulture), DateTimeKind.Utc)));
        return found;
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
    public Reason Save(string use, string code, string label, bool needsNote = false, long? sort = null)
    {
        code = code.Trim();
        if (code.Length == 0 || !char.IsAsciiLetterLower(code[0]) || !code.All(c => char.IsAsciiLetterLower(c) || char.IsAsciiDigit(c) || c == '_'))
            throw new ArgumentException($"A reason's code is lower case letters, digits and _, starting with a letter: not '{code}'.");
        if (string.IsNullOrWhiteSpace(label)) throw new ArgumentException("A reason has a label saying what it means.");
        Run("""
            INSERT INTO input_reason (use, code, label, needs_note, sort)
            VALUES ($use, $code, $label, $needs, coalesce($sort, (SELECT coalesce(max(sort), 0) + 10 FROM input_reason WHERE use = $use)))
            ON CONFLICT (use, code) DO UPDATE SET label = excluded.label, needs_note = excluded.needs_note, sort = coalesce($sort, sort), retired_at = NULL
            """, ("$use", Known(use)), ("$code", code), ("$label", label.Trim()), ("$needs", needsNote ? 1 : 0), ("$sort", sort));
        return List(use).Single(r => r.Code == code);
    }

    /// <summary>Retires a reason: it can no longer be chosen. False where it was retired already.</summary>
    /// <exception cref="ArgumentException">There is no such reason.</exception>
    public bool Retire(string use, string code)
    {
        if (List(use, retired: true).All(r => r.Code != code)) throw new ArgumentException($"There is no reason {code} for {use}.");
        return Run("UPDATE input_reason SET retired_at = $at WHERE use = $use AND code = $code AND retired_at IS NULL",
            ("$at", DateTime.UtcNow.ToString(TimeFormat, CultureInfo.InvariantCulture)), ("$use", use), ("$code", code)) > 0;
    }

    private int Run(string sql, params (string Name, object? Value)[] values)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var (name, value) in values) command.Parameters.AddWithValue(name, value ?? DBNull.Value);
        return command.ExecuteNonQuery();
    }

    private static string Known(string use) => Uses.Contains(use) ? use : throw new ArgumentException($"Reasons are for {string.Join(", ", Uses)}, not '{use}'.");
}
