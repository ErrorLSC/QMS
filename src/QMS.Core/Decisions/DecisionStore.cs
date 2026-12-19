using System.Globalization;
using Microsoft.Data.Sqlite;
using Polars.CSharp;
using static Polars.CSharp.Polars;

namespace QMS.Core.Decisions;

/// <summary>A plan line: a PO line of SMART_MRP_ORDERS (<see cref="Demand.MrpTable.Key"/>) as planned on a day.</summary>
public sealed record PlanLineKey(DateOnly PlanDate, string ITEMNUM, string Warehouse, string VendorCode, string TransportMode);

/// <summary>
/// A planner's decision on a plan line, as asked: the quantity to order (the recommended: approved; 0: rejected) and,
/// where it differs from the recommended, why.
/// </summary>
public sealed record DecisionRequest(PlanLineKey Line, long DecidedQty, string? ReasonCode, string? Note);

/// <summary>
/// A decision as recorded: on the plan version the planner saw (<paramref name="Snapshot"/>, see
/// <see cref="Worklist.Version"/>) and the quantity it recommended then.
/// </summary>
public sealed record LineDecision(
    long DecisionId, DateOnly PlanDate, string ITEMNUM, string Warehouse, string VendorCode, string TransportMode, long Snapshot,
    long RecommendedQty, long DecidedQty, string? ReasonCode, string? Note, string DecidedBy, DateTime DecidedAt);

/// <summary>
/// A reason a planner may give for ordering other than recommended, as the planners' file keeps it (table
/// <c>reason_code</c>): <paramref name="NeedsNote"/> where it says nothing without a note; retired where no new decision
/// may give it (the decisions that gave it keep it).
/// </summary>
public sealed record Reason(string Code, string Label, bool NeedsNote, long Sort, DateTime? RetiredAt);

/// <summary>
/// The reasons the planners' file starts with (migration 3); the list itself is the file's, changed there
/// (<see cref="DecisionStore.SaveReason"/>, <see cref="DecisionStore.RetireReason"/>), not here.
/// </summary>
public static class ReasonCodes
{
    /// <summary>Demand the history does not show: a project, a campaign, a customer's word.</summary>
    public const string KnownDemand = "known_demand";
    /// <summary>The forecast is higher than the planner expects the demand to be.</summary>
    public const string ForecastTooHigh = "forecast_too_high";
    /// <summary>The vendor's terms: a pack, a minimum, a discount for more.</summary>
    public const string VendorTerms = "vendor_terms";
    /// <summary>Ordered with another line or another week's order.</summary>
    public const string CombineOrders = "combine_orders";
    /// <summary>Budget or stock-value limits.</summary>
    public const string Budget = "budget";
    /// <summary>Master data is wrong (to be corrected in the system of record, not here).</summary>
    public const string MasterDataWrong = "master_data_wrong";
    /// <summary>Only what is due: the stock that would fill the box is not wanted (migration 11).</summary>
    public const string DueOnly = "due_only";
    /// <summary>Anything else: a note says what.</summary>
    public const string Other = "other";
}

/// <summary>
/// The planners' decisions on plan lines, in a SQLite file of their own (the warehouse's is only read): appended, never
/// changed or deleted, so the table is its own audit trail; a line's current decision is its latest. The schema grows by
/// migrations numbered by <c>PRAGMA user_version</c>.
/// </summary>
/// <remarks>
/// Rows are typed by a STRICT table, and the rules a decision keeps (a reason where the quantity differs, one of the
/// file's reasons and not retired, a note where the reason needs one, nothing negative) are the file's own: CHECKs, a
/// foreign key and a trigger, so that whatever writes to the file keeps them. Dates are ISO
/// text (<c>yyyy-MM-dd</c>, times in UTC <c>yyyy-MM-dd HH:mm:ss.fff</c>).
/// </remarks>
public sealed class DecisionStore
{
    public const string Table = "line_decision", Current = "current_decision";

    private const string DateFormat = "yyyy-MM-dd", TimeFormat = "yyyy-MM-dd HH:mm:ss.fff";

    /// <summary>The decisions' part of the file's schema: its first migration (<see cref="OverridesFile.Migrations"/>), as shipped: never edit it.</summary>
    public static readonly string Schema = $"""
        CREATE TABLE {Table} (
            id INTEGER PRIMARY KEY,
            plan_date TEXT NOT NULL CHECK (plan_date GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            ITEMNUM TEXT NOT NULL, Warehouse TEXT NOT NULL, VendorCode TEXT NOT NULL, TransportMode TEXT NOT NULL,
            snapshot_id INTEGER NOT NULL,
            recommended_qty INTEGER NOT NULL CHECK (recommended_qty >= 0),
            decided_qty INTEGER NOT NULL CHECK (decided_qty >= 0),
            reason_code TEXT CHECK (reason_code IN ('known_demand', 'forecast_too_high', 'vendor_terms', 'combine_orders', 'budget', 'master_data_wrong', 'other')),
            note TEXT,
            decided_by TEXT NOT NULL CHECK (decided_by <> ''),
            decided_at TEXT NOT NULL,
            CHECK (decided_qty = recommended_qty OR reason_code IS NOT NULL),
            CHECK (reason_code IS NOT 'other' OR trim(coalesce(note, '')) <> '')
        ) STRICT;
        CREATE INDEX {Table}_line ON {Table} (plan_date, ITEMNUM, Warehouse, VendorCode, TransportMode, id);
        CREATE TRIGGER {Table}_no_update BEFORE UPDATE ON {Table} BEGIN SELECT RAISE(ABORT, '{Table} is append-only'); END;
        CREATE TRIGGER {Table}_no_delete BEFORE DELETE ON {Table} BEGIN SELECT RAISE(ABORT, '{Table} is append-only'); END;
        CREATE VIEW {Current} AS
            SELECT * FROM {Table} d
            WHERE d.id = (SELECT max(e.id) FROM {Table} e
                          WHERE e.plan_date = d.plan_date AND e.ITEMNUM = d.ITEMNUM AND e.Warehouse = d.Warehouse
                            AND e.VendorCode = d.VendorCode AND e.TransportMode = d.TransportMode);
        """;

    /// <summary>
    /// The third migration: the reasons become the file's own table (<see cref="Reason"/>), seeded with the seven of
    /// migration 1; <c>line_decision</c> is built again with a foreign key to it in place of the fixed list, its rows kept,
    /// and a trigger refuses a retired reason or a missing note on every new decision.
    /// </summary>
    public const string ReasonSchema = """
        CREATE TABLE reason_code (
            code TEXT PRIMARY KEY CHECK (code GLOB '[a-z]*' AND code NOT GLOB '*[^a-z0-9_]*'),
            label TEXT NOT NULL CHECK (trim(label) <> ''),
            needs_note INTEGER NOT NULL DEFAULT 0 CHECK (needs_note IN (0, 1)),
            sort INTEGER NOT NULL,
            retired_at TEXT
        ) STRICT;
        INSERT INTO reason_code (code, label, needs_note, sort) VALUES
            ('known_demand', 'Demand the history does not show: a project, a campaign, a customer''s word', 0, 10),
            ('forecast_too_high', 'The forecast is higher than the demand expected', 0, 20),
            ('vendor_terms', 'The vendor''s terms: a pack, a minimum, a discount for more', 0, 30),
            ('combine_orders', 'Ordered with another line or another week''s order', 0, 40),
            ('budget', 'Budget or stock-value limits', 0, 50),
            ('master_data_wrong', 'Master data is wrong (to be corrected in the system of record)', 0, 60),
            ('other', 'Anything else: the note says what', 1, 90);
        CREATE TRIGGER reason_code_no_delete BEFORE DELETE ON reason_code BEGIN SELECT RAISE(ABORT, 'a reason is retired, not deleted'); END;
        CREATE TRIGGER reason_code_same_code BEFORE UPDATE OF code ON reason_code BEGIN SELECT RAISE(ABORT, 'a reason keeps its code'); END;

        DROP VIEW current_decision;
        CREATE TABLE line_decision_3 (
            id INTEGER PRIMARY KEY,
            plan_date TEXT NOT NULL CHECK (plan_date GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            ITEMNUM TEXT NOT NULL, Warehouse TEXT NOT NULL, VendorCode TEXT NOT NULL, TransportMode TEXT NOT NULL,
            snapshot_id INTEGER NOT NULL,
            recommended_qty INTEGER NOT NULL CHECK (recommended_qty >= 0),
            decided_qty INTEGER NOT NULL CHECK (decided_qty >= 0),
            reason_code TEXT REFERENCES reason_code (code),
            note TEXT,
            decided_by TEXT NOT NULL CHECK (decided_by <> ''),
            decided_at TEXT NOT NULL,
            CHECK (decided_qty = recommended_qty OR reason_code IS NOT NULL)
        ) STRICT;
        INSERT INTO line_decision_3 SELECT * FROM line_decision;
        DROP TABLE line_decision;
        ALTER TABLE line_decision_3 RENAME TO line_decision;
        CREATE INDEX line_decision_line ON line_decision (plan_date, ITEMNUM, Warehouse, VendorCode, TransportMode, id);
        CREATE TRIGGER line_decision_no_update BEFORE UPDATE ON line_decision BEGIN SELECT RAISE(ABORT, 'line_decision is append-only'); END;
        CREATE TRIGGER line_decision_no_delete BEFORE DELETE ON line_decision BEGIN SELECT RAISE(ABORT, 'line_decision is append-only'); END;
        CREATE TRIGGER line_decision_reason BEFORE INSERT ON line_decision WHEN NEW.reason_code IS NOT NULL BEGIN
            SELECT RAISE(ABORT, 'the reason is retired')
            WHERE (SELECT retired_at FROM reason_code WHERE code = NEW.reason_code) IS NOT NULL;
            SELECT RAISE(ABORT, 'the reason needs a note')
            WHERE (SELECT needs_note FROM reason_code WHERE code = NEW.reason_code) = 1 AND trim(coalesce(NEW.note, '')) = '';
        END;
        CREATE VIEW current_decision AS
            SELECT * FROM line_decision d
            WHERE d.id = (SELECT max(e.id) FROM line_decision e
                          WHERE e.plan_date = d.plan_date AND e.ITEMNUM = d.ITEMNUM AND e.Warehouse = d.Warehouse
                            AND e.VendorCode = d.VendorCode AND e.TransportMode = d.TransportMode);
        """;

    /// <summary>The eleventh migration: a reason to leave out what a consolidated line brings early; a file that has its own of that code keeps it.</summary>
    public const string DueOnlySchema = """
        INSERT INTO reason_code (code, label, needs_note, sort) VALUES ('due_only', 'Only what is due: the freight saved is not worth the stock brought early', 0, 45)
        ON CONFLICT (code) DO NOTHING;
        """;

    /// <summary>The schema version this code writes.</summary>
    public static int Version => OverridesFile.Version;

    private readonly OverridesFile _file;

    public string Path => _file.Path;

    /// <summary>Opens the file, made if it is not there, and brings its schema up to <see cref="Version"/>.</summary>
    /// <exception cref="InvalidOperationException">The file was written by a newer QMS.</exception>
    public DecisionStore(string path) => _file = new OverridesFile(path);

    private SqliteConnection Open() => _file.Open();

    /// <summary>
    /// Records a decision on a line of the plan version <paramref name="snapshot"/>, which recommended
    /// <paramref name="recommendedQty"/>; decided by <paramref name="decidedBy"/> now.
    /// </summary>
    /// <returns>The decision as recorded.</returns>
    /// <exception cref="ArgumentException">The decision breaks a rule (see <see cref="Check"/>).</exception>
    public LineDecision Record(DecisionRequest request, long snapshot, long recommendedQty, string decidedBy, DateTime? at = null) =>
        Record([(request, recommendedQty)], snapshot, decidedBy, at)[0];

    /// <summary>Records several decisions on one plan version as <see cref="Record(DecisionRequest, long, long, string, DateTime?)"/> does, all of them or none.</summary>
    public List<LineDecision> Record(IReadOnlyList<(DecisionRequest Request, long RecommendedQty)> made, long snapshot, string decidedBy, DateTime? at = null)
    {
        if (string.IsNullOrWhiteSpace(decidedBy)) throw new ArgumentException("A decision is made by someone.", nameof(decidedBy));
        foreach (var (request, recommended) in made)
            if (Check(request, recommended) is string broken) throw new ArgumentException(broken, nameof(made));
        DateTime decidedAt = DateTime.SpecifyKind(TrimToMilliseconds(at ?? DateTime.UtcNow), DateTimeKind.Utc);

        List<LineDecision> recorded = [];
        using SqliteConnection connection = Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        foreach (var (request, recommendedQty) in made) recorded.Add(Insert(connection, transaction, request, snapshot, recommendedQty, decidedBy, decidedAt));
        transaction.Commit();
        return recorded;
    }

    /// <summary>Writes a decision in a transaction of its caller's, who has checked it: the file still holds the rules.</summary>
    internal static LineDecision Insert(
        SqliteConnection connection, SqliteTransaction transaction, DecisionRequest request, long snapshot, long recommendedQty, string decidedBy, DateTime at)
    {
        DateTime decidedAt = DateTime.SpecifyKind(TrimToMilliseconds(at), DateTimeKind.Utc);
        string? note = string.IsNullOrWhiteSpace(request.Note) ? null : request.Note.Trim();
        using SqliteCommand command = connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = $"""
            INSERT INTO {Table} (plan_date, ITEMNUM, Warehouse, VendorCode, TransportMode, snapshot_id, recommended_qty, decided_qty,
                                 reason_code, note, decided_by, decided_at)
            VALUES ($day, $item, $warehouse, $vendor, $mode, $snapshot, $recommended, $decided, $reason, $note, $by, $at)
            RETURNING id
            """;
        PlanLineKey line = request.Line;
        command.Parameters.AddWithValue("$day", line.PlanDate.ToString(DateFormat, CultureInfo.InvariantCulture));
        command.Parameters.AddWithValue("$item", line.ITEMNUM);
        command.Parameters.AddWithValue("$warehouse", line.Warehouse);
        command.Parameters.AddWithValue("$vendor", line.VendorCode);
        command.Parameters.AddWithValue("$mode", line.TransportMode);
        command.Parameters.AddWithValue("$snapshot", snapshot);
        command.Parameters.AddWithValue("$recommended", recommendedQty);
        command.Parameters.AddWithValue("$decided", request.DecidedQty);
        command.Parameters.AddWithValue("$reason", (object?)request.ReasonCode ?? DBNull.Value);
        command.Parameters.AddWithValue("$note", (object?)note ?? DBNull.Value);
        command.Parameters.AddWithValue("$by", decidedBy);
        command.Parameters.AddWithValue("$at", decidedAt.ToString(TimeFormat, CultureInfo.InvariantCulture));
        long id = (long)command.ExecuteScalar()!;
        return new(id, line.PlanDate, line.ITEMNUM, line.Warehouse, line.VendorCode, line.TransportMode, snapshot,
            recommendedQty, request.DecidedQty, request.ReasonCode, note, decidedBy, decidedAt);
    }

    private static DateTime TrimToMilliseconds(DateTime t) => new(t.Ticks - t.Ticks % TimeSpan.TicksPerMillisecond, t.Kind);

    /// <summary>
    /// What is wrong with a decision, or null: the quantity is not negative, a quantity other than the recommended has a
    /// reason, the reason is one of the file's (<see cref="Reasons"/>) and not retired, and one that needs a note has it.
    /// The file holds the same rules.
    /// </summary>
    public string? Check(DecisionRequest request, long recommendedQty)
    {
        if (request.DecidedQty < 0) return $"The quantity decided is {request.DecidedQty}: none is 0 (rejected), not less.";
        if (request.DecidedQty != recommendedQty && request.ReasonCode == null)
            return $"{request.DecidedQty} is not the {recommendedQty} recommended: say why (reasonCode).";
        if (request.ReasonCode is not string code) return null;
        List<Reason> reasons = Reasons(retired: true);
        if (reasons.FirstOrDefault(r => r.Code == code) is not Reason reason)
            return $"There is no reason {code}: {string.Join(", ", reasons.Where(r => r.RetiredAt == null).Select(r => r.Code))}.";
        if (reason.RetiredAt != null) return $"The reason {code} is retired: {string.Join(", ", reasons.Where(r => r.RetiredAt == null).Select(r => r.Code))}.";
        if (reason.NeedsNote && string.IsNullOrWhiteSpace(request.Note)) return $"The reason {code} needs a note saying what it is.";
        return null;
    }

    /// <summary>The file's reasons in their order; the retired too with <paramref name="retired"/>.</summary>
    public List<Reason> Reasons(bool retired = false)
    {
        using SqliteConnection connection = Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = $"SELECT code, label, needs_note, sort, retired_at FROM reason_code {(retired ? "" : "WHERE retired_at IS NULL")} ORDER BY sort, code";
        using SqliteDataReader r = command.ExecuteReader();
        List<Reason> found = [];
        while (r.Read())
            found.Add(new(r.GetString(0), r.GetString(1), r.GetInt64(2) == 1, r.GetInt64(3),
                r.IsDBNull(4) ? null : DateTime.SpecifyKind(DateTime.ParseExact(r.GetString(4), TimeFormat, CultureInfo.InvariantCulture), DateTimeKind.Utc)));
        return found;
    }

    /// <summary>
    /// Adds a reason, or gives one its new label, note rule and place (<paramref name="sort"/>: after the others where
    /// null); a retired one comes back. Its code never changes: the decisions that gave it keep it.
    /// </summary>
    /// <exception cref="ArgumentException">The code is not lower case letters, digits and underscores, or the label is empty.</exception>
    public Reason SaveReason(string code, string label, bool needsNote = false, long? sort = null)
    {
        code = code.Trim();
        if (code.Length == 0 || !char.IsAsciiLetterLower(code[0]) || !code.All(c => char.IsAsciiLetterLower(c) || char.IsAsciiDigit(c) || c == '_'))
            throw new ArgumentException($"A reason's code is lower case letters, digits and _, starting with a letter: not '{code}'.", nameof(code));
        if (string.IsNullOrWhiteSpace(label)) throw new ArgumentException("A reason has a label saying what it means.", nameof(label));
        using SqliteConnection connection = Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = """
            INSERT INTO reason_code (code, label, needs_note, sort) VALUES ($code, $label, $note, coalesce($sort, (SELECT coalesce(max(sort), 0) + 10 FROM reason_code)))
            ON CONFLICT (code) DO UPDATE SET label = excluded.label, needs_note = excluded.needs_note, sort = coalesce($sort, sort), retired_at = NULL
            """;
        command.Parameters.AddWithValue("$code", code);
        command.Parameters.AddWithValue("$label", label.Trim());
        command.Parameters.AddWithValue("$note", needsNote ? 1 : 0);
        command.Parameters.AddWithValue("$sort", (object?)sort ?? DBNull.Value);
        command.ExecuteNonQuery();
        return Reasons(retired: true).Single(r => r.Code == code);
    }

    /// <summary>Retires a reason: no new decision gives it; those that did keep it. False where it was retired already.</summary>
    /// <exception cref="ArgumentException">There is no such reason.</exception>
    public bool RetireReason(string code)
    {
        using SqliteConnection connection = Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = "UPDATE reason_code SET retired_at = $at WHERE code = $code AND retired_at IS NULL";
        command.Parameters.AddWithValue("$code", code.Trim());
        command.Parameters.AddWithValue("$at", DateTime.UtcNow.ToString(TimeFormat, CultureInfo.InvariantCulture));
        if (command.ExecuteNonQuery() == 1) return true;
        if (Reasons(retired: true).Any(r => r.Code == code.Trim())) return false;
        throw new ArgumentException($"There is no reason {code}.", nameof(code));
    }

    /// <summary>The current decision on each line of <paramref name="day"/>'s plan (all its decisions with <paramref name="history"/>), in the order made.</summary>
    public DataFrame Decisions(DateOnly day, bool history = false) => Read(history ? Table : Current, day);

    /// <summary>The id of the newest decision on <paramref name="day"/>'s plan; 0 where there is none.</summary>
    public long Latest(DateOnly day)
    {
        using SqliteConnection connection = Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = $"SELECT coalesce(max(id), 0) FROM {Table} WHERE plan_date = $day";
        command.Parameters.AddWithValue("$day", day.ToString(DateFormat, CultureInfo.InvariantCulture));
        return (long)command.ExecuteScalar()!;
    }

    /// <summary>
    /// The rows of the table or view for a day, as <see cref="LineDecision"/>'s columns and types. SQLite types values,
    /// and the provider reports a column's type from what it holds; the STRICT table
    /// keeps every value of its column's type, so they agree. Polars casts them after, which also types a column of
    /// nulls and a day with no rows at all.
    /// </summary>
    private DataFrame Read(string source, DateOnly day)
    {
        using SqliteConnection connection = Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = $"""
            SELECT id AS DecisionId, plan_date AS PlanDate, ITEMNUM, Warehouse, VendorCode, TransportMode, snapshot_id AS Snapshot,
                   recommended_qty AS RecommendedQty, decided_qty AS DecidedQty, reason_code AS ReasonCode, note AS Note,
                   decided_by AS DecidedBy, decided_at AS DecidedAt
            FROM {source} WHERE plan_date = $day ORDER BY id
            """;
        command.Parameters.AddWithValue("$day", day.ToString(DateFormat, CultureInfo.InvariantCulture));
        using SqliteDataReader reader = command.ExecuteReader();
        using DataFrame raw = DataFrame.ReadDatabase(reader);
        using DataFrame shape = DataFrame.From<LineDecision>([]);
        using PolarsSchema schema = shape.Schema;
        return raw.Select([.. shape.Columns.Select(c => (IntoExprColumn)(c switch
        {
            "PlanDate" => Col(c).Cast(DataType.String).Str.ToDate("%Y-%m-%d", strict: true),
            "DecidedAt" => Col(c).Cast(DataType.String).Str.ToDatetime("%Y-%m-%d %H:%M:%S%.3f", strict: true).Cast(schema[c]),
            _ => Col(c).Cast(schema[c]),
        }))]);
    }
}
