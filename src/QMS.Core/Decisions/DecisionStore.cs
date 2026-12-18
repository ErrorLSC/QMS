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

/// <summary>Why a planner orders other than recommended.</summary>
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
    /// <summary>Anything else: a note says what.</summary>
    public const string Other = "other";

    public static readonly IReadOnlyList<string> All = [KnownDemand, ForecastTooHigh, VendorTerms, CombineOrders, Budget, MasterDataWrong, Other];
}

/// <summary>
/// The planners' decisions on plan lines, in a SQLite file of their own (the warehouse's is only read): appended, never
/// changed or deleted, so the table is its own audit trail; a line's current decision is its latest. The schema grows by
/// migrations numbered by <c>PRAGMA user_version</c>.
/// </summary>
/// <remarks>
/// Rows are typed by a STRICT table, and the rules a decision keeps (a reason where the quantity differs, a note for
/// <see cref="ReasonCodes.Other"/>, nothing negative) are CHECKs: whatever writes to the file keeps them. Dates are ISO
/// text (<c>yyyy-MM-dd</c>, times in UTC <c>yyyy-MM-dd HH:mm:ss.fff</c>).
/// </remarks>
public sealed class DecisionStore
{
    public const string Table = "line_decision", Current = "current_decision";

    private const string DateFormat = "yyyy-MM-dd", TimeFormat = "yyyy-MM-dd HH:mm:ss.fff";

    private static readonly string Reasons = string.Join(", ", ReasonCodes.All.Select(r => $"'{r}'"));

    /// <summary>The schema, one migration a version: never edit one that has shipped, add the next.</summary>
    private static readonly string[] Migrations =
    [
        $"""
        CREATE TABLE {Table} (
            id INTEGER PRIMARY KEY,
            plan_date TEXT NOT NULL CHECK (plan_date GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            ITEMNUM TEXT NOT NULL, Warehouse TEXT NOT NULL, VendorCode TEXT NOT NULL, TransportMode TEXT NOT NULL,
            snapshot_id INTEGER NOT NULL,
            recommended_qty INTEGER NOT NULL CHECK (recommended_qty >= 0),
            decided_qty INTEGER NOT NULL CHECK (decided_qty >= 0),
            reason_code TEXT CHECK (reason_code IN ({Reasons})),
            note TEXT,
            decided_by TEXT NOT NULL CHECK (decided_by <> ''),
            decided_at TEXT NOT NULL,
            CHECK (decided_qty = recommended_qty OR reason_code IS NOT NULL),
            CHECK (reason_code IS NOT '{ReasonCodes.Other}' OR trim(coalesce(note, '')) <> '')
        ) STRICT;
        CREATE INDEX {Table}_line ON {Table} (plan_date, ITEMNUM, Warehouse, VendorCode, TransportMode, id);
        CREATE TRIGGER {Table}_no_update BEFORE UPDATE ON {Table} BEGIN SELECT RAISE(ABORT, '{Table} is append-only'); END;
        CREATE TRIGGER {Table}_no_delete BEFORE DELETE ON {Table} BEGIN SELECT RAISE(ABORT, '{Table} is append-only'); END;
        CREATE VIEW {Current} AS
            SELECT * FROM {Table} d
            WHERE d.id = (SELECT max(e.id) FROM {Table} e
                          WHERE e.plan_date = d.plan_date AND e.ITEMNUM = d.ITEMNUM AND e.Warehouse = d.Warehouse
                            AND e.VendorCode = d.VendorCode AND e.TransportMode = d.TransportMode);
        """,
    ];

    /// <summary>The schema version this code writes.</summary>
    public static int Version => Migrations.Length;

    private readonly string _connection;

    public string Path { get; }

    /// <summary>Opens the file, made if it is not there, and brings its schema up to <see cref="Version"/>.</summary>
    /// <exception cref="InvalidOperationException">The file was written by a newer QMS.</exception>
    public DecisionStore(string path)
    {
        Path = System.IO.Path.GetFullPath(path);
        _connection = new SqliteConnectionStringBuilder { DataSource = Path, Mode = SqliteOpenMode.ReadWriteCreate }.ToString();
        using SqliteConnection connection = Open();
        Execute(connection, "PRAGMA journal_mode = WAL");
        Migrate(connection);
    }

    private SqliteConnection Open()
    {
        SqliteConnection connection = new(_connection);
        connection.Open();
        // Writers wait for each other rather than fail at once.
        Execute(connection, "PRAGMA busy_timeout = 5000; PRAGMA foreign_keys = ON");
        return connection;
    }

    private static void Execute(SqliteConnection connection, string sql, SqliteTransaction? transaction = null)
    {
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = sql;
        command.Transaction = transaction;
        command.ExecuteNonQuery();
    }

    private static int UserVersion(SqliteConnection connection, SqliteTransaction? transaction = null)
    {
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = "PRAGMA user_version";
        command.Transaction = transaction;
        return Convert.ToInt32(command.ExecuteScalar(), CultureInfo.InvariantCulture);
    }

    private static void Migrate(SqliteConnection connection)
    {
        if (UserVersion(connection) == Version) return;
        // Immediate: a second process migrating at the same time waits, then finds the work done.
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        int found = UserVersion(connection, transaction);
        if (found > Version)
            throw new InvalidOperationException($"The decisions in {connection.DataSource} are of schema {found}, newer than this QMS's {Version}.");
        for (int next = found; next < Version; next++)
        {
            Execute(connection, Migrations[next], transaction);
            Execute(connection, $"PRAGMA user_version = {next + 1}", transaction);
        }
        transaction.Commit();
    }

    /// <summary>
    /// Records a decision on a line of the plan version <paramref name="snapshot"/>, which recommended
    /// <paramref name="recommendedQty"/>; decided by <paramref name="decidedBy"/> now.
    /// </summary>
    /// <returns>The decision as recorded.</returns>
    /// <exception cref="ArgumentException">The decision breaks a rule (see <see cref="Check"/>).</exception>
    public LineDecision Record(DecisionRequest request, long snapshot, long recommendedQty, string decidedBy, DateTime? at = null)
    {
        if (Check(request, recommendedQty) is string broken) throw new ArgumentException(broken, nameof(request));
        if (string.IsNullOrWhiteSpace(decidedBy)) throw new ArgumentException("A decision is made by someone.", nameof(decidedBy));
        DateTime decidedAt = DateTime.SpecifyKind(TrimToMilliseconds(at ?? DateTime.UtcNow), DateTimeKind.Utc);
        string? note = string.IsNullOrWhiteSpace(request.Note) ? null : request.Note.Trim();

        using SqliteConnection connection = Open();
        using SqliteCommand command = connection.CreateCommand();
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
    /// reason, a reason is one of <see cref="ReasonCodes.All"/>, and <see cref="ReasonCodes.Other"/> has a note. The file's
    /// CHECKs hold the same rules.
    /// </summary>
    public static string? Check(DecisionRequest request, long recommendedQty)
    {
        if (request.DecidedQty < 0) return $"The quantity decided is {request.DecidedQty}: none is 0 (rejected), not less.";
        if (request.ReasonCode is string reason && !ReasonCodes.All.Contains(reason))
            return $"There is no reason {reason}: {string.Join(", ", ReasonCodes.All)}.";
        if (request.DecidedQty != recommendedQty && request.ReasonCode == null)
            return $"{request.DecidedQty} is not the {recommendedQty} recommended: say why (reasonCode).";
        if (request.ReasonCode == ReasonCodes.Other && string.IsNullOrWhiteSpace(request.Note))
            return $"The reason {ReasonCodes.Other} needs a note saying what it is.";
        return null;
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
    /// and the provider reports a column's type from what it holds (docs/polars-net-findings.md, 3); the STRICT table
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
