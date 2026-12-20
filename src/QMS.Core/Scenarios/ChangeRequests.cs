using System.Globalization;
using Microsoft.Data.Sqlite;
using Polars.CSharp;
using QMS.Core.Decisions;
using QMS.Core.Storage;
using static Polars.CSharp.Polars;

namespace QMS.Core.Scenarios;

/// <summary>
/// A request to the system of record (the ERP) to change a cell of master data as a published scenario set it:
/// <paramref name="Before"/> the value the ERP had when it was published, <paramref name="Requested"/> the scenario's.
/// <paramref name="State"/> is pending until the ERP holds the value (applied), holds another (superseded,
/// <paramref name="Found"/> that value) or a planner withdraws it.
/// </summary>
public sealed record ChangeRequest(
    long Id, long ScenarioId, string Scenario, ScenarioOverlay Cell, string? Before, string Requested, string State, DateTime RaisedAt,
    DateTime? ResolvedAt, string? ResolvedBy, string? Found, string? Note);

/// <summary>A change request as a row of an export (<see cref="ChangeRequests.Frame"/>).</summary>
public sealed record ChangeRequestRow(
    long Id, string Scenario, string Table, string? ITEMNUM, string? Warehouse, string? VendorCode, string? TransportMode, string Column, string? Before,
    string Requested, string State, string RaisedAt, string? ResolvedAt, string? Found, string? Note);

/// <summary>
/// The change requests a published scenario leaves for the ERP, in the planners' file: master data has one source, and a
/// scenario's cells reach production only when the ERP takes them. Each import of the warehouse reconciles them against
/// what it holds (<see cref="Reconcile"/>); every run warns of the pending ones until they are applied, superseded or
/// withdrawn. They never expire.
/// </summary>
/// <remarks>
/// The cells become requests that have no measured tier: MOQ, lot size, safety stock set by hand, weight, whether a
/// vendor's mode is active. Values that compete with the statistics (a mode's transport days, a vendor's prepare days,
/// <see cref="Overlays.Overriding"/>) become production overrides with a validity instead, not requests.
/// </remarks>
public sealed class ChangeRequests(string path)
{
    public const string Pending = "pending", Applied = "applied", Superseded = "superseded", Withdrawn = "withdrawn";

    private const string TimeFormat = "yyyy-MM-dd HH:mm:ss.fff";

    private readonly OverridesFile _file = new(path);

    /// <summary>The change requests' part of the file's schema: its seventh migration. Never edit it: add the next.</summary>
    public const string Schema = """
        CREATE TABLE change_request (
            id INTEGER PRIMARY KEY,
            scenario_id INTEGER NOT NULL REFERENCES scenario_publish (scenario_id),
            table_name TEXT NOT NULL,
            ITEMNUM TEXT, Warehouse TEXT, VendorCode TEXT, TransportMode TEXT,
            column_name TEXT NOT NULL,
            value_before TEXT,
            value_requested TEXT NOT NULL,
            state TEXT NOT NULL CHECK (state IN ('pending', 'applied', 'superseded', 'withdrawn')),
            raised_at TEXT NOT NULL,
            resolved_at TEXT,
            resolved_by TEXT,
            value_found TEXT,
            note TEXT,
            CHECK ((state = 'pending') = (resolved_at IS NULL)),
            CHECK (state <> 'superseded' OR value_found IS NOT NULL),
            CHECK (state <> 'withdrawn' OR (note IS NOT NULL AND trim(note) <> ''))
        ) STRICT;
        CREATE UNIQUE INDEX change_request_cell ON change_request (
            scenario_id, table_name, coalesce(ITEMNUM, ''), coalesce(Warehouse, ''), coalesce(VendorCode, ''), coalesce(TransportMode, ''), column_name);
        CREATE TRIGGER change_request_resolved_once BEFORE UPDATE ON change_request WHEN OLD.state <> 'pending'
            BEGIN SELECT RAISE(ABORT, 'a change request resolved is kept as it was'); END;
        CREATE TRIGGER change_request_kept BEFORE DELETE ON change_request
            BEGIN SELECT RAISE(ABORT, 'a change request is a record: it is never deleted'); END;
        """;

    private static string Now() => DateTime.UtcNow.ToString(TimeFormat, CultureInfo.InvariantCulture);

    private static DateTime Time(string text) => DateTime.SpecifyKind(DateTime.ParseExact(text, TimeFormat, CultureInfo.InvariantCulture), DateTimeKind.Utc);

    /// <summary>Whether a cell becomes a change request when its scenario is published: one without a measured tier.</summary>
    public static bool Requested(ScenarioOverlay cell) => !Overlays.Overrides(cell);

    /// <summary>
    /// Raises the change requests of a scenario just published (<see cref="ScenarioStore.Published"/>): one a cell that has no
    /// measured tier, with the value the ERP holds now (<paramref name="warehouse"/>'s). A cell the ERP holds already is
    /// raised applied: there is nothing to change, and the record says so.
    /// </summary>
    /// <returns>The requests raised, pending first.</returns>
    public List<ChangeRequest> Raise(long scenario, IReadOnlyList<ScenarioOverlay> cells, ITableStore warehouse, string raisedBy)
    {
        List<ScenarioOverlay> requested = [.. cells.Where(Requested)];
        Dictionary<string, string?> now = Values(requested, warehouse);
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        string at = Now();
        foreach (ScenarioOverlay cell in requested)
        {
            string? before = now[cell.Cell];
            bool held = Same(before, cell.Value);
            using SqliteCommand insert = connection.CreateCommand();
            insert.Transaction = transaction;
            insert.CommandText = """
                INSERT INTO change_request (scenario_id, table_name, ITEMNUM, Warehouse, VendorCode, TransportMode, column_name, value_before, value_requested,
                    state, raised_at, resolved_at, resolved_by, note)
                VALUES ($scenario, $table, $item, $warehouse, $vendor, $mode, $column, $before, $requested, $state, $at, $resolved, $by, $note)
                """;
            insert.Parameters.AddWithValue("$scenario", scenario);
            insert.Parameters.AddWithValue("$table", cell.Table);
            insert.Parameters.AddWithValue("$item", (object?)cell.ITEMNUM ?? DBNull.Value);
            insert.Parameters.AddWithValue("$warehouse", (object?)cell.Warehouse ?? DBNull.Value);
            insert.Parameters.AddWithValue("$vendor", (object?)cell.VendorCode ?? DBNull.Value);
            insert.Parameters.AddWithValue("$mode", (object?)cell.TransportMode ?? DBNull.Value);
            insert.Parameters.AddWithValue("$column", cell.Column);
            insert.Parameters.AddWithValue("$before", (object?)before ?? DBNull.Value);
            insert.Parameters.AddWithValue("$requested", cell.Value.Trim());
            insert.Parameters.AddWithValue("$state", held ? Applied : Pending);
            insert.Parameters.AddWithValue("$at", at);
            insert.Parameters.AddWithValue("$resolved", held ? at : DBNull.Value);
            insert.Parameters.AddWithValue("$by", held ? raisedBy : DBNull.Value);
            insert.Parameters.AddWithValue("$note", string.IsNullOrWhiteSpace(cell.Note) ? DBNull.Value : cell.Note.Trim());
            insert.ExecuteNonQuery();
        }
        transaction.Commit();
        return [.. List(scenario).OrderBy(r => r.State == Pending ? 0 : 1).ThenBy(r => r.Id)];
    }

    /// <summary>The change requests, oldest first: of one scenario, or in one state, or all.</summary>
    public List<ChangeRequest> List(long? scenario = null, string? state = null)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = """
            SELECT r.id, r.scenario_id, s.name, r.table_name, r.ITEMNUM, r.Warehouse, r.VendorCode, r.TransportMode, r.column_name, r.value_before,
                r.value_requested, r.state, r.raised_at, r.resolved_at, r.resolved_by, r.value_found, r.note
            FROM change_request r JOIN scenario s ON s.id = r.scenario_id
            WHERE ($scenario IS NULL OR r.scenario_id = $scenario) AND ($state IS NULL OR r.state = $state)
            ORDER BY r.id
            """;
        command.Parameters.AddWithValue("$scenario", (object?)scenario ?? DBNull.Value);
        command.Parameters.AddWithValue("$state", (object?)state ?? DBNull.Value);
        using SqliteDataReader r = command.ExecuteReader();
        List<ChangeRequest> found = [];
        string? Text(int i) => r.IsDBNull(i) ? null : r.GetString(i);
        while (r.Read())
            found.Add(new(
                r.GetInt64(0), r.GetInt64(1), r.GetString(2), new(r.GetString(3), Text(4), Text(5), Text(6), Text(7), r.GetString(8), r.GetString(10)), Text(9),
                r.GetString(10), r.GetString(11), Time(r.GetString(12)), Text(13) is string at ? Time(at) : null, Text(14), Text(15), Text(16)));
        return found;
    }

    /// <summary>
    /// Reconciles the pending requests with what the ERP holds now (<paramref name="warehouse"/>, as just imported): one
    /// whose cell holds the requested value is applied; one whose cell holds another value than before and requested is
    /// superseded, the value found kept; the rest stay pending.
    /// </summary>
    /// <returns>The requests applied and superseded.</returns>
    public (int Applied, int Superseded) Reconcile(ITableStore warehouse, string by)
    {
        List<ChangeRequest> pending = List(state: Pending);
        if (pending.Count == 0) return (0, 0);
        Dictionary<string, string?> now = Values([.. pending.Select(p => p.Cell).DistinctBy(c => c.Cell)], warehouse);
        int applied = 0, superseded = 0;
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        string at = Now();
        foreach (ChangeRequest p in pending)
        {
            string? found = now[p.Cell.Cell];
            string? state = Same(found, p.Requested) ? Applied : !Same(found, p.Before) ? Superseded : null;
            if (state == null) continue;
            using SqliteCommand update = connection.CreateCommand();
            update.Transaction = transaction;
            update.CommandText = "UPDATE change_request SET state = $state, resolved_at = $at, resolved_by = $by, value_found = $found WHERE id = $id";
            update.Parameters.AddWithValue("$state", state);
            update.Parameters.AddWithValue("$at", at);
            update.Parameters.AddWithValue("$by", by);
            update.Parameters.AddWithValue("$found", state == Superseded ? found ?? "(none)" : DBNull.Value);
            update.Parameters.AddWithValue("$id", p.Id);
            update.ExecuteNonQuery();
            if (state == Applied) applied++;
            else superseded++;
        }
        transaction.Commit();
        return (applied, superseded);
    }

    /// <summary>Withdraws a pending request, saying why: the scenario's value is not to reach the ERP after all.</summary>
    /// <param name="reason">The reason chosen (<see cref="InputReasons.Withdraw"/>), which gives the note its words.</param>
    /// <exception cref="InvalidOperationException">There is no such request, or it is no longer pending.</exception>
    public void Withdraw(long id, string by, string? note, string? reason = null)
    {
        note = new InputReasons(_file.Path).Say(InputReasons.Withdraw, reason, note);
        if (string.IsNullOrWhiteSpace(note)) throw new ArgumentException("A request withdrawn says why.", nameof(note));
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = """
            UPDATE change_request SET state = 'withdrawn', resolved_at = $at, resolved_by = $by, note = $note, withdraw_reason_code = $reason WHERE id = $id AND state = 'pending'
            """;
        command.Parameters.AddWithValue("$at", Now());
        command.Parameters.AddWithValue("$by", by);
        command.Parameters.AddWithValue("$note", note.Trim());
        command.Parameters.AddWithValue("$reason", (object?)reason ?? DBNull.Value);
        command.Parameters.AddWithValue("$id", id);
        if (command.ExecuteNonQuery() == 0) throw new InvalidOperationException($"There is no pending change request {id}.");
    }

    /// <summary>The pending requests by scenario, for the warning every run gives: (scenario, how many).</summary>
    public List<(string Scenario, int Count)> PendingByScenario() =>
        [.. List(state: Pending).GroupBy(r => r.Scenario).Select(g => (g.Key, g.Count())).OrderBy(g => g.Key, StringComparer.Ordinal)];

    /// <summary>The requests as a frame, to export (CSV, JSON or Excel): a row each, its key columns apart.</summary>
    public static DataFrame Frame(IEnumerable<ChangeRequest> requests) =>
        DataFrame.From<ChangeRequestRow>([.. requests.Select(r => new ChangeRequestRow(
            r.Id, r.Scenario, r.Cell.Table, r.Cell.ITEMNUM, r.Cell.Warehouse, r.Cell.VendorCode, r.Cell.TransportMode, r.Cell.Column, r.Before, r.Requested,
            r.State, r.RaisedAt.ToString("yyyy-MM-dd HH:mm 'UTC'", CultureInfo.InvariantCulture), r.ResolvedAt?.ToString("yyyy-MM-dd HH:mm 'UTC'", CultureInfo.InvariantCulture),
            r.Found, r.Note))]);

    /// <summary>Whether two values of a cell are the same: as numbers where both are, else as trimmed text; none only as none.</summary>
    public static bool Same(string? a, string? b)
    {
        if (a == null || b == null) return a == b;
        if (double.TryParse(a, NumberStyles.Float, CultureInfo.InvariantCulture, out double x) && double.TryParse(b, NumberStyles.Float, CultureInfo.InvariantCulture, out double y))
            return Math.Abs(x - y) <= 1e-9 * Math.Max(1, Math.Abs(x));
        return string.Equals(a.Trim(), b.Trim(), StringComparison.Ordinal);
    }

    /// <summary>What the warehouse holds in each cell, as text (null where empty or where the row is gone), by <see cref="ScenarioOverlay.Cell"/>.</summary>
    /// <remarks>On the expression API: the columns are only known at run time.</remarks>
    public static Dictionary<string, string?> Values(IReadOnlyList<ScenarioOverlay> cells, ITableStore warehouse)
    {
        Dictionary<string, string?> values = cells.ToDictionary(c => c.Cell, _ => (string?)null);
        foreach (var group in cells.GroupBy(c => c.Table))
        {
            OverlayTable table = Overlays.Of(group.Key) ?? throw new ArgumentException($"{group.Key} is not a table a scenario sets.", nameof(cells));
            string[] columns = [.. group.Select(c => c.Column).Distinct()];
            using DataFrame master = warehouse.Read(table.Name, [.. table.Key, .. columns]);
            using DataFrame text = master.Select([.. table.Key.Select(k => (IntoExprColumn)Col(k)), .. columns.Select(c => (IntoExprColumn)Col(c).Cast(DataType.String))]);
            Dictionary<string, Dictionary<string, string?>> rows = [];
            for (int i = 0; i < text.Height; i++)
            {
                string key = string.Join("\u0001", table.Key.Select(k => text.GetValue<string?>(i, k)));
                rows[key] = columns.ToDictionary(c => c, c => text.GetValue<string?>(i, c));
            }
            foreach (ScenarioOverlay cell in group)
                values[cell.Cell] = rows.GetValueOrDefault(string.Join("\u0001", table.Key.Select(cell.KeyValue))) is { } row ? row[cell.Column] : null;
        }
        return values;
    }
}
