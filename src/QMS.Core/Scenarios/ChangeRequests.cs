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

    /// <summary>
    /// Whether a cell becomes a change request when its scenario is published: one without a measured tier, and a safety
    /// stock floor, which the ERP is to hold as WSAFE while the planners' file keeps its reason and end.
    /// </summary>
    public static bool Requested(ScenarioOverlay cell) => !Overlays.Overrides(cell) || Overlays.IsFloor(cell);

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
        string at = PlannersSql.Now();
        foreach (ScenarioOverlay cell in requested)
        {
            string? before = now[cell.Cell];
            bool held = Same(before, cell.Value);
            connection.Run("""
                INSERT INTO change_request (scenario_id, table_name, ITEMNUM, Warehouse, VendorCode, TransportMode, column_name, value_before, value_requested,
                    state, raised_at, resolved_at, resolved_by, note)
                VALUES ($scenario, $table, $item, $warehouse, $vendor, $mode, $column, $before, $requested, $state, $at, $resolved, $by, $note)
                """,
                ("$scenario", scenario), ("$table", cell.Table), ("$item", cell.ITEMNUM), ("$warehouse", cell.Warehouse), ("$vendor", cell.VendorCode),
                ("$mode", cell.TransportMode), ("$column", cell.Column), ("$before", before), ("$requested", cell.Value.Trim()), ("$state", held ? Applied : Pending),
                ("$at", at), ("$resolved", held ? at : null), ("$by", held ? raisedBy : null), ("$note", PlannersSql.Trimmed(cell.Note)));
        }
        transaction.Commit();
        return [.. List(scenario).OrderBy(r => r.State == Pending ? 0 : 1).ThenBy(r => r.Id)];
    }

    /// <summary>The change requests, oldest first: of one scenario, or in one state, or all.</summary>
    public List<ChangeRequest> List(long? scenario = null, string? state = null)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command("""
            SELECT r.id, r.scenario_id, s.name, r.table_name, r.ITEMNUM, r.Warehouse, r.VendorCode, r.TransportMode, r.column_name, r.value_before,
                r.value_requested, r.state, r.raised_at, r.resolved_at, r.resolved_by, r.value_found, r.note
            FROM change_request r JOIN scenario s ON s.id = r.scenario_id
            WHERE ($scenario IS NULL OR r.scenario_id = $scenario) AND ($state IS NULL OR r.state = $state)
            ORDER BY r.id
            """, ("$scenario", scenario), ("$state", state));
        return command.Rows(r => new ChangeRequest(
                r.GetInt64(0), r.GetInt64(1), r.GetString(2), new(r.GetString(3), r.TextOrNull(4), r.TextOrNull(5), r.TextOrNull(6), r.TextOrNull(7), r.GetString(8), r.GetString(10)), r.TextOrNull(9),
                r.GetString(10), r.GetString(11), PlannersSql.Time(r.GetString(12)), r.TextOrNull(13) is string at ? PlannersSql.Time(at) : null, r.TextOrNull(14), r.TextOrNull(15), r.TextOrNull(16)));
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
        string at = PlannersSql.Now();
        foreach (ChangeRequest p in pending)
        {
            string? found = now[p.Cell.Cell];
            string? state = Same(found, p.Requested) ? Applied : !Same(found, p.Before) ? Superseded : null;
            if (state == null) continue;
            connection.Run("UPDATE change_request SET state = $state, resolved_at = $at, resolved_by = $by, value_found = $found WHERE id = $id",
                ("$state", state), ("$at", at), ("$by", by), ("$found", state == Superseded ? found ?? "(none)" : null), ("$id", p.Id));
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
        if (string.IsNullOrWhiteSpace(note)) throw new ArgumentException("A reason is required to withdraw a request.", nameof(note));
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command("""
            UPDATE change_request SET state = 'withdrawn', resolved_at = $at, resolved_by = $by, note = $note, withdraw_reason_code = $reason WHERE id = $id AND state = 'pending'
            """, ("$at", PlannersSql.Now()), ("$by", by), ("$note", note.Trim()), ("$reason", reason), ("$id", id));
        if (command.ExecuteNonQuery() == 0) throw new InvalidOperationException($"Pending change request {id} does not exist.");
    }

    /// <summary>What a request to clear a safety stock floor, and the withdrawal of one to hold it, say.</summary>
    public const string FloorEnded = "The safety stock floor ended.";

    /// <summary>
    /// Asks the ERP to clear the safety stock floors (<see cref="Overlays.IsFloor"/>) whose validity is over as of
    /// <paramref name="day"/> (a plan's as-of: a floor's days are the runs') or that were ended by then, once each: WSAFE
    /// to 0, the request to hold it withdrawn where the ERP never took it. Not a floor a newer one of the same cell took over.
    /// </summary>
    /// <returns>The requests to clear raised.</returns>
    public int ClearEndedFloors(DateOnly day, string by)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        List<(long Scenario, string Item, string Warehouse, string Value)> ended;
        using (SqliteCommand command = connection.Command("""
            SELECT o.scenario_id, o.ITEMNUM, o.Warehouse, o.value FROM production_override o
            WHERE o.table_name = 'IWI' AND o.column_name = 'WSAFE' AND (o.valid_until < $day OR (o.ended_on IS NOT NULL AND o.ended_on <= $day))
              AND NOT EXISTS (SELECT 1 FROM production_override n WHERE n.table_name = 'IWI' AND n.column_name = 'WSAFE' AND n.ITEMNUM = o.ITEMNUM AND n.Warehouse = o.Warehouse AND n.id > o.id)
              AND NOT EXISTS (SELECT 1 FROM change_request r WHERE r.scenario_id = o.scenario_id AND r.table_name = 'IWI' AND r.column_name = 'WSAFE'
                  AND r.ITEMNUM = o.ITEMNUM AND r.Warehouse = o.Warehouse AND r.value_requested = '0')
            ORDER BY o.id
            """, ("$day", PlannersSql.Text(day))))
            ended = command.Rows(r => (r.GetInt64(0), r.GetString(1), r.GetString(2), r.GetString(3)));
        string at = PlannersSql.Now();
        foreach (var (scenario, item, warehouse, value) in ended)
        {
            connection.Run("""
                UPDATE change_request SET state = 'withdrawn', resolved_at = $at, resolved_by = $by, note = $note
                WHERE scenario_id = $scenario AND table_name = 'IWI' AND column_name = 'WSAFE' AND ITEMNUM = $item AND Warehouse = $warehouse AND state = 'pending'
                """, ("$at", at), ("$by", by), ("$note", FloorEnded), ("$scenario", scenario), ("$item", item), ("$warehouse", warehouse));
            connection.Run("""
                INSERT INTO change_request (scenario_id, table_name, ITEMNUM, Warehouse, VendorCode, TransportMode, column_name, value_before, value_requested, state, raised_at, note)
                VALUES ($scenario, 'IWI', $item, $warehouse, NULL, NULL, 'WSAFE', $before, '0', 'pending', $at, $note)
                """, ("$scenario", scenario), ("$item", item), ("$warehouse", warehouse), ("$before", value), ("$at", at), ("$note", FloorEnded));
        }
        transaction.Commit();
        return ended.Count;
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
