using Microsoft.Data.Sqlite;
using QMS.Core.Decisions;
using QMS.Core.Demand;

namespace QMS.Core.Scenarios;

/// <summary>
/// A value that comes before what is measured in production, from a published scenario: <paramref name="Cell"/> (a
/// mode's transport days, a vendor's prepare days), valid for the runs as of <paramref name="From"/> to <paramref name="Until"/>, or ended early.
/// </summary>
public sealed record ProductionOverride(
    long Id, long ScenarioId, string Scenario, ScenarioOverlay Cell, DateOnly From, DateOnly Until, string CreatedBy, DateTime CreatedAt,
    DateOnly? EndedOn, string? EndedBy, string? EndNote, string? EndReasonCode = null)
{
    /// <summary>Whether a run as of <paramref name="asOf"/> takes it.</summary>
    public bool ValidOn(DateOnly asOf) => From <= asOf && asOf <= Until && (EndedOn is not DateOnly ended || asOf < ended);

    /// <summary>Why the value comes before the measured, as the plan shows it (LeadTimeSource).</summary>
    public string Why => $"scenario '{Scenario}' until {Until:yyyy-MM-dd}" + (string.IsNullOrWhiteSpace(Cell.Note) ? "" : $": {Cell.Note.Trim()}");
}

/// <summary>A route priority a published scenario left in production (<see cref="ProductionOverrides.MakePriorities"/>), valid for a while.</summary>
public sealed record ProductionPriority(long Id, long ScenarioId, string Scenario, Route.RoutePriority Priority, DateOnly From, DateOnly Until, DateOnly? EndedOn, string? EndNote)
{
    /// <summary>Whether a run as of <paramref name="asOf"/> takes it.</summary>
    public bool ValidOn(DateOnly asOf) => From <= asOf && asOf <= Until && (EndedOn is not DateOnly ended || asOf < ended);
}

/// <summary>A planner's own forecast a published scenario left in production (<see cref="ProductionOverrides.MakeForecasts"/>), until its last month is over.</summary>
public sealed record ProductionForecast(
    long Id, long ScenarioId, string Scenario, ForecastAdjustment Forecast, string Note, DateOnly From, DateOnly? EndedOn, string? EndNote)
{
    /// <summary>Whether a run as of <paramref name="asOf"/> takes it.</summary>
    public bool ValidOn(DateOnly asOf) => From <= asOf && asOf <= Forecast.To && (EndedOn is not DateOnly ended || asOf < ended);
}

/// <summary>
/// The production overrides published scenarios leave in the planners' file: the cells that compete with the statistics
/// (<see cref="Overlays.Overriding"/>: a mode's transport days, a vendor's prepare days) come before what is measured for a while, then the
/// statistics take over again. They are planning decisions, not master data: a validity always (30 days by default, of
/// the runs' as-of days), never a second static master. A planner may end one early, saying why.
/// </summary>
public sealed class ProductionOverrides(string path)
{
    /// <summary>The days an override is valid by default, from the day its scenario was planned as of.</summary>
    public const int DefaultDays = 30;

    /// <summary>The days a safety stock floor is valid by default: its reasons (a project, a key part) last about half a year (the user, 2026-12-21).</summary>
    public const int FloorDays = 180;

    /// <summary>
    /// A planner's safety stock floor among the production overrides, the file's fortieth migration: an item at a
    /// warehouse, with a reason; and a change request may follow another of the same scenario and cell with another value
    /// (a floor's end asks the ERP to clear what its start asked it to hold). SQLite changes no CHECK in place, so the
    /// table and the index are made again. Never edit it: add the next.
    /// </summary>
    public const string FloorSchema = """
        CREATE TABLE production_override_40 (
            id INTEGER PRIMARY KEY,
            scenario_id INTEGER NOT NULL REFERENCES scenario_publish (scenario_id),
            table_name TEXT NOT NULL,
            ITEMNUM TEXT, Warehouse TEXT, VendorCode TEXT, TransportMode TEXT,
            column_name TEXT NOT NULL,
            value TEXT NOT NULL,
            note TEXT,
            valid_from TEXT NOT NULL CHECK (valid_from GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            valid_until TEXT NOT NULL CHECK (valid_until GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]' AND valid_until >= valid_from),
            created_by TEXT NOT NULL CHECK (created_by <> ''),
            created_at TEXT NOT NULL,
            ended_on TEXT CHECK (ended_on IS NULL OR ended_on GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            ended_by TEXT,
            end_note TEXT,
            reason_code TEXT,
            end_reason_code TEXT,
            CHECK ((ended_on IS NULL) = (ended_by IS NULL) AND (ended_on IS NULL) = (end_note IS NULL)),
            CHECK ((Warehouse IS NULL AND VendorCode IS NOT NULL AND (
                    (table_name = 'VENDOR_MASTER' AND column_name = 'TransportLeadTimeDays' AND ITEMNUM IS NULL AND TransportMode IS NOT NULL)
                    OR (table_name = 'VENDOR_PREPARE' AND (ITEMNUM IS NULL OR trim(ITEMNUM) <> '') AND column_name = 'PrepareDays' AND TransportMode IS NULL AND note IS NOT NULL AND trim(note) <> '')))
                OR (table_name = 'IWI' AND column_name = 'WSAFE' AND ITEMNUM IS NOT NULL AND trim(ITEMNUM) <> '' AND Warehouse IS NOT NULL AND trim(Warehouse) <> ''
                    AND VendorCode IS NULL AND TransportMode IS NULL AND note IS NOT NULL AND trim(note) <> ''))
        ) STRICT;
        INSERT INTO production_override_40 SELECT id, scenario_id, table_name, ITEMNUM, Warehouse, VendorCode, TransportMode, column_name, value, note, valid_from, valid_until,
            created_by, created_at, ended_on, ended_by, end_note, reason_code, end_reason_code FROM production_override;
        DROP TABLE production_override;
        ALTER TABLE production_override_40 RENAME TO production_override;
        CREATE TRIGGER production_override_ended_once BEFORE UPDATE ON production_override WHEN OLD.ended_on IS NOT NULL
            BEGIN SELECT RAISE(ABORT, 'an override ended is kept as it was'); END;
        CREATE TRIGGER production_override_kept BEFORE DELETE ON production_override
            BEGIN SELECT RAISE(ABORT, 'an override is a record: it is never deleted'); END;
        DROP INDEX change_request_cell;
        CREATE UNIQUE INDEX change_request_cell ON change_request (
            scenario_id, table_name, coalesce(ITEMNUM, ''), coalesce(Warehouse, ''), coalesce(VendorCode, ''), coalesce(TransportMode, ''), column_name, value_requested);
        """;

    /// <summary>
    /// An item's target service level set by hand (<see cref="Overlays.ItemService"/>) among the cells of scenarios and the
    /// production overrides, the file's forty-second migration: both tables made again with their rows, indexes and
    /// triggers, as SQLite changes no CHECK in place. It always says why. Never edit it: add the next.
    /// </summary>
    public const string ServiceSchema = """
        CREATE TABLE scenario_overlay_42 (
            id INTEGER PRIMARY KEY,
            scenario_id INTEGER NOT NULL REFERENCES scenario (id),
            table_name TEXT NOT NULL,
            ITEMNUM TEXT, Warehouse TEXT, VendorCode TEXT, TransportMode TEXT,
            column_name TEXT NOT NULL,
            value TEXT NOT NULL,
            note TEXT,
            set_by TEXT NOT NULL CHECK (set_by <> ''),
            set_at TEXT NOT NULL,
            reason_code TEXT,
            CHECK (
                (table_name = 'IWI' AND ITEMNUM IS NOT NULL AND Warehouse IS NOT NULL AND VendorCode IS NULL AND TransportMode IS NULL
                    AND column_name IN ('WSAFE', 'MOQ', 'WLOTS', 'WLEAD'))
                OR (table_name = 'IIM' AND ITEMNUM IS NOT NULL AND Warehouse IS NULL AND VendorCode IS NULL AND TransportMode IS NULL
                    AND column_name = 'NETWEIGHT_KG')
                OR (table_name = 'VENDOR_MASTER' AND ITEMNUM IS NULL AND Warehouse IS NULL AND VendorCode IS NOT NULL AND TransportMode IS NOT NULL
                    AND column_name IN ('TransportLeadTimeDays', 'IS_ACTIVE'))
                OR (table_name = 'VENDOR_PREPARE' AND (ITEMNUM IS NULL OR trim(ITEMNUM) <> '') AND Warehouse IS NULL AND VendorCode IS NOT NULL AND TransportMode IS NULL
                    AND column_name = 'PrepareDays' AND note IS NOT NULL AND trim(note) <> '')
                OR (table_name = 'ITEM_SERVICE' AND ITEMNUM IS NOT NULL AND trim(ITEMNUM) <> '' AND Warehouse IS NOT NULL AND trim(Warehouse) <> '' AND VendorCode IS NULL
                    AND TransportMode IS NULL AND column_name = 'ServiceLevel' AND note IS NOT NULL AND trim(note) <> ''))
        ) STRICT;
        INSERT INTO scenario_overlay_42 SELECT id, scenario_id, table_name, ITEMNUM, Warehouse, VendorCode, TransportMode, column_name, value, note, set_by, set_at, reason_code
            FROM scenario_overlay;
        DROP TABLE scenario_overlay;
        ALTER TABLE scenario_overlay_42 RENAME TO scenario_overlay;
        CREATE UNIQUE INDEX scenario_overlay_cell ON scenario_overlay (
            scenario_id, table_name, coalesce(ITEMNUM, ''), coalesce(Warehouse, ''), coalesce(VendorCode, ''), coalesce(TransportMode, ''), column_name);
        CREATE TRIGGER scenario_overlay_frozen_insert BEFORE INSERT ON scenario_overlay
            WHEN EXISTS (SELECT 1 FROM scenario_publish WHERE scenario_id = NEW.scenario_id)
            BEGIN SELECT RAISE(ABORT, 'the scenario is published: its cells are kept as they were'); END;
        CREATE TRIGGER scenario_overlay_frozen_update BEFORE UPDATE ON scenario_overlay
            WHEN EXISTS (SELECT 1 FROM scenario_publish WHERE scenario_id = OLD.scenario_id)
            BEGIN SELECT RAISE(ABORT, 'the scenario is published: its cells are kept as they were'); END;
        CREATE TRIGGER scenario_overlay_frozen_delete BEFORE DELETE ON scenario_overlay
            WHEN EXISTS (SELECT 1 FROM scenario_publish WHERE scenario_id = OLD.scenario_id)
            BEGIN SELECT RAISE(ABORT, 'the scenario is published: its cells are kept as they were'); END;
        CREATE TABLE production_override_42 (
            id INTEGER PRIMARY KEY,
            scenario_id INTEGER NOT NULL REFERENCES scenario_publish (scenario_id),
            table_name TEXT NOT NULL,
            ITEMNUM TEXT, Warehouse TEXT, VendorCode TEXT, TransportMode TEXT,
            column_name TEXT NOT NULL,
            value TEXT NOT NULL,
            note TEXT,
            valid_from TEXT NOT NULL CHECK (valid_from GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            valid_until TEXT NOT NULL CHECK (valid_until GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]' AND valid_until >= valid_from),
            created_by TEXT NOT NULL CHECK (created_by <> ''),
            created_at TEXT NOT NULL,
            ended_on TEXT CHECK (ended_on IS NULL OR ended_on GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            ended_by TEXT,
            end_note TEXT,
            reason_code TEXT,
            end_reason_code TEXT,
            CHECK ((ended_on IS NULL) = (ended_by IS NULL) AND (ended_on IS NULL) = (end_note IS NULL)),
            CHECK ((Warehouse IS NULL AND VendorCode IS NOT NULL AND (
                    (table_name = 'VENDOR_MASTER' AND column_name = 'TransportLeadTimeDays' AND ITEMNUM IS NULL AND TransportMode IS NOT NULL)
                    OR (table_name = 'VENDOR_PREPARE' AND (ITEMNUM IS NULL OR trim(ITEMNUM) <> '') AND column_name = 'PrepareDays' AND TransportMode IS NULL AND note IS NOT NULL AND trim(note) <> '')))
                OR (table_name IN ('IWI', 'ITEM_SERVICE') AND column_name = (CASE table_name WHEN 'IWI' THEN 'WSAFE' ELSE 'ServiceLevel' END)
                    AND ITEMNUM IS NOT NULL AND trim(ITEMNUM) <> '' AND Warehouse IS NOT NULL AND trim(Warehouse) <> ''
                    AND VendorCode IS NULL AND TransportMode IS NULL AND note IS NOT NULL AND trim(note) <> ''))
        ) STRICT;
        INSERT INTO production_override_42 SELECT id, scenario_id, table_name, ITEMNUM, Warehouse, VendorCode, TransportMode, column_name, value, note, valid_from, valid_until,
            created_by, created_at, ended_on, ended_by, end_note, reason_code, end_reason_code FROM production_override;
        DROP TABLE production_override;
        ALTER TABLE production_override_42 RENAME TO production_override;
        CREATE TRIGGER production_override_ended_once BEFORE UPDATE ON production_override WHEN OLD.ended_on IS NOT NULL
            BEGIN SELECT RAISE(ABORT, 'an override ended is kept as it was'); END;
        CREATE TRIGGER production_override_kept BEFORE DELETE ON production_override
            BEGIN SELECT RAISE(ABORT, 'an override is a record: it is never deleted'); END;
        """;

    /// <summary>The days before its end a run warns of an override ending.</summary>
    public const int WarnDays = 7;

    private readonly OverridesFile _file = new(path);

    /// <summary>
    /// The route priorities of scenarios and those a published one leaves in production for a while, the file's ninth
    /// migration: a scenario's frozen once it is published, a production one kept as it was once ended, none deleted.
    /// Never edit it: add the next.
    /// </summary>
    public const string PrioritySchema = """
        CREATE TABLE scenario_priority (
            id INTEGER PRIMARY KEY,
            scenario_id INTEGER NOT NULL REFERENCES scenario (id),
            ITEMNUM TEXT, Warehouse TEXT, VendorCode TEXT, TransportMode TEXT,
            priority INTEGER NOT NULL CHECK (priority >= 1),
            note TEXT,
            set_by TEXT NOT NULL CHECK (set_by <> ''),
            set_at TEXT NOT NULL,
            CHECK (ITEMNUM IS NOT NULL OR Warehouse IS NOT NULL OR VendorCode IS NOT NULL OR TransportMode IS NOT NULL)
        ) STRICT;
        CREATE UNIQUE INDEX scenario_priority_match ON scenario_priority (
            scenario_id, coalesce(ITEMNUM, ''), coalesce(Warehouse, ''), coalesce(VendorCode, ''), coalesce(TransportMode, ''));
        CREATE TRIGGER scenario_priority_frozen_insert BEFORE INSERT ON scenario_priority
            WHEN EXISTS (SELECT 1 FROM scenario_publish WHERE scenario_id = NEW.scenario_id)
            BEGIN SELECT RAISE(ABORT, 'the scenario is published: its priorities are kept as they were'); END;
        CREATE TRIGGER scenario_priority_frozen_delete BEFORE DELETE ON scenario_priority
            WHEN EXISTS (SELECT 1 FROM scenario_publish WHERE scenario_id = OLD.scenario_id)
            BEGIN SELECT RAISE(ABORT, 'the scenario is published: its priorities are kept as they were'); END;
        CREATE TRIGGER scenario_priority_frozen_update BEFORE UPDATE ON scenario_priority
            WHEN EXISTS (SELECT 1 FROM scenario_publish WHERE scenario_id = OLD.scenario_id)
            BEGIN SELECT RAISE(ABORT, 'the scenario is published: its priorities are kept as they were'); END;
        CREATE TABLE production_priority (
            id INTEGER PRIMARY KEY,
            scenario_id INTEGER NOT NULL REFERENCES scenario_publish (scenario_id),
            ITEMNUM TEXT, Warehouse TEXT, VendorCode TEXT, TransportMode TEXT,
            priority INTEGER NOT NULL CHECK (priority >= 1),
            note TEXT,
            valid_from TEXT NOT NULL CHECK (valid_from GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            valid_until TEXT NOT NULL CHECK (valid_until GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]' AND valid_until >= valid_from),
            created_by TEXT NOT NULL CHECK (created_by <> ''),
            created_at TEXT NOT NULL,
            ended_on TEXT CHECK (ended_on IS NULL OR ended_on GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            ended_by TEXT,
            end_note TEXT,
            CHECK ((ended_on IS NULL) = (ended_by IS NULL) AND (ended_on IS NULL) = (end_note IS NULL)),
            CHECK (ITEMNUM IS NOT NULL OR Warehouse IS NOT NULL OR VendorCode IS NOT NULL OR TransportMode IS NOT NULL)
        ) STRICT;
        CREATE TRIGGER production_priority_ended_once BEFORE UPDATE ON production_priority WHEN OLD.ended_on IS NOT NULL
            BEGIN SELECT RAISE(ABORT, 'a priority ended is kept as it was'); END;
        CREATE TRIGGER production_priority_kept BEFORE DELETE ON production_priority
            BEGIN SELECT RAISE(ABORT, 'a priority is a record: it is never deleted'); END;
        """;

    /// <summary>The production overrides' part of the file's schema: its eighth migration. Never edit it: add the next.</summary>
    public const string Schema = """
        CREATE TABLE production_override (
            id INTEGER PRIMARY KEY,
            scenario_id INTEGER NOT NULL REFERENCES scenario_publish (scenario_id),
            table_name TEXT NOT NULL,
            ITEMNUM TEXT, Warehouse TEXT, VendorCode TEXT, TransportMode TEXT,
            column_name TEXT NOT NULL,
            value TEXT NOT NULL,
            note TEXT,
            valid_from TEXT NOT NULL CHECK (valid_from GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            valid_until TEXT NOT NULL CHECK (valid_until GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]' AND valid_until >= valid_from),
            created_by TEXT NOT NULL CHECK (created_by <> ''),
            created_at TEXT NOT NULL,
            ended_on TEXT CHECK (ended_on IS NULL OR ended_on GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            ended_by TEXT,
            end_note TEXT,
            CHECK ((ended_on IS NULL) = (ended_by IS NULL) AND (ended_on IS NULL) = (end_note IS NULL)),
            CHECK (table_name = 'VENDOR_MASTER' AND column_name = 'TransportLeadTimeDays' AND VendorCode IS NOT NULL AND TransportMode IS NOT NULL
                AND ITEMNUM IS NULL AND Warehouse IS NULL)
        ) STRICT;
        CREATE TRIGGER production_override_ended_once BEFORE UPDATE ON production_override WHEN OLD.ended_on IS NOT NULL
            BEGIN SELECT RAISE(ABORT, 'an override ended is kept as it was'); END;
        CREATE TRIGGER production_override_kept BEFORE DELETE ON production_override
            BEGIN SELECT RAISE(ABORT, 'an override is a record: it is never deleted'); END;
        """;

    /// <summary>
    /// A vendor's prepare days, for all its items or one, among the cells of scenarios and the production overrides, the file's twenty-second migration:
    /// SQLite changes no CHECK in place, so both tables are made again with their rows, indexes and triggers. Prepare days
    /// always say why. Never edit it: add the next.
    /// </summary>
    public const string PrepareSchema = """
        CREATE TABLE scenario_overlay_22 (
            id INTEGER PRIMARY KEY,
            scenario_id INTEGER NOT NULL REFERENCES scenario (id),
            table_name TEXT NOT NULL,
            ITEMNUM TEXT, Warehouse TEXT, VendorCode TEXT, TransportMode TEXT,
            column_name TEXT NOT NULL,
            value TEXT NOT NULL,
            note TEXT,
            set_by TEXT NOT NULL CHECK (set_by <> ''),
            set_at TEXT NOT NULL,
            CHECK (
                (table_name = 'IWI' AND ITEMNUM IS NOT NULL AND Warehouse IS NOT NULL AND VendorCode IS NULL AND TransportMode IS NULL
                    AND column_name IN ('WSAFE', 'MOQ', 'WLOTS', 'WLEAD'))
                OR (table_name = 'IIM' AND ITEMNUM IS NOT NULL AND Warehouse IS NULL AND VendorCode IS NULL AND TransportMode IS NULL
                    AND column_name = 'NETWEIGHT_KG')
                OR (table_name = 'VENDOR_MASTER' AND ITEMNUM IS NULL AND Warehouse IS NULL AND VendorCode IS NOT NULL AND TransportMode IS NOT NULL
                    AND column_name IN ('TransportLeadTimeDays', 'IS_ACTIVE'))
                OR (table_name = 'VENDOR_PREPARE' AND (ITEMNUM IS NULL OR trim(ITEMNUM) <> '') AND Warehouse IS NULL AND VendorCode IS NOT NULL AND TransportMode IS NULL
                    AND column_name = 'PrepareDays' AND note IS NOT NULL AND trim(note) <> ''))
        ) STRICT;
        INSERT INTO scenario_overlay_22 SELECT id, scenario_id, table_name, ITEMNUM, Warehouse, VendorCode, TransportMode, column_name, value, note, set_by, set_at FROM scenario_overlay;
        DROP TABLE scenario_overlay;
        ALTER TABLE scenario_overlay_22 RENAME TO scenario_overlay;
        CREATE UNIQUE INDEX scenario_overlay_cell ON scenario_overlay (
            scenario_id, table_name, coalesce(ITEMNUM, ''), coalesce(Warehouse, ''), coalesce(VendorCode, ''), coalesce(TransportMode, ''), column_name);
        CREATE TRIGGER scenario_overlay_frozen_insert BEFORE INSERT ON scenario_overlay
            WHEN EXISTS (SELECT 1 FROM scenario_publish WHERE scenario_id = NEW.scenario_id)
            BEGIN SELECT RAISE(ABORT, 'the scenario is published: its cells are kept as they were'); END;
        CREATE TRIGGER scenario_overlay_frozen_update BEFORE UPDATE ON scenario_overlay
            WHEN EXISTS (SELECT 1 FROM scenario_publish WHERE scenario_id = OLD.scenario_id)
            BEGIN SELECT RAISE(ABORT, 'the scenario is published: its cells are kept as they were'); END;
        CREATE TRIGGER scenario_overlay_frozen_delete BEFORE DELETE ON scenario_overlay
            WHEN EXISTS (SELECT 1 FROM scenario_publish WHERE scenario_id = OLD.scenario_id)
            BEGIN SELECT RAISE(ABORT, 'the scenario is published: its cells are kept as they were'); END;
        CREATE TABLE production_override_22 (
            id INTEGER PRIMARY KEY,
            scenario_id INTEGER NOT NULL REFERENCES scenario_publish (scenario_id),
            table_name TEXT NOT NULL,
            ITEMNUM TEXT, Warehouse TEXT, VendorCode TEXT, TransportMode TEXT,
            column_name TEXT NOT NULL,
            value TEXT NOT NULL,
            note TEXT,
            valid_from TEXT NOT NULL CHECK (valid_from GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            valid_until TEXT NOT NULL CHECK (valid_until GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]' AND valid_until >= valid_from),
            created_by TEXT NOT NULL CHECK (created_by <> ''),
            created_at TEXT NOT NULL,
            ended_on TEXT CHECK (ended_on IS NULL OR ended_on GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            ended_by TEXT,
            end_note TEXT,
            CHECK ((ended_on IS NULL) = (ended_by IS NULL) AND (ended_on IS NULL) = (end_note IS NULL)),
            CHECK (Warehouse IS NULL AND VendorCode IS NOT NULL AND (
                (table_name = 'VENDOR_MASTER' AND column_name = 'TransportLeadTimeDays' AND ITEMNUM IS NULL AND TransportMode IS NOT NULL)
                OR (table_name = 'VENDOR_PREPARE' AND (ITEMNUM IS NULL OR trim(ITEMNUM) <> '') AND column_name = 'PrepareDays' AND TransportMode IS NULL AND note IS NOT NULL AND trim(note) <> '')))
        ) STRICT;
        INSERT INTO production_override_22 SELECT id, scenario_id, table_name, ITEMNUM, Warehouse, VendorCode, TransportMode, column_name, value, note, valid_from, valid_until,
            created_by, created_at, ended_on, ended_by, end_note FROM production_override;
        DROP TABLE production_override;
        ALTER TABLE production_override_22 RENAME TO production_override;
        CREATE TRIGGER production_override_ended_once BEFORE UPDATE ON production_override WHEN OLD.ended_on IS NOT NULL
            BEGIN SELECT RAISE(ABORT, 'an override ended is kept as it was'); END;
        CREATE TRIGGER production_override_kept BEFORE DELETE ON production_override
            BEGIN SELECT RAISE(ABORT, 'an override is a record: it is never deleted'); END;
        """;

    /// <summary>
    /// Makes the production overrides of a scenario just published (<see cref="ScenarioStore.Published"/>): one a cell
    /// that competes with the statistics, valid from <paramref name="from"/> (its run's day) for <paramref name="days"/>.
    /// A newer override of the same cell comes before an older one.
    /// </summary>
    /// <param name="floorDays">The days a safety stock floor, or an item's target service level, is valid (<see cref="FloorDays"/> by default).</param>
    public List<ProductionOverride> Make(long scenario, IReadOnlyList<ScenarioOverlay> cells, DateOnly from, int days, string by, int floorDays = FloorDays)
    {
        if (floorDays < 1) throw new ArgumentException($"The validity must be at least one day, not {floorDays}.", nameof(floorDays));
        if (days < 1) throw new ArgumentException($"The validity must be at least one day, not {days}.", nameof(days));
        if (string.IsNullOrWhiteSpace(by)) throw new ArgumentException("An override is made by someone.", nameof(by));
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        foreach (ScenarioOverlay cell in cells.Where(Overlays.Overrides))
        {
            connection.Run("""
                INSERT INTO production_override (scenario_id, table_name, ITEMNUM, Warehouse, VendorCode, TransportMode, column_name, value, note, valid_from, valid_until, created_by, created_at, reason_code)
                VALUES ($scenario, $table, $item, $warehouse, $vendor, $mode, $column, $value, $note, $from, $until, $by, $at, $reason)
                """,
                ("$scenario", scenario), ("$table", cell.Table), ("$item", cell.ITEMNUM), ("$warehouse", cell.Warehouse), ("$reason", cell.ReasonCode), ("$vendor", cell.VendorCode),
                ("$mode", cell.TransportMode), ("$column", cell.Column), ("$value", cell.Value.Trim()), ("$note", PlannersSql.Trimmed(cell.Note)), ("$from", PlannersSql.Text(from)),
                ("$until", PlannersSql.Text(from.AddDays((Overlays.IsFloor(cell) || Overlays.IsService(cell) ? floorDays : days) - 1))), ("$by", by), ("$at", PlannersSql.Now()));
        }
        transaction.Commit();
        return [.. List().Where(o => o.ScenarioId == scenario)];
    }

    /// <summary>Every override, newest first.</summary>
    public List<ProductionOverride> List()
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command("""
            SELECT o.id, o.scenario_id, s.name, o.table_name, o.VendorCode, o.TransportMode, o.column_name, o.value, o.note, o.valid_from, o.valid_until,
                o.created_by, o.created_at, o.ended_on, o.ended_by, o.end_note, o.ITEMNUM, o.reason_code, o.end_reason_code, o.Warehouse
            FROM production_override o JOIN scenario s ON s.id = o.scenario_id ORDER BY o.id DESC
            """);
        return command.Rows(r => new ProductionOverride(
                r.GetInt64(0), r.GetInt64(1), r.GetString(2), new(r.GetString(3), r.TextOrNull(16), r.TextOrNull(19), r.TextOrNull(4), r.TextOrNull(5), r.GetString(6), r.GetString(7), r.TextOrNull(8), r.TextOrNull(17)),
                PlannersSql.Date(r.GetString(9)), PlannersSql.Date(r.GetString(10)), r.GetString(11),
                PlannersSql.Time(r.GetString(12)),
                r.TextOrNull(13) is string ended ? PlannersSql.Date(ended) : null, r.TextOrNull(14), r.TextOrNull(15), r.TextOrNull(18)));
    }

    /// <summary>
    /// The overrides a run as of <paramref name="asOf"/> takes, as cells that come before what is measured, each saying
    /// why: of each cell the newest valid one.
    /// </summary>
    /// <remarks>
    /// A safety stock floor that has ended, or is over, is a floor of 0 where no other is valid: the planners' file knows
    /// it, so what the ERP still holds of it (WSAFE) is not taken for a floor of its own.
    /// </remarks>
    public List<ScenarioOverlay> ValidOn(DateOnly asOf)
    {
        List<ProductionOverride> all = List();
        List<ScenarioOverlay> valid = [.. all.Where(o => o.ValidOn(asOf)).GroupBy(o => o.Cell.Cell).Select(g => g.First()).Select(o => o.Cell with { Note = o.Why })];
        HashSet<string> held = [.. valid.Select(c => c.Cell)];
        return
        [
            .. valid,
            .. all.Where(o => Overlays.IsFloor(o.Cell) && o.From <= asOf && !held.Contains(o.Cell.Cell)).GroupBy(o => o.Cell.Cell).Select(g => g.First())
                .Select(o => o.Cell with { Value = "0", Note = $"floor of scenario '{o.Scenario}' ended" }),
        ];
    }

    /// <summary>The overrides valid on <paramref name="asOf"/> that end within <see cref="WarnDays"/> after it.</summary>
    public List<ProductionOverride> Ending(DateOnly asOf) =>
        [.. List().Where(o => o.ValidOn(asOf) && o.EndedOn == null && o.Until <= asOf.AddDays(WarnDays))];

    /// <summary>
    /// Makes the production priorities of a scenario just published: each of its route priorities, valid from
    /// <paramref name="from"/> for <paramref name="days"/>, of the manual tier (before those fed in and the planners').
    /// </summary>
    public List<ProductionPriority> MakePriorities(long scenario, IReadOnlyList<Route.RoutePriority> priorities, DateOnly from, int days, string by)
    {
        if (days < 1) throw new ArgumentException($"The validity must be at least one day, not {days}.", nameof(days));
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        foreach (Route.RoutePriority p in priorities)
        {
            connection.Run("""
                INSERT INTO production_priority (scenario_id, ITEMNUM, Warehouse, VendorCode, TransportMode, priority, note, valid_from, valid_until, created_by, created_at, reason_code)
                SELECT $scenario, ITEMNUM, Warehouse, VendorCode, TransportMode, priority, note, $from, $until, $by, $at, reason_code FROM scenario_priority
                WHERE scenario_id = $scenario AND ITEMNUM IS $item AND Warehouse IS $warehouse AND VendorCode IS $vendor AND TransportMode IS $mode
                """,
                ("$scenario", scenario), ("$item", p.ITEMNUM), ("$warehouse", p.Warehouse), ("$vendor", p.VendorCode), ("$mode", p.TransportMode), ("$from", PlannersSql.Text(from)),
                ("$until", PlannersSql.Text(from.AddDays(days - 1))), ("$by", by), ("$at", PlannersSql.Now()));
        }
        transaction.Commit();
        return [.. Priorities().Where(p => p.ScenarioId == scenario)];
    }

    /// <summary>Every production priority, newest first.</summary>
    public List<ProductionPriority> Priorities()
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command("""
            SELECT p.id, p.scenario_id, s.name, p.ITEMNUM, p.Warehouse, p.VendorCode, p.TransportMode, p.priority, p.note, p.valid_from, p.valid_until,
                p.ended_on, p.end_note
            FROM production_priority p JOIN scenario s ON s.id = p.scenario_id ORDER BY p.id DESC
            """);
        return command.Rows(r =>
        {
            DateOnly until = PlannersSql.Date(r.GetString(10));
            string why = $"scenario '{r.GetString(2)}' until {until:yyyy-MM-dd}" + (r.TextOrNull(8) is string note ? $": {note}" : "");
            return new ProductionPriority(r.GetInt64(0), r.GetInt64(1), r.GetString(2),
                new(r.TextOrNull(3), r.TextOrNull(4), r.TextOrNull(5), r.TextOrNull(6), r.GetInt64(7), Route.RoutePriorities.Manual, why), PlannersSql.Date(r.GetString(9)), until,
                r.TextOrNull(11) is string ended ? PlannersSql.Date(ended) : null, r.TextOrNull(12));
        });
    }

    /// <summary>The production priorities a run as of <paramref name="asOf"/> takes: of each match the newest valid one.</summary>
    public List<Route.RoutePriority> PrioritiesOn(DateOnly asOf) =>
        [.. Priorities().Where(p => p.ValidOn(asOf)).GroupBy(p => (p.Priority.ITEMNUM, p.Priority.Warehouse, p.Priority.VendorCode, p.Priority.TransportMode))
            .Select(g => g.First().Priority)];

    /// <summary>Makes the production forecasts of a scenario just published: each of its own, for the runs from <paramref name="from"/> until its last month is over.</summary>
    public List<ProductionForecast> MakeForecasts(long scenario, DateOnly from, string by)
    {
        using SqliteConnection connection = _file.Open();
        connection.Run("""
            INSERT INTO production_forecast (scenario_id, ITEMNUM, Warehouse, month_from, month_to, quantity, note, reason_code, valid_from, created_by, created_at, basis, safety)
            SELECT scenario_id, ITEMNUM, Warehouse, month_from, month_to, quantity, note, reason_code, $from, $by, $at, basis, safety FROM scenario_forecast WHERE scenario_id = $scenario ORDER BY id
            """, ("$scenario", scenario), ("$from", PlannersSql.Text(from)), ("$by", by), ("$at", PlannersSql.Now()));
        return [.. Forecasts().Where(f => f.ScenarioId == scenario)];
    }

    /// <summary>Every production forecast, newest first.</summary>
    public List<ProductionForecast> Forecasts()
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command("""
            SELECT f.id, f.scenario_id, s.name, f.ITEMNUM, f.Warehouse, f.month_from, f.month_to, f.quantity, f.note, f.reason_code, f.valid_from, f.ended_on, f.end_note, f.safety, f.basis
            FROM production_forecast f JOIN scenario s ON s.id = f.scenario_id ORDER BY f.id DESC
            """);
        return command.Rows(r =>
        {
            DateOnly until = ScenarioStore.MonthEnd(ScenarioStore.MonthStart(r.GetString(6)));
            return new ProductionForecast(r.GetInt64(0), r.GetInt64(1), r.GetString(2),
                new(r.GetString(3), r.GetString(4), ScenarioStore.MonthStart(r.GetString(5)), until, r.GetDouble(7), $"scenario '{r.GetString(2)}' until {until:yyyy-MM-dd}: {r.GetString(8)}", r.TextOrNull(9), r.NumberOrNull(13), ForecastBasis.Parse(r.TextOrNull(14))),
                r.GetString(8), PlannersSql.Date(r.GetString(10)), r.TextOrNull(11) is string ended ? PlannersSql.Date(ended) : null, r.TextOrNull(12));
        });
    }

    /// <summary>The production forecasts a run as of <paramref name="asOf"/> takes, the newest first: of a month two of them cover, it counts.</summary>
    public List<ForecastAdjustment> ForecastsOn(DateOnly asOf) => [.. Forecasts().Where(f => f.ValidOn(asOf)).Select(f => f.Forecast)];

    /// <summary>Ends the forecasts early, all or none: those of one entry, month after month.</summary>
    /// <exception cref="ArgumentException">It does not say why, or there is no such reason.</exception>
    /// <exception cref="InvalidOperationException">One of them is not there, or ended already.</exception>
    public void EndForecasts(IReadOnlyList<long> ids, DateOnly on, string by, string? note, string? reason = null)
    {
        note = new InputReasons(_file.Path).Say(InputReasons.End, reason, note) ?? throw new ArgumentException("A reason is required to end a forecast.");
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        foreach (long id in ids)
            if (connection.Run("UPDATE production_forecast SET ended_on = $on, ended_by = $by, end_note = $note, end_reason_code = $reason WHERE id = $id AND ended_on IS NULL",
                    ("$on", PlannersSql.Text(on)), ("$by", by), ("$note", note), ("$reason", reason), ("$id", id)) == 0)
                throw new InvalidOperationException($"Active forecast {id} does not exist.");
        transaction.Commit();
    }

    /// <summary>Ends a production forecast early: runs as of <paramref name="on"/> and after forecast the item by its history again.</summary>
    /// <exception cref="ArgumentException">It does not say why, or there is no such reason.</exception>
    /// <exception cref="InvalidOperationException">There is no such forecast, or it is ended already.</exception>
    public void EndForecast(long id, DateOnly on, string by, string? note, string? reason = null) => EndForecasts([id], on, by, note, reason);

    /// <summary>Ends a production priority early: runs as of <paramref name="on"/> and after no longer take it.</summary>
    /// <exception cref="InvalidOperationException">There is no such priority, or it is ended already.</exception>
    public void EndPriority(long id, DateOnly on, string by, string note)
    {
        if (string.IsNullOrWhiteSpace(note)) throw new ArgumentException("A reason is required to end a priority.", nameof(note));
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command("UPDATE production_priority SET ended_on = $on, ended_by = $by, end_note = $note WHERE id = $id AND ended_on IS NULL",
            ("$on", PlannersSql.Text(on)), ("$by", by), ("$note", note.Trim()), ("$id", id));
        if (command.ExecuteNonQuery() == 0) throw new InvalidOperationException($"Active priority {id} does not exist.");
    }

    /// <summary>Ends an override early: runs as of <paramref name="on"/> and after no longer take it.</summary>
    /// <param name="reason">The reason chosen (<see cref="InputReasons.End"/>), which gives the note its words; none where only a note is given.</param>
    /// <exception cref="ArgumentException">It does not say why, or there is no such reason.</exception>
    /// <exception cref="InvalidOperationException">There is no such override, or it is ended already.</exception>
    public void End(long id, DateOnly on, string by, string? note, string? reason = null)
    {
        note = new InputReasons(_file.Path).Say(InputReasons.End, reason, note);
        if (string.IsNullOrWhiteSpace(note)) throw new ArgumentException("A reason is required to end an override.", nameof(note));
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command("UPDATE production_override SET ended_on = $on, ended_by = $by, end_note = $note, end_reason_code = $reason WHERE id = $id AND ended_on IS NULL",
            ("$on", PlannersSql.Text(on)), ("$by", by), ("$note", note.Trim()), ("$reason", reason), ("$id", id));
        if (command.ExecuteNonQuery() == 0) throw new InvalidOperationException($"Active override {id} does not exist.");
        // A safety stock floor ended: the ERP is asked at once to clear what it was asked to hold.
        new ChangeRequests(_file.Path).ClearEndedFloors(on, by);
    }
}
