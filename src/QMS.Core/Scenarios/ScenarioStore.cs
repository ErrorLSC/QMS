using System.Globalization;
using Microsoft.Data.Sqlite;
using Polars.CSharp.Linq;
using Polars.CSharp;
using QMS.Core.Decisions;
using QMS.Core.Storage;

namespace QMS.Core.Scenarios;

/// <summary>
/// A what-if scenario: master-data cells laid over the ERP's for a run of its own (<see cref="ScenarioOverlay"/>).
/// <paramref name="State"/>: <see cref="ScenarioStore.Draft"/> until run, <see cref="ScenarioStore.Computed"/> when its run
/// is that of its overlays, <see cref="ScenarioStore.Discarded"/> when given up (kept, as a record).
/// </summary>
public sealed record Scenario(long Id, string Name, string? Note, string State, string CreatedBy, DateTime CreatedAt, DateTime ChangedAt)
{
    /// <summary>The lake branch its run writes: never published.</summary>
    public string Branch => ScenarioStore.Branch(Id);
}

/// <summary>An overlay as kept: who set it, when.</summary>
public sealed record KeptOverlay(long Id, ScenarioOverlay Overlay, string SetBy, DateTime SetAt);

/// <summary>
/// A scenario's run: the day planned as of (main's newest published day then) and, by table, the snapshot of main it
/// started from (null where main had none): its base, against which it is compared, and by which a later main shows it old.
/// </summary>
public sealed record ScenarioRun(DateOnly BaseDay, IReadOnlyDictionary<string, long?> MainSnapshots, string RunBy, DateTime RunAt);

/// <summary>
/// The planners' what-if scenarios in their SQLite file (<see cref="OverridesFile"/>, next to their decisions): a scenario,
/// its overlays (one a cell, set again in place) and its run's base. Changing the overlays of a computed scenario puts it
/// back to draft in the same transaction: its run no longer shows them.
/// </summary>
public sealed class ScenarioStore
{
    public const string Draft = "draft", Computed = "computed", Discarded = "discarded";

    /// <summary>The state of a scenario whose run was published (<see cref="Published"/>): kept as it was, as a record.</summary>
    public const string PublishedState = "published";

    private const string DateFormat = "yyyy-MM-dd", TimeFormat = "yyyy-MM-dd HH:mm:ss.fff";

    /// <summary>The scenarios' part of the file's schema: its second migration. Never edit it: add the next.</summary>
    public const string Schema = """
        CREATE TABLE scenario (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL UNIQUE CHECK (trim(name) <> '' AND name GLOB '*[^0-9]*'),
            note TEXT,
            state TEXT NOT NULL CHECK (state IN ('draft', 'computed', 'discarded')),
            created_by TEXT NOT NULL CHECK (created_by <> ''),
            created_at TEXT NOT NULL,
            changed_at TEXT NOT NULL
        ) STRICT;
        CREATE TABLE scenario_overlay (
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
                    AND column_name IN ('TransportLeadTimeDays', 'IS_ACTIVE')))
        ) STRICT;
        CREATE UNIQUE INDEX scenario_overlay_cell ON scenario_overlay (
            scenario_id, table_name, coalesce(ITEMNUM, ''), coalesce(Warehouse, ''), coalesce(VendorCode, ''), coalesce(TransportMode, ''), column_name);
        CREATE TABLE scenario_run (
            scenario_id INTEGER NOT NULL REFERENCES scenario (id),
            table_name TEXT NOT NULL,
            base_day TEXT NOT NULL CHECK (base_day GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            main_snapshot INTEGER,
            run_by TEXT NOT NULL CHECK (run_by <> ''),
            run_at TEXT NOT NULL,
            PRIMARY KEY (scenario_id, table_name)
        ) STRICT;
        """;

    /// <summary>The lake branch a scenario's run writes.</summary>
    public static string Branch(long id) => $"scenario-{id}";

    private readonly OverridesFile _file;

    public string Path => _file.Path;

    /// <summary>Opens the planners' file, made if it is not there, its schema brought up to date.</summary>
    public ScenarioStore(string path) => _file = new OverridesFile(path);

    private static string Now() => DateTime.UtcNow.ToString(TimeFormat, CultureInfo.InvariantCulture);

    private static DateTime Time(string text) =>
        DateTime.SpecifyKind(DateTime.ParseExact(text, TimeFormat, CultureInfo.InvariantCulture), DateTimeKind.Utc);

    /// <summary>A new scenario, in draft, without overlays.</summary>
    /// <exception cref="ArgumentException">The name is empty, a number (ids are), or taken.</exception>
    public Scenario Create(string name, string? note, string createdBy)
    {
        name = name.Trim();
        if (name.Length == 0) throw new ArgumentException("A scenario has a name.", nameof(name));
        if (name.All(char.IsAsciiDigit)) throw new ArgumentException($"{name} is a number, as ids are: name it in words.", nameof(name));
        if (string.IsNullOrWhiteSpace(createdBy)) throw new ArgumentException("A scenario is made by someone.", nameof(createdBy));
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = """
            INSERT INTO scenario (name, note, state, created_by, created_at, changed_at) VALUES ($name, $note, 'draft', $by, $at, $at)
            ON CONFLICT (name) DO NOTHING RETURNING id
            """;
        command.Parameters.AddWithValue("$name", name);
        command.Parameters.AddWithValue("$note", string.IsNullOrWhiteSpace(note) ? DBNull.Value : note.Trim());
        command.Parameters.AddWithValue("$by", createdBy);
        command.Parameters.AddWithValue("$at", Now());
        if (command.ExecuteScalar() is not long id) throw new ArgumentException($"There is a scenario {name} already.", nameof(name));
        return Find(id.ToString(CultureInfo.InvariantCulture))!;
    }

    /// <summary>The scenarios, newest first; the discarded too with <paramref name="discarded"/>.</summary>
    public List<Scenario> List(bool discarded = false) =>
        Query(discarded ? "" : $"WHERE state <> '{Discarded}'", _ => { });

    /// <summary>A scenario by its id or its name; null where there is none.</summary>
    public Scenario? Find(string idOrName) =>
        Query("WHERE id = $id OR name = $name", p =>
        {
            p.AddWithValue("$id", long.TryParse(idOrName, NumberStyles.None, CultureInfo.InvariantCulture, out long id) ? id : -1);
            p.AddWithValue("$name", idOrName.Trim());
        }).FirstOrDefault();

    private List<Scenario> Query(string where, Action<SqliteParameterCollection> parameters)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = $"""
            SELECT id, name, note, CASE WHEN p.scenario_id IS NULL THEN state ELSE '{PublishedState}' END, created_by, created_at, changed_at
            FROM scenario LEFT JOIN scenario_publish p ON p.scenario_id = scenario.id {where} ORDER BY id DESC
            """;
        parameters(command.Parameters);
        using SqliteDataReader r = command.ExecuteReader();
        List<Scenario> found = [];
        while (r.Read())
            found.Add(new(r.GetInt64(0), r.GetString(1), r.IsDBNull(2) ? null : r.GetString(2), r.GetString(3), r.GetString(4), Time(r.GetString(5)), Time(r.GetString(6))));
        return found;
    }

    /// <summary>A scenario's overlays, in the order set.</summary>
    public List<KeptOverlay> Overlays(long scenario)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = """
            SELECT id, table_name, ITEMNUM, Warehouse, VendorCode, TransportMode, column_name, value, note, set_by, set_at, reason_code
            FROM scenario_overlay WHERE scenario_id = $id ORDER BY id
            """;
        command.Parameters.AddWithValue("$id", scenario);
        using SqliteDataReader r = command.ExecuteReader();
        List<KeptOverlay> found = [];
        string? Text(int i) => r.IsDBNull(i) ? null : r.GetString(i);
        while (r.Read())
            found.Add(new(r.GetInt64(0), new(r.GetString(1), Text(2), Text(3), Text(4), Text(5), r.GetString(6), r.GetString(7), Text(8), Text(11)), r.GetString(9), Time(r.GetString(10))));
        return found;
    }

    /// <summary>
    /// Sets cells of a scenario, all or none: each checked against the master data of <paramref name="warehouse"/>
    /// (<see cref="Scenarios.Overlays.Check"/>), a reason chosen is one of the list and gives the note its words
    /// (<see cref="InputReasons.Say"/>), a cell set before takes the new value. The scenario goes back to draft.
    /// </summary>
    /// <returns>The cells set that were not set before.</returns>
    /// <exception cref="OverlayException">Some overlays break the rules: every one is named, none is set.</exception>
    /// <exception cref="InvalidOperationException">The scenario is discarded, or there is none.</exception>
    public int Set(long scenario, IReadOnlyList<ScenarioOverlay> overlays, ITableStore warehouse, string setBy)
    {
        if (string.IsNullOrWhiteSpace(setBy)) throw new ArgumentException("An overlay is set by someone.", nameof(setBy));
        Open(scenario);
        List<string> problems = [];
        InputReasons reasons = new(Path);
        List<ScenarioOverlay> said = [];
        foreach (ScenarioOverlay o in overlays)
            try { said.Add(o with { Note = reasons.Say(InputReasons.UseOf(o), o.ReasonCode, o.Note) }); }
            catch (ArgumentException e) { problems.Add($"{o.Cell}: {e.Message}"); }
        overlays = said;
        problems.AddRange(Scenarios.Overlays.Check(overlays, warehouse));
        if (problems.Count > 0) throw new OverlayException(problems);

        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        int added = 0;
        string at = Now();
        foreach (ScenarioOverlay o in overlays)
        {
            using SqliteCommand remove = connection.CreateCommand();
            remove.Transaction = transaction;
            remove.CommandText = """
                DELETE FROM scenario_overlay WHERE scenario_id = $id AND table_name = $table AND column_name = $column
                  AND ITEMNUM IS $item AND Warehouse IS $warehouse AND VendorCode IS $vendor AND TransportMode IS $mode
                """;
            Cell(remove.Parameters, scenario, o);
            bool before = remove.ExecuteNonQuery() > 0;

            using SqliteCommand insert = connection.CreateCommand();
            insert.Transaction = transaction;
            insert.CommandText = """
                INSERT INTO scenario_overlay (scenario_id, table_name, ITEMNUM, Warehouse, VendorCode, TransportMode, column_name, value, note, set_by, set_at, reason_code)
                VALUES ($id, $table, $item, $warehouse, $vendor, $mode, $column, $value, $note, $by, $at, $reason)
                """;
            Cell(insert.Parameters, scenario, o);
            insert.Parameters.AddWithValue("$value", o.Value.Trim());
            insert.Parameters.AddWithValue("$note", string.IsNullOrWhiteSpace(o.Note) ? DBNull.Value : o.Note.Trim());
            insert.Parameters.AddWithValue("$reason", (object?)o.ReasonCode ?? DBNull.Value);
            insert.Parameters.AddWithValue("$by", setBy);
            insert.Parameters.AddWithValue("$at", at);
            insert.ExecuteNonQuery();
            if (!before) added++;
        }
        Changed(connection, transaction, scenario, Draft, at);
        transaction.Commit();
        return added;
    }

    /// <summary>Removes cells of a scenario (by table, key and column; the value is not compared); it goes back to draft.</summary>
    /// <returns>The cells removed.</returns>
    public int Remove(long scenario, IReadOnlyList<ScenarioOverlay> cells)
    {
        Open(scenario);
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        int removed = 0;
        foreach (ScenarioOverlay o in cells)
        {
            using SqliteCommand remove = connection.CreateCommand();
            remove.Transaction = transaction;
            remove.CommandText = """
                DELETE FROM scenario_overlay WHERE scenario_id = $id AND table_name = $table AND column_name = $column
                  AND ITEMNUM IS $item AND Warehouse IS $warehouse AND VendorCode IS $vendor AND TransportMode IS $mode
                """;
            Cell(remove.Parameters, scenario, o);
            removed += remove.ExecuteNonQuery();
        }
        if (removed > 0) Changed(connection, transaction, scenario, Draft, Now());
        transaction.Commit();
        return removed;
    }

    private static void Cell(SqliteParameterCollection p, long scenario, ScenarioOverlay o)
    {
        p.AddWithValue("$id", scenario);
        p.AddWithValue("$table", o.Table);
        p.AddWithValue("$column", o.Column);
        p.AddWithValue("$item", (object?)o.ITEMNUM?.Trim() ?? DBNull.Value);
        p.AddWithValue("$warehouse", (object?)o.Warehouse?.Trim() ?? DBNull.Value);
        p.AddWithValue("$vendor", (object?)o.VendorCode?.Trim() ?? DBNull.Value);
        p.AddWithValue("$mode", (object?)o.TransportMode?.Trim() ?? DBNull.Value);
    }

    private static void Changed(SqliteConnection connection, SqliteTransaction transaction, long scenario, string state, string at)
    {
        using SqliteCommand command = connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = "UPDATE scenario SET state = $state, changed_at = $at WHERE id = $id";
        command.Parameters.AddWithValue("$state", state);
        command.Parameters.AddWithValue("$at", at);
        command.Parameters.AddWithValue("$id", scenario);
        command.ExecuteNonQuery();
    }

    /// <summary>The scenario, which is there, neither discarded nor published.</summary>
    private Scenario Open(long scenario)
    {
        Scenario found = Find(scenario.ToString(CultureInfo.InvariantCulture)) ?? throw new InvalidOperationException($"There is no scenario {scenario}.");
        if (found.State == Discarded) throw new InvalidOperationException($"Scenario {found.Name} is discarded: it is kept as it was.");
        if (found.State == PublishedState) throw new InvalidOperationException($"Scenario {found.Name} is published: it is kept as it was (a new scenario changes it).");
        return found;
    }

    /// <summary>
    /// The scenarios' publishing, the file's sixth migration: a scenario published is a record (who, when, its day), its
    /// cells then frozen. Never edit it: add the next.
    /// </summary>
    public const string PublishSchema = """
        CREATE TABLE scenario_publish (
            scenario_id INTEGER PRIMARY KEY REFERENCES scenario (id),
            base_day TEXT NOT NULL CHECK (base_day GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            tables_moved INTEGER NOT NULL CHECK (tables_moved >= 0),
            published_by TEXT NOT NULL CHECK (published_by <> ''),
            published_at TEXT NOT NULL
        ) STRICT;
        CREATE TRIGGER scenario_publish_kept BEFORE UPDATE ON scenario_publish BEGIN SELECT RAISE(ABORT, 'a publish is a record: it never changes'); END;
        CREATE TRIGGER scenario_publish_never_undone BEFORE DELETE ON scenario_publish BEGIN SELECT RAISE(ABORT, 'a publish is a record: it is never undone'); END;
        CREATE TRIGGER scenario_overlay_frozen_insert BEFORE INSERT ON scenario_overlay
            WHEN EXISTS (SELECT 1 FROM scenario_publish WHERE scenario_id = NEW.scenario_id)
            BEGIN SELECT RAISE(ABORT, 'the scenario is published: its cells are kept as they were'); END;
        CREATE TRIGGER scenario_overlay_frozen_update BEFORE UPDATE ON scenario_overlay
            WHEN EXISTS (SELECT 1 FROM scenario_publish WHERE scenario_id = OLD.scenario_id)
            BEGIN SELECT RAISE(ABORT, 'the scenario is published: its cells are kept as they were'); END;
        CREATE TRIGGER scenario_overlay_frozen_delete BEFORE DELETE ON scenario_overlay
            WHEN EXISTS (SELECT 1 FROM scenario_publish WHERE scenario_id = OLD.scenario_id)
            BEGIN SELECT RAISE(ABORT, 'the scenario is published: its cells are kept as they were'); END;
        """;

    /// <summary>
    /// Records a scenario's run published (<see cref="ScenarioLake.Publish"/>): the scenario is published from then on, its
    /// cells frozen. Only a computed scenario, its run the one recorded, is published.
    /// </summary>
    /// <exception cref="InvalidOperationException">The scenario is not computed (a draft, discarded or published), or has no run.</exception>
    public void Published(long scenario, ScenarioRun run, int tablesMoved, string publishedBy)
    {
        if (string.IsNullOrWhiteSpace(publishedBy)) throw new ArgumentException("A scenario is published by someone.", nameof(publishedBy));
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = """
            INSERT INTO scenario_publish (scenario_id, base_day, tables_moved, published_by, published_at) VALUES ($id, $day, $moved, $by, $at)
            """;
        command.Parameters.AddWithValue("$id", scenario);
        command.Parameters.AddWithValue("$day", run.BaseDay.ToString(DateFormat, CultureInfo.InvariantCulture));
        command.Parameters.AddWithValue("$moved", tablesMoved);
        command.Parameters.AddWithValue("$by", publishedBy);
        command.Parameters.AddWithValue("$at", Now());
        command.ExecuteNonQuery();
    }

    /// <summary>
    /// The file's twenty-fifth migration: the planners' own forecasts of a scenario, pieces a month from one month to another,
    /// and those a published one leaves in production until their last month is over; frozen and kept as the priorities are.
    /// Never edit it: add the next.
    /// </summary>
    public const string ForecastSchema = """
        CREATE TABLE scenario_forecast (
            id INTEGER PRIMARY KEY,
            scenario_id INTEGER NOT NULL REFERENCES scenario (id),
            ITEMNUM TEXT NOT NULL CHECK (trim(ITEMNUM) <> ''),
            Warehouse TEXT NOT NULL CHECK (trim(Warehouse) <> ''),
            month_from TEXT NOT NULL CHECK (month_from GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]'),
            month_to TEXT NOT NULL CHECK (month_to GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]' AND month_to >= month_from),
            quantity REAL NOT NULL CHECK (quantity >= 0),
            note TEXT NOT NULL CHECK (trim(note) <> ''),
            reason_code TEXT,
            set_by TEXT NOT NULL CHECK (set_by <> ''),
            set_at TEXT NOT NULL
        ) STRICT;
        CREATE UNIQUE INDEX scenario_forecast_month ON scenario_forecast (scenario_id, ITEMNUM, Warehouse, month_from);
        CREATE TRIGGER scenario_forecast_frozen_insert BEFORE INSERT ON scenario_forecast
            WHEN EXISTS (SELECT 1 FROM scenario_publish WHERE scenario_id = NEW.scenario_id)
            BEGIN SELECT RAISE(ABORT, 'the scenario is published: its forecasts are kept as they were'); END;
        CREATE TRIGGER scenario_forecast_frozen_update BEFORE UPDATE ON scenario_forecast
            WHEN EXISTS (SELECT 1 FROM scenario_publish WHERE scenario_id = OLD.scenario_id)
            BEGIN SELECT RAISE(ABORT, 'the scenario is published: its forecasts are kept as they were'); END;
        CREATE TRIGGER scenario_forecast_frozen_delete BEFORE DELETE ON scenario_forecast
            WHEN EXISTS (SELECT 1 FROM scenario_publish WHERE scenario_id = OLD.scenario_id)
            BEGIN SELECT RAISE(ABORT, 'the scenario is published: its forecasts are kept as they were'); END;
        CREATE TABLE production_forecast (
            id INTEGER PRIMARY KEY,
            scenario_id INTEGER NOT NULL REFERENCES scenario_publish (scenario_id),
            ITEMNUM TEXT NOT NULL CHECK (trim(ITEMNUM) <> ''),
            Warehouse TEXT NOT NULL CHECK (trim(Warehouse) <> ''),
            month_from TEXT NOT NULL CHECK (month_from GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]'),
            month_to TEXT NOT NULL CHECK (month_to GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]' AND month_to >= month_from),
            quantity REAL NOT NULL CHECK (quantity >= 0),
            note TEXT NOT NULL CHECK (trim(note) <> ''),
            reason_code TEXT,
            valid_from TEXT NOT NULL CHECK (valid_from GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            created_by TEXT NOT NULL CHECK (created_by <> ''),
            created_at TEXT NOT NULL,
            ended_on TEXT CHECK (ended_on IS NULL OR ended_on GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            ended_by TEXT,
            end_note TEXT,
            end_reason_code TEXT,
            CHECK ((ended_on IS NULL) = (ended_by IS NULL) AND (ended_on IS NULL) = (end_note IS NULL))
        ) STRICT;
        CREATE TRIGGER production_forecast_ended_once BEFORE UPDATE ON production_forecast WHEN OLD.ended_on IS NOT NULL
            BEGIN SELECT RAISE(ABORT, 'a forecast ended is kept as it was'); END;
        CREATE TRIGGER production_forecast_kept BEFORE DELETE ON production_forecast
            BEGIN SELECT RAISE(ABORT, 'a forecast is a record: it is never deleted'); END;
        INSERT INTO input_reason (use, code, label, needs_note, sort) VALUES
            ('forecast', 'project', 'A project or campaign of a customer', 0, 10),
            ('forecast', 'customer_word', 'A customer said so', 0, 20),
            ('forecast', 'new_customer', 'A new customer', 0, 30),
            ('forecast', 'customer_lost', 'A customer lost or buying elsewhere', 0, 40),
            ('forecast', 'price', 'A change of price', 0, 50),
            ('forecast', 'one_off', 'The history has orders that will not come again', 0, 60),
            ('forecast', 'phase_out', 'The product is phased out', 0, 70),
            ('forecast', 'other', 'Other', 1, 90)
        ON CONFLICT (use, code) DO NOTHING;
        """;

    private const string MonthFormat = "yyyy-MM";

    internal static string Month(DateOnly day) => day.ToString(MonthFormat, CultureInfo.InvariantCulture);

    internal static DateOnly MonthStart(string text) => DateOnly.ParseExact(text + "-01", DateFormat, CultureInfo.InvariantCulture);

    internal static DateOnly MonthEnd(DateOnly day) => new(day.Year, day.Month, DateTime.DaysInMonth(day.Year, day.Month));

    /// <summary>
    /// Sets the planner's own forecast of an item at a warehouse in the scenario: <paramref name="quantity"/> pieces in each
    /// month from that of <paramref name="from"/> to that of <paramref name="to"/> (the same months again: the new one). The
    /// scenario goes back to draft.
    /// </summary>
    /// <param name="reason">The reason chosen (<see cref="InputReasons.Forecast"/>), which gives the note its words.</param>
    /// <param name="lake">The published forecast it is to take the place of; without it, that there is one is not looked at.</param>
    /// <exception cref="ArgumentException">It is not whole, overlaps another of the item, says no reason, or there is no forecast to adjust.</exception>
    public void SetForecast(long scenario, string item, string warehouse, DateOnly from, DateOnly to, double quantity, string? note, string setBy, string? reason = null, PlanLake? lake = null)
    {
        (item, warehouse) = (item?.Trim() ?? "", warehouse?.Trim() ?? "");
        if (item == "" || warehouse == "") throw new ArgumentException("A forecast is of an item at a warehouse.");
        if (Month(to).CompareTo(Month(from), StringComparison.Ordinal) < 0) throw new ArgumentException($"The forecast ends in {Month(to)}, before it begins in {Month(from)}.");
        if (!double.IsFinite(quantity) || quantity < 0) throw new ArgumentException($"A forecast is 0 pieces a month or more, not {quantity}.");
        if (string.IsNullOrWhiteSpace(setBy)) throw new ArgumentException("A forecast is set by someone.", nameof(setBy));
        Open(scenario);
        note = new InputReasons(Path).Say(InputReasons.Forecast, reason, note) ?? throw new ArgumentException("A forecast in place of the statistical one says why.");
        if (lake != null && Demand.ForecastAdjustments.Refusal(lake, item, warehouse, MonthEnd(to)) is string refused) throw new ArgumentException(refused);
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        RemoveForecast(connection, transaction, scenario, item, warehouse, from, to);
        using (SqliteCommand overlaps = Forecast(connection, transaction, scenario, item, warehouse, from, to,
            "SELECT month_from || ' to ' || month_to FROM scenario_forecast WHERE scenario_id = $id AND ITEMNUM = $item AND Warehouse = $warehouse AND month_from <= $to AND month_to >= $from"))
            if (overlaps.ExecuteScalar() is string other) throw new ArgumentException($"Item {item} at warehouse {warehouse} has a forecast of {other} already: take it out, or choose other months.");
        using (SqliteCommand insert = Forecast(connection, transaction, scenario, item, warehouse, from, to, """
            INSERT INTO scenario_forecast (scenario_id, ITEMNUM, Warehouse, month_from, month_to, quantity, note, reason_code, set_by, set_at)
            VALUES ($id, $item, $warehouse, $from, $to, $quantity, $note, $reason, $by, $at)
            """))
        {
            insert.Parameters.AddWithValue("$quantity", quantity);
            insert.Parameters.AddWithValue("$note", note);
            insert.Parameters.AddWithValue("$reason", (object?)reason ?? DBNull.Value);
            insert.Parameters.AddWithValue("$by", setBy);
            insert.Parameters.AddWithValue("$at", Now());
            insert.ExecuteNonQuery();
        }
        Changed(connection, transaction, scenario, Draft, Now());
        transaction.Commit();
    }

    /// <summary>Takes a forecast out of the scenario, named by its item, warehouse and months. False where it had none; else back to draft.</summary>
    public bool UnsetForecast(long scenario, string item, string warehouse, DateOnly from, DateOnly to)
    {
        Open(scenario);
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        bool removed = RemoveForecast(connection, transaction, scenario, item, warehouse, from, to);
        if (removed) Changed(connection, transaction, scenario, Draft, Now());
        transaction.Commit();
        return removed;
    }

    /// <summary>The scenario's own forecasts, in the order set, each saying it is the scenario's.</summary>
    public List<Demand.ForecastAdjustment> Forecasts(long scenario)
    {
        Scenario found = Find(scenario.ToString(CultureInfo.InvariantCulture)) ?? throw new InvalidOperationException($"There is no scenario {scenario}.");
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = "SELECT ITEMNUM, Warehouse, month_from, month_to, quantity, note, reason_code FROM scenario_forecast WHERE scenario_id = $id ORDER BY id";
        command.Parameters.AddWithValue("$id", scenario);
        using SqliteDataReader r = command.ExecuteReader();
        List<Demand.ForecastAdjustment> kept = [];
        while (r.Read())
            kept.Add(new(r.GetString(0), r.GetString(1), MonthStart(r.GetString(2)), MonthEnd(MonthStart(r.GetString(3))), r.GetDouble(4),
                $"scenario '{found.Name}': {r.GetString(5)}", r.IsDBNull(6) ? null : r.GetString(6)));
        return kept;
    }

    private static bool RemoveForecast(SqliteConnection connection, SqliteTransaction transaction, long scenario, string item, string warehouse, DateOnly from, DateOnly to)
    {
        using SqliteCommand remove = Forecast(connection, transaction, scenario, item, warehouse, from, to,
            "DELETE FROM scenario_forecast WHERE scenario_id = $id AND ITEMNUM = $item AND Warehouse = $warehouse AND month_from = $from AND month_to = $to");
        return remove.ExecuteNonQuery() > 0;
    }

    private static SqliteCommand Forecast(SqliteConnection connection, SqliteTransaction transaction, long scenario, string item, string warehouse, DateOnly from, DateOnly to, string sql)
    {
        SqliteCommand command = connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = sql;
        command.Parameters.AddWithValue("$id", scenario);
        command.Parameters.AddWithValue("$item", item);
        command.Parameters.AddWithValue("$warehouse", warehouse);
        command.Parameters.AddWithValue("$from", Month(from));
        command.Parameters.AddWithValue("$to", Month(to));
        return command;
    }

    /// <summary>
    /// Sets a route priority in the scenario (again: the new one), of the routes a match names (a key left empty matches
    /// any): in its run it comes before every other (the manual tier). The scenario goes back to draft.
    /// </summary>
    /// <param name="reason">The reason chosen (<see cref="InputReasons.Priority"/>), which gives the note its words.</param>
    /// <param name="masters">The master data the match has to be of: a name mistyped would match no route, and say nothing.</param>
    /// <exception cref="ArgumentException">The match names nothing, or nothing there is; the priority is below 1; or there is no such reason.</exception>
    public void SetPriority(
        long scenario, string? item, string? warehouse, string? vendor, string? mode, long priority, string? note, string setBy, string? reason = null, ITableStore? masters = null)
    {
        if (new[] { item, warehouse, vendor, mode }.All(string.IsNullOrWhiteSpace)) throw new ArgumentException("A priority names the routes it is of: an item, a warehouse, a vendor or a mode.");
        if (priority < 1) throw new ArgumentException($"Priorities count from 1 (first), not {priority}.", nameof(priority));
        if (string.IsNullOrWhiteSpace(setBy)) throw new ArgumentException("A priority is set by someone.", nameof(setBy));
        Open(scenario);
        note = new InputReasons(Path).Say(InputReasons.Priority, reason, note);
        if (masters != null && Unknown(masters, Trimmed(item), Trimmed(warehouse), Trimmed(vendor), Trimmed(mode)) is string unknown) throw new ArgumentException(unknown);
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        RemovePriority(connection, transaction, scenario, item, warehouse, vendor, mode);
        using (SqliteCommand insert = connection.CreateCommand())
        {
            insert.Transaction = transaction;
            insert.CommandText = """
                INSERT INTO scenario_priority (scenario_id, ITEMNUM, Warehouse, VendorCode, TransportMode, priority, note, set_by, set_at, reason_code)
                VALUES ($id, $item, $warehouse, $vendor, $mode, $priority, $note, $by, $at, $reason)
                """;
            insert.Parameters.AddWithValue("$id", scenario);
            MatchOf(insert.Parameters, item, warehouse, vendor, mode);
            insert.Parameters.AddWithValue("$priority", priority);
            insert.Parameters.AddWithValue("$reason", (object?)reason ?? DBNull.Value);
            insert.Parameters.AddWithValue("$note", string.IsNullOrWhiteSpace(note) ? DBNull.Value : note.Trim());
            insert.Parameters.AddWithValue("$by", setBy);
            insert.Parameters.AddWithValue("$at", Now());
            insert.ExecuteNonQuery();
        }
        Changed(connection, transaction, scenario, Draft, Now());
        transaction.Commit();
    }

    private static string? Trimmed(string? value) => string.IsNullOrWhiteSpace(value) ? null : value.Trim();

    private sealed record KnownItem(string ITEMNUM);

    private sealed record KnownPlace(string ITEMNUM, string Warehouse);

    private sealed record KnownVendor(string VendorCode, string TransportMode);

    /// <summary>What of a match the master data do not have; null where they have it all.</summary>
    private static string? Unknown(ITableStore masters, string? item, string? warehouse, string? vendor, string? mode)
    {
        if (vendor != null || mode != null)
        {
            using DataFrame vendors = masters.Read("VENDOR_MASTER", "VendorCode", "TransportMode");
            if (!vendors.AsQueryable<KnownVendor>().ToList().Any(v => (vendor == null || v.VendorCode == vendor) && (mode == null || v.TransportMode == mode)))
                return $"VENDOR_MASTER has no {string.Join(" by ", new[] { vendor, mode }.Where(k => k != null))}.";
        }
        if (warehouse != null)
        {
            using DataFrame places = masters.Read("IWI", "ITEMNUM", "Warehouse");
            List<KnownPlace> kept = places.AsQueryable<KnownPlace>().Where(p => p.Warehouse == warehouse).ToList();
            if (kept.Count == 0) return $"There is no warehouse {warehouse}.";
            if (item != null && kept.All(p => p.ITEMNUM != item)) return $"Warehouse {warehouse} does not keep item {item}.";
        }
        else if (item != null)
        {
            using DataFrame items = masters.Read("IIM", "ITEMNUM");
            if (items.AsQueryable<KnownItem>().Where(i => i.ITEMNUM == item).ToList().Count == 0) return $"IIM has no item {item}.";
        }
        return null;
    }

    /// <summary>Takes a route priority out of the scenario. False where it had none for that match; else back to draft.</summary>
    public bool UnsetPriority(long scenario, string? item, string? warehouse, string? vendor, string? mode)
    {
        Open(scenario);
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        bool removed = RemovePriority(connection, transaction, scenario, item, warehouse, vendor, mode);
        if (removed) Changed(connection, transaction, scenario, Draft, Now());
        transaction.Commit();
        return removed;
    }

    /// <summary>The scenario's route priorities, of the manual tier, each saying it is the scenario's.</summary>
    public List<Route.RoutePriority> Priorities(long scenario)
    {
        Scenario found = Find(scenario.ToString(CultureInfo.InvariantCulture)) ?? throw new InvalidOperationException($"There is no scenario {scenario}.");
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = "SELECT ITEMNUM, Warehouse, VendorCode, TransportMode, priority, note FROM scenario_priority WHERE scenario_id = $id ORDER BY priority, id";
        command.Parameters.AddWithValue("$id", scenario);
        using SqliteDataReader r = command.ExecuteReader();
        List<Route.RoutePriority> kept = [];
        string? Text(int i) => r.IsDBNull(i) ? null : r.GetString(i);
        while (r.Read())
            kept.Add(new(Text(0), Text(1), Text(2), Text(3), r.GetInt64(4), Route.RoutePriorities.Manual,
                $"scenario '{found.Name}'" + (Text(5) is string note ? $": {note}" : "")));
        return kept;
    }

    private static bool RemovePriority(SqliteConnection connection, SqliteTransaction transaction, long scenario, string? item, string? warehouse, string? vendor, string? mode)
    {
        using SqliteCommand remove = connection.CreateCommand();
        remove.Transaction = transaction;
        remove.CommandText = """
            DELETE FROM scenario_priority WHERE scenario_id = $id AND ITEMNUM IS $item AND Warehouse IS $warehouse AND VendorCode IS $vendor AND TransportMode IS $mode
            """;
        remove.Parameters.AddWithValue("$id", scenario);
        MatchOf(remove.Parameters, item, warehouse, vendor, mode);
        return remove.ExecuteNonQuery() > 0;
    }

    private static void MatchOf(SqliteParameterCollection p, string? item, string? warehouse, string? vendor, string? mode)
    {
        static object Blank(string? value) => string.IsNullOrWhiteSpace(value) ? DBNull.Value : value.Trim();
        p.AddWithValue("$item", Blank(item));
        p.AddWithValue("$warehouse", Blank(warehouse));
        p.AddWithValue("$vendor", Blank(vendor));
        p.AddWithValue("$mode", Blank(mode));
    }

    /// <summary>A computed scenario with a run, ready to publish; refused otherwise, saying why.</summary>
    public (Scenario Scenario, ScenarioRun Run) Publishable(long scenario)
    {
        Scenario found = Open(scenario);
        if (found.State != Computed)
            throw new InvalidOperationException($"Scenario {found.Name} is a draft: its cells changed since it ran, or its run did not finish (qms scenario run {found.Id}).");
        ScenarioRun run = LastRun(scenario) ?? throw new InvalidOperationException($"Scenario {found.Name} has not run (qms scenario run {found.Id}).");
        return (found, run);
    }

    /// <summary>
    /// Marks a scenario's run begun: it is a draft until the run is recorded (<see cref="Ran"/>), so a run that fails
    /// halfway, its branch already reset, never passes for the run before.
    /// </summary>
    /// <returns>The scenario as the run begins: give its <see cref="Scenario.ChangedAt"/> to <see cref="Ran"/>.</returns>
    public Scenario Running(long scenario)
    {
        Open(scenario);
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        Changed(connection, transaction, scenario, Draft, Now());
        transaction.Commit();
        return Find(scenario.ToString(CultureInfo.InvariantCulture))!;
    }

    /// <summary>
    /// Records a scenario's run (in place of the one before): its base day and the snapshot of main each table started
    /// from. The scenario is computed, unless its overlays changed since <paramref name="overlaysAt"/>, when the run began.
    /// </summary>
    public void Ran(long scenario, DateTime overlaysAt, ScenarioRun run)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        Scenario now = Find(scenario.ToString(CultureInfo.InvariantCulture)) ?? throw new InvalidOperationException($"There is no scenario {scenario}.");
        using (SqliteCommand clear = connection.CreateCommand())
        {
            clear.Transaction = transaction;
            clear.CommandText = "DELETE FROM scenario_run WHERE scenario_id = $id";
            clear.Parameters.AddWithValue("$id", scenario);
            clear.ExecuteNonQuery();
        }
        foreach (var (table, snapshot) in run.MainSnapshots)
        {
            using SqliteCommand insert = connection.CreateCommand();
            insert.Transaction = transaction;
            insert.CommandText = """
                INSERT INTO scenario_run (scenario_id, table_name, base_day, main_snapshot, run_by, run_at) VALUES ($id, $table, $day, $snapshot, $by, $at)
                """;
            insert.Parameters.AddWithValue("$id", scenario);
            insert.Parameters.AddWithValue("$table", table);
            insert.Parameters.AddWithValue("$day", run.BaseDay.ToString(DateFormat, CultureInfo.InvariantCulture));
            insert.Parameters.AddWithValue("$snapshot", (object?)snapshot ?? DBNull.Value);
            insert.Parameters.AddWithValue("$by", run.RunBy);
            insert.Parameters.AddWithValue("$at", run.RunAt.ToString(TimeFormat, CultureInfo.InvariantCulture));
            insert.ExecuteNonQuery();
        }
        if (now.State != Discarded && now.ChangedAt <= overlaysAt) Changed(connection, transaction, scenario, Computed, Now());
        transaction.Commit();
    }

    /// <summary>The scenario's last run; null where it has not run.</summary>
    public ScenarioRun? LastRun(long scenario)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = "SELECT table_name, base_day, main_snapshot, run_by, run_at FROM scenario_run WHERE scenario_id = $id ORDER BY table_name";
        command.Parameters.AddWithValue("$id", scenario);
        using SqliteDataReader r = command.ExecuteReader();
        Dictionary<string, long?> snapshots = [];
        DateOnly day = default;
        string by = "";
        DateTime at = default;
        while (r.Read())
        {
            snapshots[r.GetString(0)] = r.IsDBNull(2) ? null : r.GetInt64(2);
            day = DateOnly.ParseExact(r.GetString(1), DateFormat, CultureInfo.InvariantCulture);
            by = r.GetString(3);
            at = Time(r.GetString(4));
        }
        return snapshots.Count == 0 ? null : new(day, snapshots, by, at);
    }

    /// <summary>Gives a scenario up: kept with its overlays, as a record; its branch is the caller's to drop.</summary>
    public void Discard(long scenario)
    {
        Open(scenario);
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        Changed(connection, transaction, scenario, Discarded, Now());
        transaction.Commit();
    }
}
