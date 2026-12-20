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
public sealed partial class ScenarioStore
{
    public const string Draft = "draft", Computed = "computed", Discarded = "discarded";

    /// <summary>The state of a scenario whose run was published (<see cref="Published"/>): kept as it was, as a record.</summary>
    public const string PublishedState = "published";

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

    /// <summary>A new scenario, in draft, without overlays.</summary>
    /// <exception cref="ArgumentException">The name is empty, a number (ids are), or taken.</exception>
    public Scenario Create(string name, string? note, string createdBy)
    {
        name = name.Trim();
        if (name.Length == 0) throw new ArgumentException("A scenario has a name.", nameof(name));
        if (name.All(char.IsAsciiDigit)) throw new ArgumentException($"{name} is a number, as ids are: name it in words.", nameof(name));
        if (string.IsNullOrWhiteSpace(createdBy)) throw new ArgumentException("A scenario is made by someone.", nameof(createdBy));
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command("""
            INSERT INTO scenario (name, note, state, created_by, created_at, changed_at) VALUES ($name, $note, 'draft', $by, $at, $at)
            ON CONFLICT (name) DO NOTHING RETURNING id
            """, ("$name", name), ("$note", PlannersSql.Trimmed(note)), ("$by", createdBy), ("$at", PlannersSql.Now()));
        if (command.ExecuteScalar() is not long id) throw new ArgumentException($"There is a scenario {name} already.", nameof(name));
        return Find(id);
    }

    /// <summary>The scenarios, newest first; the discarded too with <paramref name="discarded"/>.</summary>
    public List<Scenario> List(bool discarded = false) =>
        Query(discarded ? "" : $"WHERE state <> '{Discarded}'");

    /// <summary>A scenario by its id or its name; null where there is none.</summary>
    public Scenario? Find(string idOrName) =>
        Query("WHERE id = $id OR name = $name",
            ("$id", long.TryParse(idOrName, NumberStyles.None, CultureInfo.InvariantCulture, out long id) ? id : -1), ("$name", idOrName.Trim())).FirstOrDefault();

    private Scenario Find(long id) => Find(id.ToString(CultureInfo.InvariantCulture)) ?? throw new InvalidOperationException($"There is no scenario {id}.");

    private List<Scenario> Query(string where, params (string Name, object? Value)[] values)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command($"""
            SELECT id, name, note, CASE WHEN p.scenario_id IS NULL THEN state ELSE '{PublishedState}' END, created_by, created_at, changed_at
            FROM scenario LEFT JOIN scenario_publish p ON p.scenario_id = scenario.id {where} ORDER BY id DESC
            """, values);
        return command.Rows(r => new Scenario(r.GetInt64(0), r.GetString(1), r.TextOrNull(2), r.GetString(3), r.GetString(4), PlannersSql.Time(r.GetString(5)), PlannersSql.Time(r.GetString(6))));
    }

    /// <summary>A scenario's overlays, in the order set.</summary>
    public List<KeptOverlay> Overlays(long scenario)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command("""
            SELECT id, table_name, ITEMNUM, Warehouse, VendorCode, TransportMode, column_name, value, note, set_by, set_at, reason_code
            FROM scenario_overlay WHERE scenario_id = $id ORDER BY id
            """, ("$id", scenario));
        return command.Rows(r => new KeptOverlay(r.GetInt64(0), new(r.GetString(1), r.TextOrNull(2), r.TextOrNull(3), r.TextOrNull(4), r.TextOrNull(5), r.GetString(6), r.GetString(7), r.TextOrNull(8), r.TextOrNull(11)), r.GetString(9), PlannersSql.Time(r.GetString(10))));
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

        int added = 0;
        Edit(scenario, connection =>
        {
            foreach (ScenarioOverlay o in overlays)
            {
                if (!RemoveCell(connection, scenario, o)) added++;
                connection.Run("""
                    INSERT INTO scenario_overlay (scenario_id, table_name, ITEMNUM, Warehouse, VendorCode, TransportMode, column_name, value, note, set_by, set_at, reason_code)
                    VALUES ($id, $table, $item, $warehouse, $vendor, $mode, $column, $value, $note, $by, $at, $reason)
                    """, [.. Cell(scenario, o), ("$value", o.Value.Trim()), ("$note", PlannersSql.Trimmed(o.Note)), ("$by", setBy), ("$at", PlannersSql.Now()), ("$reason", o.ReasonCode)]);
            }
            return true;
        });
        return added;
    }

    /// <summary>Removes cells of a scenario (by table, key and column; the value is not compared); it goes back to draft.</summary>
    /// <returns>The cells removed.</returns>
    public int Remove(long scenario, IReadOnlyList<ScenarioOverlay> cells)
    {
        int removed = 0;
        Edit(scenario, connection => (removed = cells.Count(o => RemoveCell(connection, scenario, o))) > 0);
        return removed;
    }

    private static bool RemoveCell(SqliteConnection connection, long scenario, ScenarioOverlay o) => connection.Run("""
        DELETE FROM scenario_overlay WHERE scenario_id = $id AND table_name = $table AND column_name = $column
          AND ITEMNUM IS $item AND Warehouse IS $warehouse AND VendorCode IS $vendor AND TransportMode IS $mode
        """, Cell(scenario, o)) > 0;

    private static (string Name, object? Value)[] Cell(long scenario, ScenarioOverlay o) =>
    [
        ("$id", scenario), ("$table", o.Table), ("$column", o.Column), ("$item", o.ITEMNUM?.Trim()), ("$warehouse", o.Warehouse?.Trim()), ("$vendor", o.VendorCode?.Trim()),
        ("$mode", o.TransportMode?.Trim()),
    ];

    /// <summary>Changes what is in a scenario neither discarded nor published, all or nothing: back to draft where <paramref name="change"/> says it changed something.</summary>
    /// <returns>Whether it did.</returns>
    private bool Edit(long scenario, Func<SqliteConnection, bool> change)
    {
        Open(scenario);
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        bool changed = change(connection);
        if (changed) Mark(connection, scenario, Draft);
        transaction.Commit();
        return changed;
    }

    private static void Mark(SqliteConnection connection, long scenario, string state) =>
        connection.Run("UPDATE scenario SET state = $state, changed_at = $at WHERE id = $id", ("$state", state), ("$at", PlannersSql.Now()), ("$id", scenario));

    /// <summary>The scenario, which is there, neither discarded nor published.</summary>
    private Scenario Open(long scenario)
    {
        Scenario found = Find(scenario);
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
        connection.Run("""
            INSERT INTO scenario_publish (scenario_id, base_day, tables_moved, published_by, published_at) VALUES ($id, $day, $moved, $by, $at)
            """, ("$id", scenario), ("$day", PlannersSql.Text(run.BaseDay)), ("$moved", tablesMoved), ("$by", publishedBy), ("$at", PlannersSql.Now()));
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
        Edit(scenario, _ => true);
        return Find(scenario);
    }

    /// <summary>
    /// Records a scenario's run (in place of the one before): its base day and the snapshot of main each table started
    /// from. The scenario is computed, unless its overlays changed since <paramref name="overlaysAt"/>, when the run began.
    /// </summary>
    public void Ran(long scenario, DateTime overlaysAt, ScenarioRun run)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        Scenario now = Find(scenario);
        connection.Run("DELETE FROM scenario_run WHERE scenario_id = $id", ("$id", scenario));
        foreach (var (table, snapshot) in run.MainSnapshots)
        {
            connection.Run("""
                INSERT INTO scenario_run (scenario_id, table_name, base_day, main_snapshot, run_by, run_at) VALUES ($id, $table, $day, $snapshot, $by, $at)
                """,
                ("$id", scenario), ("$table", table), ("$day", PlannersSql.Text(run.BaseDay)), ("$snapshot", snapshot), ("$by", run.RunBy), ("$at", PlannersSql.Text(run.RunAt)));
        }
        if (now.State != Discarded && now.ChangedAt <= overlaysAt) Mark(connection, scenario, Computed);
        transaction.Commit();
    }

    /// <summary>The scenario's last run; null where it has not run.</summary>
    public ScenarioRun? LastRun(long scenario)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command("SELECT table_name, base_day, main_snapshot, run_by, run_at FROM scenario_run WHERE scenario_id = $id ORDER BY table_name",
            ("$id", scenario));
        using SqliteDataReader r = command.ExecuteReader();
        Dictionary<string, long?> snapshots = [];
        DateOnly day = default;
        string by = "";
        DateTime at = default;
        while (r.Read())
        {
            snapshots[r.GetString(0)] = r.LongOrNull(2);
            day = PlannersSql.Date(r.GetString(1));
            by = r.GetString(3);
            at = PlannersSql.Time(r.GetString(4));
        }
        return snapshots.Count == 0 ? null : new(day, snapshots, by, at);
    }

    /// <summary>Gives a scenario up: kept with its overlays, as a record; its branch is the caller's to drop.</summary>
    public void Discard(long scenario)
    {
        Open(scenario);
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        Mark(connection, scenario, Discarded);
        transaction.Commit();
    }
}
