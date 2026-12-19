using System.Globalization;
using Microsoft.Data.Sqlite;
using QMS.Core.Decisions;

namespace QMS.Core.Scenarios;

/// <summary>
/// A value that comes before what is measured in production, from a published scenario: <paramref name="Cell"/> (a
/// mode's transport days), valid for the runs as of <paramref name="From"/> to <paramref name="Until"/>, or ended early.
/// </summary>
public sealed record ProductionOverride(
    long Id, long ScenarioId, string Scenario, ScenarioOverlay Cell, DateOnly From, DateOnly Until, string CreatedBy, DateTime CreatedAt,
    DateOnly? EndedOn, string? EndedBy, string? EndNote)
{
    /// <summary>Whether a run as of <paramref name="asOf"/> takes it.</summary>
    public bool ValidOn(DateOnly asOf) => From <= asOf && asOf <= Until && (EndedOn is not DateOnly ended || asOf < ended);

    /// <summary>Why the value comes before the measured, as the plan shows it (LeadTimeSource).</summary>
    public string Why => $"scenario '{Scenario}' until {Until:yyyy-MM-dd}" + (string.IsNullOrWhiteSpace(Cell.Note) ? "" : $": {Cell.Note.Trim()}");
}

/// <summary>
/// The production overrides published scenarios leave in the planners' file: the cells that compete with the statistics
/// (<see cref="Overlays.Overriding"/>: a mode's transport days) come before what is measured for a while, then the
/// statistics take over again. They are planning decisions, not master data: a validity always (30 days by default, of
/// the runs' as-of days), never a second static master. A planner may end one early, saying why.
/// </summary>
public sealed class ProductionOverrides(string path)
{
    /// <summary>The days an override is valid by default, from the day its scenario was planned as of.</summary>
    public const int DefaultDays = 30;

    /// <summary>The days before its end a run warns of an override ending.</summary>
    public const int WarnDays = 7;

    private const string DateFormat = "yyyy-MM-dd", TimeFormat = "yyyy-MM-dd HH:mm:ss.fff";

    private readonly OverridesFile _file = new(path);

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

    private static string Day(DateOnly day) => day.ToString(DateFormat, CultureInfo.InvariantCulture);

    private static DateOnly Day(string text) => DateOnly.ParseExact(text, DateFormat, CultureInfo.InvariantCulture);

    /// <summary>
    /// Makes the production overrides of a scenario just published (<see cref="ScenarioStore.Published"/>): one a cell
    /// that competes with the statistics, valid from <paramref name="from"/> (its run's day) for <paramref name="days"/>.
    /// A newer override of the same cell comes before an older one.
    /// </summary>
    public List<ProductionOverride> Make(long scenario, IReadOnlyList<ScenarioOverlay> cells, DateOnly from, int days, string by)
    {
        if (days < 1) throw new ArgumentException($"An override is valid a day at least, not {days}.", nameof(days));
        if (string.IsNullOrWhiteSpace(by)) throw new ArgumentException("An override is made by someone.", nameof(by));
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        foreach (ScenarioOverlay cell in cells.Where(Overlays.Overrides))
        {
            using SqliteCommand insert = connection.CreateCommand();
            insert.Transaction = transaction;
            insert.CommandText = """
                INSERT INTO production_override (scenario_id, table_name, VendorCode, TransportMode, column_name, value, note, valid_from, valid_until, created_by, created_at)
                VALUES ($scenario, $table, $vendor, $mode, $column, $value, $note, $from, $until, $by, $at)
                """;
            insert.Parameters.AddWithValue("$scenario", scenario);
            insert.Parameters.AddWithValue("$table", cell.Table);
            insert.Parameters.AddWithValue("$vendor", (object?)cell.VendorCode ?? DBNull.Value);
            insert.Parameters.AddWithValue("$mode", (object?)cell.TransportMode ?? DBNull.Value);
            insert.Parameters.AddWithValue("$column", cell.Column);
            insert.Parameters.AddWithValue("$value", cell.Value.Trim());
            insert.Parameters.AddWithValue("$note", string.IsNullOrWhiteSpace(cell.Note) ? DBNull.Value : cell.Note.Trim());
            insert.Parameters.AddWithValue("$from", Day(from));
            insert.Parameters.AddWithValue("$until", Day(from.AddDays(days - 1)));
            insert.Parameters.AddWithValue("$by", by);
            insert.Parameters.AddWithValue("$at", DateTime.UtcNow.ToString(TimeFormat, CultureInfo.InvariantCulture));
            insert.ExecuteNonQuery();
        }
        transaction.Commit();
        return [.. List().Where(o => o.ScenarioId == scenario)];
    }

    /// <summary>Every override, newest first.</summary>
    public List<ProductionOverride> List()
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = """
            SELECT o.id, o.scenario_id, s.name, o.table_name, o.VendorCode, o.TransportMode, o.column_name, o.value, o.note, o.valid_from, o.valid_until,
                o.created_by, o.created_at, o.ended_on, o.ended_by, o.end_note
            FROM production_override o JOIN scenario s ON s.id = o.scenario_id ORDER BY o.id DESC
            """;
        using SqliteDataReader r = command.ExecuteReader();
        List<ProductionOverride> found = [];
        string? Text(int i) => r.IsDBNull(i) ? null : r.GetString(i);
        while (r.Read())
            found.Add(new(
                r.GetInt64(0), r.GetInt64(1), r.GetString(2), new(r.GetString(3), null, null, Text(4), Text(5), r.GetString(6), r.GetString(7), Text(8)),
                Day(r.GetString(9)), Day(r.GetString(10)), r.GetString(11),
                DateTime.SpecifyKind(DateTime.ParseExact(r.GetString(12), TimeFormat, CultureInfo.InvariantCulture), DateTimeKind.Utc),
                Text(13) is string ended ? Day(ended) : null, Text(14), Text(15)));
        return found;
    }

    /// <summary>
    /// The overrides a run as of <paramref name="asOf"/> takes, as cells that come before what is measured, each saying
    /// why: of each cell the newest valid one.
    /// </summary>
    public List<ScenarioOverlay> ValidOn(DateOnly asOf) =>
        [.. List().Where(o => o.ValidOn(asOf)).GroupBy(o => o.Cell.Cell).Select(g => g.First()).Select(o => o.Cell with { Note = o.Why })];

    /// <summary>The overrides valid on <paramref name="asOf"/> that end within <see cref="WarnDays"/> after it.</summary>
    public List<ProductionOverride> Ending(DateOnly asOf) =>
        [.. List().Where(o => o.ValidOn(asOf) && o.EndedOn == null && o.Until <= asOf.AddDays(WarnDays))];

    /// <summary>Ends an override early: runs as of <paramref name="on"/> and after no longer take it.</summary>
    /// <exception cref="InvalidOperationException">There is no such override, or it is ended already.</exception>
    public void End(long id, DateOnly on, string by, string note)
    {
        if (string.IsNullOrWhiteSpace(note)) throw new ArgumentException("An override ended early says why.", nameof(note));
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = "UPDATE production_override SET ended_on = $on, ended_by = $by, end_note = $note WHERE id = $id AND ended_on IS NULL";
        command.Parameters.AddWithValue("$on", Day(on));
        command.Parameters.AddWithValue("$by", by);
        command.Parameters.AddWithValue("$note", note.Trim());
        command.Parameters.AddWithValue("$id", id);
        if (command.ExecuteNonQuery() == 0) throw new InvalidOperationException($"There is no override {id} still running.");
    }
}
