using System.Globalization;
using Microsoft.Data.Sqlite;
using QMS.Core.Decisions;
using QMS.Core.Demand;
using QMS.Core.Storage;

namespace QMS.Core.Scenarios;

// The planners' own forecasts in a scenario.
public sealed partial class ScenarioStore
{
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

    internal static DateOnly MonthStart(string text) => PlannersSql.Date(text + "-01");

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
        if (lake != null && ForecastAdjustments.Refusal(lake, item, warehouse, MonthEnd(to)) is string refused) throw new ArgumentException(refused);
        Edit(scenario, connection =>
        {
            RemoveForecast(connection, scenario, item, warehouse, from, to);
            using SqliteCommand overlaps = connection.Command(
                "SELECT month_from || ' to ' || month_to FROM scenario_forecast WHERE scenario_id = $id AND ITEMNUM = $item AND Warehouse = $warehouse AND month_from <= $to AND month_to >= $from",
                Months(scenario, item, warehouse, from, to));
            if (overlaps.ExecuteScalar() is string other) throw new ArgumentException($"Item {item} at warehouse {warehouse} has a forecast of {other} already: take it out, or choose other months.");
            connection.Run("""
                INSERT INTO scenario_forecast (scenario_id, ITEMNUM, Warehouse, month_from, month_to, quantity, note, reason_code, set_by, set_at)
                VALUES ($id, $item, $warehouse, $from, $to, $quantity, $note, $reason, $by, $at)
                """, [.. Months(scenario, item, warehouse, from, to), ("$quantity", quantity), ("$note", note), ("$reason", reason), ("$by", setBy), ("$at", PlannersSql.Now())]);
            return true;
        });
    }

    /// <summary>Takes a forecast out of the scenario, named by its item, warehouse and months. False where it had none; else back to draft.</summary>
    public bool UnsetForecast(long scenario, string item, string warehouse, DateOnly from, DateOnly to) =>
        Edit(scenario, connection => RemoveForecast(connection, scenario, item, warehouse, from, to));

    /// <summary>The scenario's own forecasts, in the order set, each saying it is the scenario's.</summary>
    public List<ForecastAdjustment> Forecasts(long scenario)
    {
        Scenario found = Find(scenario);
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command("SELECT ITEMNUM, Warehouse, month_from, month_to, quantity, note, reason_code FROM scenario_forecast WHERE scenario_id = $id ORDER BY id",
            ("$id", scenario));
        return command.Rows(r => new ForecastAdjustment(r.GetString(0), r.GetString(1), MonthStart(r.GetString(2)), MonthEnd(MonthStart(r.GetString(3))), r.GetDouble(4),
                $"scenario '{found.Name}': {r.GetString(5)}", r.TextOrNull(6)));
    }

    private static bool RemoveForecast(SqliteConnection connection, long scenario, string item, string warehouse, DateOnly from, DateOnly to) =>
        connection.Run("DELETE FROM scenario_forecast WHERE scenario_id = $id AND ITEMNUM = $item AND Warehouse = $warehouse AND month_from = $from AND month_to = $to",
            Months(scenario, item, warehouse, from, to)) > 0;

    private static (string Name, object? Value)[] Months(long scenario, string item, string warehouse, DateOnly from, DateOnly to) =>
        [("$id", scenario), ("$item", item), ("$warehouse", warehouse), ("$from", Month(from)), ("$to", Month(to))];
}
