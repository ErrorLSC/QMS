using Microsoft.Data.Sqlite;
using QMS.Core.Demand;

namespace QMS.Core.Decisions;

/// <summary>A cause of a plan exception as the planners word it: what it means, and what to do about it.</summary>
public sealed record CauseLabel(string Code, string Label, string Action);

/// <summary>
/// The words of the plan exceptions' causes, in the planners' file (table <c>exception_cause</c>). The codes are the
/// engine's (<see cref="PlanExceptions.AllCauses"/>): each opening adds those the file lacks, worded by default; a planner
/// rewords them, never adds or removes one, since only the engine finds causes.
/// </summary>
public sealed class CauseLabels
{
    /// <summary>The fourth migration: the table, empty (the codes are added as the file opens).</summary>
    public const string Schema = """
        CREATE TABLE exception_cause (
            code TEXT PRIMARY KEY,
            label TEXT NOT NULL CHECK (trim(label) <> ''),
            action TEXT NOT NULL
        ) STRICT;
        CREATE TRIGGER exception_cause_no_delete BEFORE DELETE ON exception_cause BEGIN SELECT RAISE(ABORT, 'a cause is the engine''s: it is reworded, not deleted'); END;
        CREATE TRIGGER exception_cause_same_code BEFORE UPDATE OF code ON exception_cause BEGIN SELECT RAISE(ABORT, 'a cause keeps its code'); END;
        """;

    /// <summary>How each cause is worded until a planner words it.</summary>
    public static readonly IReadOnlyDictionary<string, (string Label, string Action)> Defaults = new Dictionary<string, (string, string)>
    {
        [PlanExceptions.NoActiveSource] = ("No active source: every route of the item is switched off in the master data",
            "Maintain another vendor or route for the item (or switch one back on) in the system of record."),
        [PlanExceptions.RouteNotAllowed] = ("Route not allowed: the goods may not go by it (they never fly)",
            "Maintain a route by sea or land for the item."),
        [PlanExceptions.NoRoute] = ("No route: no vendor and mode is known for the item at the warehouse",
            "Maintain a vendor and route for the item in the system of record."),
        [PlanExceptions.NoLeadTime] = ("No lead time: the route has no prepare time measured, for the item or its vendor",
            "Maintain the route's lead time, or order once by hand so that one is measured."),
        [PlanExceptions.LateByLeadTime] = ("Late by lead time: ordered now, it arrives after the week it is needed",
            "Expedite, take another route, or bridge from stock elsewhere."),
        [PlanExceptions.OrderAboveForecast] = ("Order above the forecast: a known order asks more than the forecast of its weeks",
            "It is replenished all the same; check whether the forecast is too low or the order a one-off (a project, a stock-up)."),
        [PlanExceptions.SupplyLate] = ("Supply late: the PO line or planned order pegged to the customer's order or the forecast comes after the day wanted",
            "Expedite it, bring the stock from elsewhere, or agree a later day with the customer (tell sales what is not returned of the forecast)."),
        [PlanExceptions.NoSupply] = ("No supply: nothing on hand, on order or planned is left for the customer's order or the forecast",
            "Order it (see why the plan does not), or agree a later day with the customer (tell sales what is not returned of the forecast)."),
        [PlanExceptions.OrderNotAllocated] = ("Order not allocated: the stock's allocation does not hold this customer's order",
            "It is planned as demand all the same; check it in the ERP: allocate it, or cancel it if it was placed only to hold stock."),
    };

    private readonly OverridesFile _file;

    public CauseLabels(string path)
    {
        _file = new OverridesFile(path);
        using SqliteConnection connection = _file.Open();
        foreach (string code in PlanExceptions.AllCauses)
        {
            using SqliteCommand command = connection.CreateCommand();
            command.CommandText = "INSERT INTO exception_cause (code, label, action) VALUES ($code, $label, $action) ON CONFLICT (code) DO NOTHING";
            command.Parameters.AddWithValue("$code", code);
            command.Parameters.AddWithValue("$label", Defaults[code].Label);
            command.Parameters.AddWithValue("$action", Defaults[code].Action);
            command.ExecuteNonQuery();
        }
    }

    /// <summary>Every cause the engine gives, as worded now.</summary>
    public List<CauseLabel> All()
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = "SELECT code, label, action FROM exception_cause ORDER BY code";
        using SqliteDataReader r = command.ExecuteReader();
        List<CauseLabel> found = [];
        while (r.Read())
            if (PlanExceptions.AllCauses.Contains(r.GetString(0))) found.Add(new(r.GetString(0), r.GetString(1), r.GetString(2)));
        return found;
    }

    /// <summary>Words a cause anew (an action left null keeps its own).</summary>
    /// <exception cref="ArgumentException">The engine gives no such cause, or the label is empty.</exception>
    public CauseLabel Word(string code, string label, string? action = null)
    {
        if (!PlanExceptions.AllCauses.Contains(code))
            throw new ArgumentException($"The engine gives no cause {code}: {string.Join(", ", PlanExceptions.AllCauses)}.", nameof(code));
        if (string.IsNullOrWhiteSpace(label)) throw new ArgumentException("A cause has a label.", nameof(label));
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = "UPDATE exception_cause SET label = $label, action = coalesce($action, action) WHERE code = $code";
        command.Parameters.AddWithValue("$code", code);
        command.Parameters.AddWithValue("$label", label.Trim());
        command.Parameters.AddWithValue("$action", (object?)action?.Trim() ?? DBNull.Value);
        command.ExecuteNonQuery();
        return All().Single(c => c.Code == code);
    }
}
