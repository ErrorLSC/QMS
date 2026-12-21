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
        [PlanExceptions.NoActiveSource] = ("No active source: all routes of the item are inactive in the master data",
            "Maintain or reactivate a vendor or route for the item in the ERP."),
        [PlanExceptions.RouteNotAllowed] = ("Route not permitted: the item is excluded from air freight",
            "Maintain a sea or land route for the item."),
        [PlanExceptions.NoRoute] = ("No route: no vendor and transport mode is maintained for the item at this warehouse",
            "Maintain a vendor and route for the item in the ERP."),
        [PlanExceptions.NoLeadTime] = ("No lead time: no vendor preparation time has been measured for the item or vendor",
            "Maintain the lead time of the route, or place a manual order so that it can be measured."),
        [PlanExceptions.LateByLeadTime] = ("Lead time too long: an order placed now arrives after the required date",
            "Expedite the order, use another route, or cover the shortage from other stock."),
        [PlanExceptions.OrderAboveForecast] = ("Order exceeds forecast: open orders exceed the forecast for the period",
            "The quantity is planned in full. Check whether the forecast is too low or the order is non-recurring (project, stock-up)."),
        [PlanExceptions.SupplyLate] = ("Late supply: the assigned PO line or planned order arrives after the required date",
            "Expedite the supply, transfer stock, or agree a later date with the customer."),
        [PlanExceptions.NoSupply] = ("No supply: no stock, open PO line or planned order is available for the demand",
            "Place an order, or agree a later date with the customer."),
        [PlanExceptions.SafetyPoAfterLead] = ("PO line scheduled after the lead time: the safety stock is covered only by a delivery that arrives later than an order placed now",
            "Expedite the PO line or bring its delivery forward; a new order would not arrive sooner."),
        [PlanExceptions.FlightNotApproved] = ("Air freight not approved: the item may not fly without an approval, so the shortage waits for the sea shipment",
            "Request approval of the flight on the Air freight page, or accept the shortage until the sea shipment arrives."),
        [PlanExceptions.Preempted] = ("Served after higher-priority demand: supply that would have met the order in time went to demand ranked higher",
            "Check the priority of the order and of its customer type, expedite the supply, or agree a later date with the customer."),
        [PlanExceptions.OrderNotAllocated] = ("Order not allocated: the stock allocation does not include this customer order",
            "The order is planned as demand. Check it in the ERP and allocate it, or cancel it if it was only placed to reserve stock."),
    };

    /// <summary>
    /// The thirty-ninth migration: "Insufficient lead time" read as a lead time too short, where it means one longer than the
    /// time left; and a date, not a week, since the safety stock is needed on a day. As delivered only: a planner's own words stay.
    /// </summary>
    public const string LeadTooLongSchema = """
        UPDATE exception_cause SET label = 'Lead time too long: an order placed now arrives after the required date' WHERE code = 'LATE_BY_LEADTIME' AND label = 'Insufficient lead time: an order placed now arrives after the required week';
        """;

    private readonly OverridesFile _file;

    public CauseLabels(string path)
    {
        _file = new OverridesFile(path);
        using SqliteConnection connection = _file.Open();
        foreach (string code in PlanExceptions.AllCauses)
        {
            connection.Run("INSERT INTO exception_cause (code, label, action) VALUES ($code, $label, $action) ON CONFLICT (code) DO NOTHING",
                ("$code", code), ("$label", Defaults[code].Label), ("$action", Defaults[code].Action));
        }
    }

    /// <summary>Every cause the engine gives, as worded now.</summary>
    public List<CauseLabel> All()
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command("SELECT code, label, action FROM exception_cause ORDER BY code");
        using SqliteDataReader r = command.ExecuteReader();
        List<CauseLabel> found = [];
        while (r.Read())
            if (PlanExceptions.AllCauses.Contains(r.GetString(0))) found.Add(new(r.GetString(0), r.GetString(1), r.GetString(2)));
        return found;
    }

    /// <summary>What was changed, the newest first.</summary>
    public List<ChangeEntry> Events() => ChangeLog.Of(_file, ChangeLog.Causes);

    /// <summary>Words a cause anew (an action left null keeps its own).</summary>
    /// <exception cref="ArgumentException">The engine gives no such cause, or the label is empty.</exception>
    public CauseLabel Word(string code, string label, string? action, string by)
    {
        if (!PlanExceptions.AllCauses.Contains(code))
            throw new ArgumentException($"Unknown exception cause {code}. Available: {string.Join(", ", PlanExceptions.AllCauses)}.", nameof(code));
        if (string.IsNullOrWhiteSpace(label)) throw new ArgumentException("A description is required.", nameof(label));
        CauseLabel before = All().Single(c => c.Code == code), now = new(code, label.Trim(), action?.Trim() ?? before.Action);
        if (now == before) return now;
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        connection.Run("UPDATE exception_cause SET label = $label, action = $action WHERE code = $code", ("$code", code), ("$label", now.Label), ("$action", now.Action));
        ChangeLog.Note(connection, ChangeLog.Causes, $"{code}: {now.Label}" + (now.Action == "" ? "" : $" ({now.Action})"), by);
        transaction.Commit();
        return now;
    }
}
