using Microsoft.Data.Sqlite;
using QMS.Core.Decisions;

namespace QMS.Core.Scenarios;

/// <summary>What was changed of a list of reasons (<paramref name="Use"/>), and by whom.</summary>
public sealed record ReasonEvent(string Use, string What, string By, DateTime At);

/// <summary>
/// The reasons a planner chooses from for what they enter, as the planners' file keeps them (table <c>input_reason</c>), a
/// list for each use (<see cref="Uses"/>). Only one that needs a note (Other) has to be written out; of the rest the plan
/// shows the label. A reason is retired, never deleted: what gave it keeps it.
/// </summary>
public sealed class InputReasons(string path)
{
    /// <summary>What a reason is for: prepare days, transport days, a cell of the master data, a route priority, a forecast of the planner's own, ending an override early, withdrawing a change asked of the ERP, leaving an item out of planning.</summary>
    public const string Prepare = "prepare", Transport = "transport", Master = "master", Priority = "priority", Forecast = "forecast", End = "end", Withdraw = "withdraw", Inactive = "inactive";

    public static readonly IReadOnlyList<string> Uses = [Prepare, Transport, Master, Priority, Forecast, End, Withdraw, Inactive];

    private readonly OverridesFile _file = new(path);

    /// <summary>
    /// The file's twenty-third migration: the reasons, and the one chosen beside the words the plan shows (the note), of a
    /// scenario's cells and the production overrides. Never edit it: add the next.
    /// </summary>
    public const string Schema = """
        CREATE TABLE input_reason (
            use TEXT NOT NULL CHECK (use GLOB '[a-z]*' AND use NOT GLOB '*[^a-z0-9_]*'),
            code TEXT NOT NULL CHECK (code GLOB '[a-z]*' AND code NOT GLOB '*[^a-z0-9_]*'),
            label TEXT NOT NULL CHECK (trim(label) <> ''),
            needs_note INTEGER NOT NULL DEFAULT 0 CHECK (needs_note IN (0, 1)),
            sort INTEGER NOT NULL,
            retired_at TEXT,
            PRIMARY KEY (use, code)
        ) STRICT;
        INSERT INTO input_reason (use, code, label, needs_note, sort) VALUES
            ('prepare', 'slower_service', 'The vendor has become slower', 0, 10),
            ('prepare', 'material', 'The vendor waits for material', 0, 20),
            ('prepare', 'capacity', 'The vendor has no capacity', 0, 30),
            ('prepare', 'agreed', 'Days agreed with the vendor', 0, 40),
            ('prepare', 'shutdown', 'A holiday or shutdown at the vendor', 0, 50),
            ('prepare', 'other', 'Other', 1, 90),
            ('transport', 'port', 'Port congestion or a strike', 0, 10),
            ('transport', 'carrier', 'The carrier changed its schedule or route', 0, 20),
            ('transport', 'customs', 'Customs takes longer', 0, 30),
            ('transport', 'season', 'Peak season or holidays', 0, 40),
            ('transport', 'little_history', 'Too few shipments to measure', 0, 50),
            ('transport', 'other', 'Other', 1, 90),
            ('master', 'erp_wrong', 'The ERP has it wrong', 0, 10),
            ('master', 'terms', 'New terms with the vendor', 0, 20),
            ('master', 'stock_policy', 'More or less stock wanted', 0, 30),
            ('master', 'trial', 'Only to see what it would do', 0, 40),
            ('master', 'other', 'Other', 1, 90),
            ('end', 'back_to_normal', 'Back to normal', 0, 10),
            ('end', 'measured', 'The measured days have caught up', 0, 20),
            ('end', 'replaced', 'Replaced by another', 0, 30),
            ('end', 'mistake', 'Entered by mistake', 0, 40),
            ('end', 'other', 'Other', 1, 90);
        CREATE TRIGGER input_reason_no_delete BEFORE DELETE ON input_reason BEGIN SELECT RAISE(ABORT, 'a reason is retired, not deleted'); END;
        CREATE TRIGGER input_reason_same_code BEFORE UPDATE OF use, code ON input_reason BEGIN SELECT RAISE(ABORT, 'a reason keeps its code'); END;
        ALTER TABLE scenario_overlay ADD COLUMN reason_code TEXT;
        ALTER TABLE production_override ADD COLUMN reason_code TEXT;
        ALTER TABLE production_override ADD COLUMN end_reason_code TEXT;
        """;

    /// <summary>The twenty-fourth migration: the reasons of route priorities and of changes withdrawn, kept with them. Never edit it: add the next.</summary>
    public const string MoreSchema = """
        INSERT INTO input_reason (use, code, label, needs_note, sort) VALUES
            ('priority', 'cheaper', 'Cheaper than the route the plan takes', 0, 10),
            ('priority', 'faster', 'Faster than the route the plan takes', 0, 20),
            ('priority', 'agreed', 'Volume agreed with the vendor or carrier', 0, 30),
            ('priority', 'capacity', 'No room on the other route', 0, 40),
            ('priority', 'quality', 'Trouble with quality or damage on the other route', 0, 50),
            ('priority', 'other', 'Other', 1, 90),
            ('withdraw', 'erp_keeps', 'The ERP is to keep its value', 0, 10),
            ('withdraw', 'not_needed', 'No longer needed', 0, 20),
            ('withdraw', 'replaced', 'Replaced by another', 0, 30),
            ('withdraw', 'mistake', 'Entered by mistake', 0, 40),
            ('withdraw', 'other', 'Other', 1, 90)
        ON CONFLICT (use, code) DO NOTHING;
        ALTER TABLE scenario_priority ADD COLUMN reason_code TEXT;
        ALTER TABLE production_priority ADD COLUMN reason_code TEXT;
        ALTER TABLE change_request ADD COLUMN withdraw_reason_code TEXT;
        """;

    /// <summary>The thirtieth migration: the reasons to leave an item out, kept with it; and what is changed of the lists, and by whom, from then on. Never edit it: add the next.</summary>
    public const string EventSchema = """
        INSERT INTO input_reason (use, code, label, needs_note, sort) VALUES
            ('inactive', 'direct_shipment', 'Goes straight to the customer, not through the warehouse', 0, 10),
            ('inactive', 'discontinued', 'No longer sold', 0, 20),
            ('inactive', 'not_stocked', 'Bought for an order only, never kept in stock', 0, 30),
            ('inactive', 'not_a_part', 'No goods: a service, a fee or a document', 0, 40),
            ('inactive', 'other', 'Other', 1, 90)
        ON CONFLICT (use, code) DO NOTHING;
        ALTER TABLE inactive_item ADD COLUMN reason_code TEXT;
        CREATE TABLE reason_event (
            id INTEGER PRIMARY KEY,
            use TEXT NOT NULL CHECK (use <> ''),
            what TEXT NOT NULL CHECK (what <> ''),
            done_by TEXT NOT NULL CHECK (done_by <> ''),
            done_at TEXT NOT NULL
        ) STRICT;
        CREATE TRIGGER reason_event_no_update BEFORE UPDATE ON reason_event BEGIN SELECT RAISE(ABORT, 'reason_event is append-only'); END;
        CREATE TRIGGER reason_event_no_delete BEFORE DELETE ON reason_event BEGIN SELECT RAISE(ABORT, 'reason_event is append-only'); END;
        """;

    /// <summary>The thirty-first migration: the reasons and the causes of exceptions in plain business terms, where they still read as they were delivered. Never edit it: add the next.</summary>
    public const string WordingSchema = """
        UPDATE reason_code SET label = 'Known demand not reflected in history (project, campaign, customer information)' WHERE code = 'known_demand' AND label = 'Demand the history does not show: a project, a campaign, a customer''s word';
        UPDATE reason_code SET label = 'Forecast higher than expected demand' WHERE code = 'forecast_too_high' AND label = 'The forecast is higher than the demand expected';
        UPDATE reason_code SET label = 'Vendor terms (pack size, minimum order, volume discount)' WHERE code = 'vendor_terms' AND label = 'The vendor''s terms: a pack, a minimum, a discount for more';
        UPDATE reason_code SET label = 'Combined with another order' WHERE code = 'combine_orders' AND label = 'Ordered with another line or another week''s order';
        UPDATE reason_code SET label = 'Budget or stock value limit' WHERE code = 'budget' AND label = 'Budget or stock-value limits';
        UPDATE reason_code SET label = 'Incorrect master data (to be corrected in the ERP)' WHERE code = 'master_data_wrong' AND label = 'Master data is wrong (to be corrected in the system of record)';
        UPDATE reason_code SET label = 'Other' WHERE code = 'other' AND label = 'Anything else: the note says what';
        UPDATE reason_code SET label = 'Due quantity only: freight savings do not justify early stock' WHERE code = 'due_only' AND label = 'Only what is due: the freight saved is not worth the stock brought early';
        UPDATE input_reason SET label = 'Longer processing time at vendor' WHERE use = 'prepare' AND code = 'slower_service' AND label = 'The vendor has become slower';
        UPDATE input_reason SET label = 'Material shortage at vendor' WHERE use = 'prepare' AND code = 'material' AND label = 'The vendor waits for material';
        UPDATE input_reason SET label = 'Capacity shortage at vendor' WHERE use = 'prepare' AND code = 'capacity' AND label = 'The vendor has no capacity';
        UPDATE input_reason SET label = 'Lead time agreed with vendor' WHERE use = 'prepare' AND code = 'agreed' AND label = 'Days agreed with the vendor';
        UPDATE input_reason SET label = 'Vendor holiday or shutdown' WHERE use = 'prepare' AND code = 'shutdown' AND label = 'A holiday or shutdown at the vendor';
        UPDATE input_reason SET label = 'Port congestion or strike' WHERE use = 'transport' AND code = 'port' AND label = 'Port congestion or a strike';
        UPDATE input_reason SET label = 'Carrier schedule or route change' WHERE use = 'transport' AND code = 'carrier' AND label = 'The carrier changed its schedule or route';
        UPDATE input_reason SET label = 'Customs delay' WHERE use = 'transport' AND code = 'customs' AND label = 'Customs takes longer';
        UPDATE input_reason SET label = 'Peak season or public holidays' WHERE use = 'transport' AND code = 'season' AND label = 'Peak season or holidays';
        UPDATE input_reason SET label = 'Insufficient shipment history' WHERE use = 'transport' AND code = 'little_history' AND label = 'Too few shipments to measure';
        UPDATE input_reason SET label = 'Incorrect value in ERP' WHERE use = 'master' AND code = 'erp_wrong' AND label = 'The ERP has it wrong';
        UPDATE input_reason SET label = 'New vendor terms' WHERE use = 'master' AND code = 'terms' AND label = 'New terms with the vendor';
        UPDATE input_reason SET label = 'Stock policy change' WHERE use = 'master' AND code = 'stock_policy' AND label = 'More or less stock wanted';
        UPDATE input_reason SET label = 'Simulation only' WHERE use = 'master' AND code = 'trial' AND label = 'Only to see what it would do';
        UPDATE input_reason SET label = 'Situation back to normal' WHERE use = 'end' AND code = 'back_to_normal' AND label = 'Back to normal';
        UPDATE input_reason SET label = 'Measured lead time now up to date' WHERE use = 'end' AND code = 'measured' AND label = 'The measured days have caught up';
        UPDATE input_reason SET label = 'Replaced by another override' WHERE use = 'end' AND code = 'replaced' AND label = 'Replaced by another';
        UPDATE input_reason SET label = 'Entered in error' WHERE use = 'end' AND code = 'mistake' AND label = 'Entered by mistake';
        UPDATE input_reason SET label = 'Lower cost than the planned route' WHERE use = 'priority' AND code = 'cheaper' AND label = 'Cheaper than the route the plan takes';
        UPDATE input_reason SET label = 'Faster than the planned route' WHERE use = 'priority' AND code = 'faster' AND label = 'Faster than the route the plan takes';
        UPDATE input_reason SET label = 'Volume commitment to vendor or carrier' WHERE use = 'priority' AND code = 'agreed' AND label = 'Volume agreed with the vendor or carrier';
        UPDATE input_reason SET label = 'No capacity on the planned route' WHERE use = 'priority' AND code = 'capacity' AND label = 'No room on the other route';
        UPDATE input_reason SET label = 'Quality or damage issues on the planned route' WHERE use = 'priority' AND code = 'quality' AND label = 'Trouble with quality or damage on the other route';
        UPDATE input_reason SET label = 'ERP value remains unchanged' WHERE use = 'withdraw' AND code = 'erp_keeps' AND label = 'The ERP is to keep its value';
        UPDATE input_reason SET label = 'Replaced by another request' WHERE use = 'withdraw' AND code = 'replaced' AND label = 'Replaced by another';
        UPDATE input_reason SET label = 'Entered in error' WHERE use = 'withdraw' AND code = 'mistake' AND label = 'Entered by mistake';
        UPDATE input_reason SET label = 'Customer project or campaign' WHERE use = 'forecast' AND code = 'project' AND label = 'A project or campaign of a customer';
        UPDATE input_reason SET label = 'Customer information' WHERE use = 'forecast' AND code = 'customer_word' AND label = 'A customer said so';
        UPDATE input_reason SET label = 'New customer' WHERE use = 'forecast' AND code = 'new_customer' AND label = 'A new customer';
        UPDATE input_reason SET label = 'Lost customer' WHERE use = 'forecast' AND code = 'customer_lost' AND label = 'A customer lost or buying elsewhere';
        UPDATE input_reason SET label = 'Price change' WHERE use = 'forecast' AND code = 'price' AND label = 'A change of price';
        UPDATE input_reason SET label = 'Non-recurring orders in history' WHERE use = 'forecast' AND code = 'one_off' AND label = 'The history has orders that will not come again';
        UPDATE input_reason SET label = 'Product phase-out' WHERE use = 'forecast' AND code = 'phase_out' AND label = 'The product is phased out';
        UPDATE input_reason SET label = 'New product' WHERE use = 'forecast' AND code = 'new_product' AND label = 'A new product';
        UPDATE input_reason SET label = 'Direct shipment to customer' WHERE use = 'inactive' AND code = 'direct_shipment' AND label = 'Goes straight to the customer, not through the warehouse';
        UPDATE input_reason SET label = 'Discontinued' WHERE use = 'inactive' AND code = 'discontinued' AND label = 'No longer sold';
        UPDATE input_reason SET label = 'Purchased to order only' WHERE use = 'inactive' AND code = 'not_stocked' AND label = 'Bought for an order only, never kept in stock';
        UPDATE input_reason SET label = 'Non-stock item (service, fee or document)' WHERE use = 'inactive' AND code = 'not_a_part' AND label = 'No goods: a service, a fee or a document';
        UPDATE exception_cause SET label = 'No active source: all routes of the item are inactive in the master data' WHERE code = 'NO_ACTIVE_SOURCE' AND label = 'No active source: every route of the item is switched off in the master data';
        UPDATE exception_cause SET action = 'Maintain or reactivate a vendor or route for the item in the ERP.' WHERE code = 'NO_ACTIVE_SOURCE' AND action = 'Maintain another vendor or route for the item (or switch one back on) in the system of record.';
        UPDATE exception_cause SET label = 'Route not permitted: the item is excluded from air freight' WHERE code = 'ROUTE_NOT_ALLOWED' AND label = 'Route not allowed: the goods may not go by it (they never fly)';
        UPDATE exception_cause SET action = 'Maintain a sea or land route for the item.' WHERE code = 'ROUTE_NOT_ALLOWED' AND action = 'Maintain a route by sea or land for the item.';
        UPDATE exception_cause SET label = 'No route: no vendor and transport mode is maintained for the item at this warehouse' WHERE code = 'NO_ROUTE' AND label = 'No route: no vendor and mode is known for the item at the warehouse';
        UPDATE exception_cause SET action = 'Maintain a vendor and route for the item in the ERP.' WHERE code = 'NO_ROUTE' AND action = 'Maintain a vendor and route for the item in the system of record.';
        UPDATE exception_cause SET label = 'No lead time: no vendor preparation time has been measured for the item or vendor' WHERE code = 'NO_LEAD_TIME' AND label = 'No lead time: the route has no prepare time measured, for the item or its vendor';
        UPDATE exception_cause SET action = 'Maintain the lead time of the route, or place a manual order so that it can be measured.' WHERE code = 'NO_LEAD_TIME' AND action = 'Maintain the route''s lead time, or order once by hand so that one is measured.';
        UPDATE exception_cause SET label = 'Insufficient lead time: an order placed now arrives after the required week' WHERE code = 'LATE_BY_LEADTIME' AND label = 'Late by lead time: ordered now, it arrives after the week it is needed';
        UPDATE exception_cause SET action = 'Expedite the order, use another route, or cover the shortage from other stock.' WHERE code = 'LATE_BY_LEADTIME' AND action = 'Expedite, take another route, or bridge from stock elsewhere.';
        UPDATE exception_cause SET label = 'Order exceeds forecast: open orders exceed the forecast for the period' WHERE code = 'ORDER_ABOVE_FORECAST' AND label = 'Order above the forecast: a known order asks more than the forecast of its weeks';
        UPDATE exception_cause SET action = 'The quantity is planned in full. Check whether the forecast is too low or the order is non-recurring (project, stock-up).' WHERE code = 'ORDER_ABOVE_FORECAST' AND action = 'It is replenished all the same; check whether the forecast is too low or the order a one-off (a project, a stock-up).';
        UPDATE exception_cause SET label = 'Late supply: the assigned PO line or planned order arrives after the required date' WHERE code = 'SUPPLY_LATE' AND label = 'Supply late: the PO line or planned order pegged to the customer''s order or the forecast comes after the day wanted';
        UPDATE exception_cause SET action = 'Expedite the supply, transfer stock, or agree a later date with the customer.' WHERE code = 'SUPPLY_LATE' AND action = 'Expedite it, bring the stock from elsewhere, or agree a later day with the customer (tell sales what is not returned of the forecast).';
        UPDATE exception_cause SET label = 'No supply: no stock, open PO line or planned order is available for the demand' WHERE code = 'NO_SUPPLY' AND label = 'No supply: nothing on hand, on order or planned is left for the customer''s order or the forecast';
        UPDATE exception_cause SET action = 'Place an order, or agree a later date with the customer.' WHERE code = 'NO_SUPPLY' AND action = 'Order it (see why the plan does not), or agree a later day with the customer (tell sales what is not returned of the forecast).';
        UPDATE exception_cause SET label = 'Order not allocated: the stock allocation does not include this customer order' WHERE code = 'ORDER_NOT_ALLOCATED' AND label = 'Order not allocated: the stock''s allocation does not hold this customer''s order';
        UPDATE exception_cause SET action = 'The order is planned as demand. Check it in the ERP and allocate it, or cancel it if it was only placed to reserve stock.' WHERE code = 'ORDER_NOT_ALLOCATED' AND action = 'It is planned as demand all the same; check it in the ERP: allocate it, or cancel it if it was placed only to hold stock.';
        """;

    /// <summary>What was changed of all the lists, the decisions' too, the newest first.</summary>
    public List<ReasonEvent> Events()
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command("SELECT use, what, done_by, done_at FROM reason_event ORDER BY id DESC");
        return command.Rows(r => new ReasonEvent(r.GetString(0), r.GetString(1), r.GetString(2), PlannersSql.Time(r.GetString(3))));
    }

    internal static void Note(SqliteConnection connection, string use, string what, string by) =>
        connection.Run("INSERT INTO reason_event (use, what, done_by, done_at) VALUES ($use, $what, $by, $at)", ("$use", use), ("$what", what), ("$by", by), ("$at", PlannersSql.Now()));

    /// <summary>Notes a reason saved, where that changed something.</summary>
    internal static void NoteSaved(SqliteConnection connection, string use, Reason? before, string code, string label, bool needsNote, long? sort, string by)
    {
        if (before is { RetiredAt: null } && before.Label == label && before.NeedsNote == needsNote && (sort == null || sort == before.Sort)) return;
        Note(connection, use, $"{code} {(before == null ? "added" : before.RetiredAt != null ? "reactivated" : "changed")}: {label}{(needsNote ? ", note required" : "")}{(sort == null ? "" : $", sequence {sort}")}", by);
    }

    /// <summary>Every list keeps its Other, with a note: there is always a reason to give, and QMS gives it itself where an approver's answer decides a flight.</summary>
    internal static void KeepOther(string code, bool needsNote = false)
    {
        if (code == ReasonCodes.Other && !needsNote) throw new ArgumentException("The reason code \"other\" is required in every category and must require a note.");
    }

    /// <summary>What a cell's reason is chosen from.</summary>
    public static string UseOf(ScenarioOverlay cell) =>
        !Overlays.Overrides(cell) || Overlays.IsFloor(cell) || Overlays.IsService(cell) ? Master : cell.Table == Overlays.VendorPrepare ? Prepare : Transport;

    /// <summary>The reasons for <paramref name="use"/>, in the order a planner sees them.</summary>
    public List<Reason> List(string use, bool retired = false)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command($"SELECT code, label, needs_note, sort, retired_at FROM input_reason WHERE use = $use {(retired ? "" : "AND retired_at IS NULL")} ORDER BY code = 'other', sort, code",
            ("$use", Known(use)));
        return command.Rows(r => new Reason(r.GetString(0), r.GetString(1), r.GetInt64(2) == 1, r.GetInt64(3),
                r.IsDBNull(4) ? null : PlannersSql.Time(r.GetString(4))));
    }

    /// <summary>
    /// What the plan shows for a reason chosen: its label, and the note after it where one is given; the note alone for one
    /// that needs it. Without a code, the note as it is.
    /// </summary>
    /// <exception cref="ArgumentException">There is no such reason for the use, it is retired, or its note is missing.</exception>
    public string? Say(string use, string? code, string? note)
    {
        note = string.IsNullOrWhiteSpace(note) ? null : note.Trim();
        if (code == null) return note;
        List<Reason> reasons = List(use);
        Reason reason = reasons.FirstOrDefault(r => r.Code == code)
            ?? throw new ArgumentException($"Reason code {code} is not available. Available: {string.Join(", ", reasons.Select(r => r.Code))}.");
        if (reason.NeedsNote) return note ?? throw new ArgumentException($"{reason.Label}: an explanation is required.");
        return note == null || note == reason.Label ? reason.Label : $"{reason.Label}: {note}";
    }

    /// <summary>Adds a reason to a use, or gives one its new label, note rule and place (after the others where null); a retired one comes back.</summary>
    /// <exception cref="ArgumentException">The use is unknown, the code is not lower case letters, digits and underscores, or the label is empty.</exception>
    public Reason Save(string by, string use, string code, string label, bool needsNote = false, long? sort = null)
    {
        code = code.Trim();
        if (code.Length == 0 || !char.IsAsciiLetterLower(code[0]) || !code.All(c => char.IsAsciiLetterLower(c) || char.IsAsciiDigit(c) || c == '_'))
            throw new ArgumentException($"Invalid reason code '{code}'. Use lower-case letters, digits and underscores, starting with a letter.");
        if (string.IsNullOrWhiteSpace(label)) throw new ArgumentException("A description is required.");
        KeepOther(code, needsNote);
        Reason? before = List(use, retired: true).FirstOrDefault(r => r.Code == code);
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        connection.Run("""
            INSERT INTO input_reason (use, code, label, needs_note, sort)
            VALUES ($use, $code, $label, $needs, coalesce($sort, (SELECT coalesce(max(sort), 0) + 10 FROM input_reason WHERE use = $use)))
            ON CONFLICT (use, code) DO UPDATE SET label = excluded.label, needs_note = excluded.needs_note, sort = coalesce($sort, sort), retired_at = NULL
            """, ("$use", Known(use)), ("$code", code), ("$label", label.Trim()), ("$needs", needsNote ? 1 : 0), ("$sort", sort));
        NoteSaved(connection, use, before, code, label.Trim(), needsNote, sort, by);
        transaction.Commit();
        return List(use).Single(r => r.Code == code);
    }

    /// <summary>Retires a reason: it can no longer be chosen. False where it was retired already.</summary>
    /// <exception cref="ArgumentException">There is no such reason.</exception>
    public bool Retire(string by, string use, string code)
    {
        if (List(use, retired: true).All(r => r.Code != code)) throw new ArgumentException($"Reason code {code} does not exist for {use}.");
        KeepOther(code);
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        if (connection.Run("UPDATE input_reason SET retired_at = $at WHERE use = $use AND code = $code AND retired_at IS NULL",
            ("$at", PlannersSql.Now()), ("$use", use), ("$code", code)) == 0) return false;
        Note(connection, use, $"{code} deactivated", by);
        transaction.Commit();
        return true;
    }

    private static string Known(string use) => Uses.Contains(use) ? use : throw new ArgumentException($"Unknown reason category '{use}'. Available: {string.Join(", ", Uses)}.");
}
