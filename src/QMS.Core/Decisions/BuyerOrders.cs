using Microsoft.Data.Sqlite;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.Storage;

namespace QMS.Core.Decisions;

/// <summary>
/// A line for the buyers: order <paramref name="Quantity"/> (<see cref="BuyerOrders.New"/>), make the order sent before
/// <paramref name="Quantity"/> instead of <paramref name="SentQty"/> (<see cref="BuyerOrders.Change"/>), or cancel it
/// (<see cref="BuyerOrders.Cancel"/>, quantity 0); <see cref="BuyerOrders.Sent"/> where they have it already. A line of the
/// consolidation (<paramref name="Source"/>) says the week it is best to sail in, for the vendor to confirm, and why; a flight of goods that as a rule never fly, and a large order, say who approved them.
/// What the pieces weigh and take up together, packed, is estimated (<see cref="Cargo"/>), and says where the weight came from.
/// </summary>
public sealed record BuyerLine(
    string Action, string VendorCode, string TransportMode, string ITEMNUM, string? ITEMDESC, string Warehouse, long Quantity, long SentQty, long RecommendedQty,
    long MOQ, DateOnly? NeedDate, DateOnly ArrivalDate, string? Reason, string? Note, string DecidedBy, DateTime DecidedAt, DateOnly PlanDate, long DecisionId,
    string Source, DateOnly? SuggestedSailing, string? Why, string? ApprovedBy, double? GrossKg = null, double? Litres = null, string? WeightFrom = null);

/// <summary>The lines of a day's plan that are not for the buyers, or not any more, counted.</summary>
/// <param name="Undecided">No decision yet.</param>
/// <param name="Stale">Decided on an earlier version of the plan: to be decided again.</param>
/// <param name="Rejected">Decided at 0, and never sent.</param>
/// <param name="Gone">Sent to the buyers, and no longer in the plan as published since: theirs to look at, no decision can be made on them.</param>
/// <param name="Light">The sailings whose containers no longer pay at the quantities decided.</param>
/// <param name="Unapproved">Decided, and too large to order without an approval they do not have (<see cref="OrderApprovals"/>).</param>
public sealed record HeldBack(long Undecided, long Stale, long Rejected, IReadOnlyList<SentLine> Gone, IReadOnlyList<LightSailing> Light, IReadOnlyList<LargeOrder> Unapproved);

/// <summary>A sailing planned at <paramref name="PlannedKg"/> that weighs <paramref name="DecidedKg"/> as decided, less than the <paramref name="ContainerFromKg"/> its containers pay from.</summary>
public sealed record LightSailing(string VendorCode, DateOnly ShipWeekStart, double PlannedKg, double DecidedKg, double ContainerFromKg);

/// <summary>Who approved what a decision ordered: a flight, or a large order.</summary>
public sealed record ApprovedOrder(long DecisionId, string By);

/// <summary>What the buyers were last told of a line: the quantity.</summary>
public sealed record SentLine(string ITEMNUM, string Warehouse, string VendorCode, string TransportMode, long Quantity);

/// <summary>An export done: its number and the lines in the file.</summary>
public sealed record BuyerExport(long Id, List<BuyerLine> Lines);

/// <summary>An export as it is kept: of which plan, under what name, by whom, and how many lines it told.</summary>
/// <param name="Kept">Its lines were kept as told, and can be handed out again.</param>
public sealed record ExportRecord(long Id, DateOnly Day, string File, string By, DateTime At, long New, long Changed, long Cancelled, bool Kept);

/// <summary>
/// The orders the planners decided on, for the buyers to place: a day's published lines whose current decision was made on
/// the plan as it is now, at the quantity decided. Each export is recorded in the planners' file with the quantities it
/// told, so that the next has only what is new or changed since: a line sent twice would be ordered twice.
/// </summary>
/// <remarks>
/// Undecided lines, stale decisions (<see cref="Worklist.Stale"/>) and large orders nobody approved are held back and counted. A line sent and then
/// decided stale keeps what was sent until it is decided again. Lines are told apart by plan day: whether an order of an
/// earlier plan was placed is for the ERP's open PO lines to say, which the next plan counts.
/// </remarks>
public sealed class BuyerOrders(Worklist worklist, string path)
{
    /// <summary>The tenth migration: the exports, and the lines each told the buyers; both append-only.</summary>
    public const string Schema = """
        CREATE TABLE order_export (
            id INTEGER PRIMARY KEY,
            plan_date TEXT NOT NULL CHECK (plan_date GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            file TEXT NOT NULL CHECK (file <> ''),
            exported_by TEXT NOT NULL CHECK (exported_by <> ''),
            exported_at TEXT NOT NULL
        ) STRICT;
        CREATE TABLE order_export_line (
            export_id INTEGER NOT NULL REFERENCES order_export (id),
            decision_id INTEGER NOT NULL REFERENCES line_decision (id),
            action TEXT NOT NULL CHECK (action IN ('new', 'change', 'cancel')),
            quantity INTEGER NOT NULL CHECK (quantity >= 0 AND (quantity = 0) = (action = 'cancel')),
            PRIMARY KEY (export_id, decision_id)
        ) STRICT;
        CREATE INDEX order_export_day ON order_export (plan_date, id);
        CREATE TRIGGER order_export_no_update BEFORE UPDATE ON order_export BEGIN SELECT RAISE(ABORT, 'order_export is append-only'); END;
        CREATE TRIGGER order_export_no_delete BEFORE DELETE ON order_export BEGIN SELECT RAISE(ABORT, 'order_export is append-only'); END;
        CREATE TRIGGER order_export_line_no_update BEFORE UPDATE ON order_export_line BEGIN SELECT RAISE(ABORT, 'order_export_line is append-only'); END;
        CREATE TRIGGER order_export_line_no_delete BEFORE DELETE ON order_export_line BEGIN SELECT RAISE(ABORT, 'order_export_line is append-only'); END;
        """;

    /// <summary>What the buyers are to do with a line.</summary>
    public const string New = "new", Change = "change", Cancel = "cancel", Sent = "sent";

    /// <summary>The columns of a worklist line the export reads.</summary>
    public sealed record Line(
        string ITEMNUM, string Warehouse, string VendorCode, string TransportMode, string? ITEMDESC, long MOQ, DateOnly? NeedDate, DateOnly ArrivalDate,
        long? DecisionId, long? RecommendedQty, long? DecidedQty, string? ReasonCode, string? Note, string? DecidedBy, DateTime? DecidedAt, bool Stale,
        long OrderQty, string Source, DateOnly? ShipWeekStart, double? UnitKg, double? SailingKg, double? ContainerFromKg, string? Why);

    private readonly OverridesFile _file = new(path);
    private readonly OrderApprovals _large = new(worklist, path);

    /// <summary>The lines the buyers are to act on, by vendor, mode and item; those they have already too with <paramref name="all"/>.</summary>
    /// <param name="sent">What the buyers were last told of each line of the day.</param>
    public static IQueryable<BuyerLine> Of(IQueryable<Line> lines, IQueryable<SentLine> sent, IQueryable<Reason> reasons, IQueryable<ApprovedOrder> approved, DateOnly day, bool all = false) =>
        from l in lines
        where l.DecidedQty != null && !l.Stale
        join s in sent on new { l.ITEMNUM, l.Warehouse, l.VendorCode, l.TransportMode } equals new { s.ITEMNUM, s.Warehouse, s.VendorCode, s.TransportMode } into told
        from s in told.DefaultIfEmpty()
        join r in reasons on l.ReasonCode equals r.Code into given
        from r in given.DefaultIfEmpty()
        join a in approved on l.DecisionId equals (long?)a.DecisionId into signed
        from a in signed.DefaultIfEmpty()
        let before = s == null ? 0 : s.Quantity
        let quantity = l.DecidedQty!.Value
        where quantity != before || (all && quantity > 0)
        orderby l.VendorCode, l.TransportMode, l.ITEMNUM, l.Warehouse
        select new BuyerLine(
            quantity == before ? Sent : before == 0 ? New : quantity == 0 ? Cancel : Change, l.VendorCode, l.TransportMode, l.ITEMNUM, l.ITEMDESC, l.Warehouse,
            quantity, before, l.RecommendedQty!.Value, l.MOQ, l.NeedDate, l.ArrivalDate, r == null ? null : r.Label, l.Note, l.DecidedBy!, l.DecidedAt!.Value, day,
            l.DecisionId!.Value, l.Source, l.ShipWeekStart, l.Why, a == null ? null : a.By, null, null, null);

    /// <summary>The lines for the buyers now (see <see cref="Of"/>), and those held back; null where the day is not published.</summary>
    public (List<BuyerLine> Lines, HeldBack Held)? Open(DateOnly day, bool all = false)
    {
        if (worklist.ForBuyers(day) is not DataFrame rows) return null;
        using (rows)
        {
            IQueryable<Line> lines = rows.AsQueryable<Line>();
            List<SentLine> sent = LastSent(_file, day);
            List<LargeOrder> large = _large.Of(rows, sent, day), unapproved = [.. large.Where(o => o.Held)];
            HashSet<long> waiting = [.. unapproved.Select(o => o.DecisionId)];
            List<Line> listed = lines.ToList();
            HashSet<(string, string, string, string)> planned = [.. listed.Select(l => (l.ITEMNUM, l.Warehouse, l.VendorCode, l.TransportMode))];
            HashSet<(string, string, string, string)> told = [.. sent.Where(s => s.Quantity > 0).Select(s => (s.ITEMNUM, s.Warehouse, s.VendorCode, s.TransportMode))];
            HeldBack held = new(
                listed.LongCount(l => l.DecisionId == null), listed.LongCount(l => l.Stale),
                listed.LongCount(l => l.DecidedQty == 0 && !l.Stale && !told.Contains((l.ITEMNUM, l.Warehouse, l.VendorCode, l.TransportMode))),
                [.. sent.Where(s => s.Quantity > 0 && !planned.Contains((s.ITEMNUM, s.Warehouse, s.VendorCode, s.TransportMode)))], Light(listed), unapproved);
            List<ApprovedOrder> approved = [.. Flown(day), .. large.Where(o => !o.Held).Select(o => new ApprovedOrder(o.DecisionId, $"{o.Answer!.ApproverName}, {o.Answer.ApproverTitle}, {o.Answer.On:yyyy-MM-dd}"))];
            Dictionary<string, ItemVolume> volumes = worklist.Volumes(day);
            return (Of(lines, sent.AsPolarsQueryable(), worklist.Reasons().AsPolarsQueryable(), approved.AsPolarsQueryable(), day, all).ToList().Where(l => !waiting.Contains(l.DecisionId))
                .Select(l => volumes.TryGetValue(l.ITEMNUM, out ItemVolume? v) ? l with { GrossKg = Math.Round(v.GrossKg * l.Quantity, 2), Litres = Math.Round(v.Litres * l.Quantity, 1), WeightFrom = v.WeightSource } : l).ToList(), held);
        }
    }

    /// <summary>The sailings whose containers no longer pay: less what was decided off their lines, the undecided taken as recommended.</summary>
    private static List<LightSailing> Light(IEnumerable<Line> lines) =>
    [
        .. from l in lines
           where l.Source == ProposedOrders.Consolidated && l.ShipWeekStart != null && l.SailingKg != null && l.ContainerFromKg != null
           group l by (l.VendorCode, Week: l.ShipWeekStart!.Value) into g
           let planned = g.First().SailingKg!.Value
           let decided = planned - g.Where(l => l.DecidedQty != null && !l.Stale).Sum(l => (l.OrderQty - l.DecidedQty!.Value) * (l.UnitKg ?? 0))
           let least = g.First().ContainerFromKg!.Value
           where decided < least && planned >= least
           orderby g.Key.VendorCode, g.Key.Week
           select new LightSailing(g.Key.VendorCode, g.Key.Week, planned, decided, least),
    ];

    /// <summary>
    /// Exports the lines for the buyers: <paramref name="write"/> makes the file <paramref name="file"/> of them, and the
    /// export is recorded, both or neither. Nothing is written or recorded where no line is new, changed or cancelled.
    /// Null where the day is not published.
    /// </summary>
    /// <param name="all">The lines the buyers have already too, marked <see cref="Sent"/>.</param>
    /// <exception cref="IOException">The file is there already: an earlier export is not overwritten.</exception>
    public (BuyerExport? Export, HeldBack Held)? Export(DateOnly day, string file, Action<DataFrame, string> write, string by, bool all = false) =>
        Export(day, Path.GetFullPath(file), write, by, all, null);

    /// <summary>The same without a file: the lines are kept with the record, to be handed out from there (<see cref="Find"/>).</summary>
    /// <param name="seen">The decisions whoever exports has looked at; null: whatever they are.</param>
    /// <exception cref="InvalidOperationException">The lines are no longer those seen.</exception>
    public (BuyerExport? Export, HeldBack Held)? Record(DateOnly day, string by, bool all = false, IReadOnlyCollection<long>? seen = null) =>
        Export(day, $"orders-{day:yyyy-MM-dd}", null, by, all, seen);

    private (BuyerExport? Export, HeldBack Held)? Export(DateOnly day, string target, Action<DataFrame, string>? write, string by, bool all, IReadOnlyCollection<long>? seen)
    {
        using SqliteConnection connection = _file.Open();
        // Immediate: another export at the same time waits, then finds these lines sent.
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        if (Open(day, all) is not var (lines, held)) return null;
        if (lines.All(l => l.Action == Sent)) return (null, held);
        if (seen != null && !seen.ToHashSet().SetEquals(lines.Select(l => l.DecisionId))) throw new InvalidOperationException("The orders have changed since. Review them before exporting.");
        if (write != null && File.Exists(target)) throw new IOException($"{target} already exists. Existing exports are not overwritten; specify another file name.");

        using SqliteCommand export = connection.Command("INSERT INTO order_export (plan_date, file, exported_by, exported_at) VALUES ($day, $file, $by, $at) RETURNING id",
            ("$day", PlannersSql.Text(day)), ("$file", target), ("$by", by), ("$at", PlannersSql.Now()));
        long id = (long)export.ExecuteScalar()!;
        foreach (BuyerLine line in lines.Where(l => l.Action != Sent))
        {
            connection.Run("INSERT INTO order_export_line (export_id, decision_id, action, quantity) VALUES ($export, $decision, $action, $quantity)",
                ("$export", id), ("$decision", line.DecisionId), ("$action", line.Action), ("$quantity", line.Quantity));
        }
        connection.Run("INSERT INTO order_export_content (export_id, lines) VALUES ($export, $lines)", ("$export", id), ("$lines", System.Text.Json.JsonSerializer.Serialize(lines)));
        if (write == null)
        {
            transaction.Commit();
            return (new(id, lines), held);
        }
        try
        {
            using (DataFrame rows = DataFrame.From<BuyerLine>(lines)) write(rows, target);
            transaction.Commit();
        }
        catch
        {
            File.Delete(target); // a file the record does not know would be sent again
            throw;
        }
        return (new(id, lines), held);
    }

    private const string Exported = """
        SELECT e.id, e.plan_date, e.file, e.exported_by, e.exported_at, count(*) FILTER (WHERE l.action = 'new'), count(*) FILTER (WHERE l.action = 'change'),
               count(*) FILTER (WHERE l.action = 'cancel'), EXISTS (SELECT 1 FROM order_export_content c WHERE c.export_id = e.id)
        FROM order_export e LEFT JOIN order_export_line l ON l.export_id = e.id
        """;

    private static ExportRecord Kept(SqliteDataReader r) =>
        new(r.GetInt64(0), PlannersSql.Date(r.GetString(1)), Path.GetFileName(r.GetString(2)), r.GetString(3), PlannersSql.Time(r.GetString(4)), r.GetInt64(5), r.GetInt64(6), r.GetInt64(7), r.GetInt64(8) == 1);

    /// <summary>The exports, the newest first; of a day's plan, or every one's.</summary>
    public List<ExportRecord> Exports(DateOnly? day = null)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command(Exported + " WHERE $day IS NULL OR e.plan_date = $day GROUP BY e.id ORDER BY e.id DESC", ("$day", day is DateOnly d ? PlannersSql.Text(d) : null));
        return command.Rows(Kept);
    }

    /// <summary>An export and its lines as they were told; null where there is none, or its lines were not kept.</summary>
    public (ExportRecord Export, List<BuyerLine> Lines)? Find(long id)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand content = connection.Command("SELECT lines FROM order_export_content WHERE export_id = $id", ("$id", id));
        if (content.ExecuteScalar() is not string lines) return null;
        using SqliteCommand command = connection.Command(Exported + " WHERE e.id = $id GROUP BY e.id", ("$id", id));
        return (command.Rows(Kept).Single(), System.Text.Json.JsonSerializer.Deserialize<List<BuyerLine>>(lines)!);
    }

    /// <summary>Who approved each flight ordered of the day's plan.</summary>
    private List<ApprovedOrder> Flown(DateOnly day)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command("SELECT decision_id, approver_name, approver_title, answered_on FROM flight_answer WHERE plan_date = $day AND state = 'approved'",
            ("$day", PlannersSql.Text(day)));
        return command.Rows(r => new ApprovedOrder(r.GetInt64(0), $"{r.GetString(1)}, {r.GetString(2)}, {r.GetString(3)}"));
    }

    /// <summary>What the buyers were last told of each line of the day's plan, by whatever version of it.</summary>
    internal static List<SentLine> LastSent(OverridesFile file, DateOnly day)
    {
        using SqliteConnection connection = file.Open();
        using SqliteCommand command = connection.Command("""
            SELECT ITEMNUM, Warehouse, VendorCode, TransportMode, quantity FROM (
                SELECT d.ITEMNUM, d.Warehouse, d.VendorCode, d.TransportMode, l.quantity,
                       row_number() OVER (PARTITION BY d.ITEMNUM, d.Warehouse, d.VendorCode, d.TransportMode ORDER BY l.export_id DESC) AS newest
                FROM order_export_line l JOIN order_export e ON e.id = l.export_id JOIN line_decision d ON d.id = l.decision_id
                WHERE e.plan_date = $day)
            WHERE newest = 1 ORDER BY ITEMNUM, Warehouse, VendorCode, TransportMode
            """, ("$day", PlannersSql.Text(day)));
        return command.Rows(r => new SentLine(r.GetString(0), r.GetString(1), r.GetString(2), r.GetString(3), r.GetInt64(4)));
    }
}
