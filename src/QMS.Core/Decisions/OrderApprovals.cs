using System.Globalization;
using Microsoft.Data.Sqlite;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;

namespace QMS.Core.Decisions;

/// <summary>
/// An order line too large to go to the buyers on the planner's word: what was decided of it, its worth at standard cost,
/// what it is for, and how the question stands (<see cref="Approval"/>).
/// </summary>
/// <param name="Earlier">The last answer was about less, or was no approval of this quantity: to be asked again.</param>
public sealed record LargeOrder(
    PlanLineKey Line, string? ITEMDESC, string? Reason, long Quantity, long Amount, long Available, long OnOrder, double SafetyStock, double Forecast, long LeadDays,
    DateOnly? NeedDate, long DecisionId, string DecidedBy, string? Note, string State, ApprovalAnswer? Answer, bool Earlier)
{
    public bool Held => State != Approval.Approved;
}

/// <summary>An order line asked for: which, and the quantity the planner saw.</summary>
public sealed record AskedOrder(PlanLineKey Line, long Quantity);

/// <summary>One answer to one e-mail, for every order line in it.</summary>
public sealed record OrderBatch(DateOnly Day, IReadOnlyList<AskedOrder> Orders, string State, long ApproverId, DateOnly On, string? Note);

/// <summary>
/// Large replenishment: an order line that only fills the stock, no customer waiting for it, worth more than
/// <see cref="Above"/> is the buyers' only once someone entitled to has approved it.
/// </summary>
/// <remarks>
/// <para>
/// Asked of what the planner decided, at the quantity decided, valued at standard cost. A line whose reason names waiting
/// orders (On-Demand, alone or with replenishment) is none, nor is a flight that was approved as one, nor a line the
/// buyers have at that quantity or more already.
/// </para>
/// <para>
/// An approval is of a line of a day's plan, up to its quantity and amount: less is covered, more is asked anew, and the
/// plan published again asks nothing that was answered. The approver's limit is on what they approve at once together.
/// </para>
/// </remarks>
public sealed class OrderApprovals(Worklist worklist, string path)
{
    /// <summary>The twentieth migration: who may approve orders and up to what, and the amount above which one is needed, each change of it kept.</summary>
    public const string Schema = """
        ALTER TABLE approver ADD COLUMN orders_limit INTEGER CHECK (orders_limit IS NULL OR orders_limit >= 0);
        CREATE TABLE order_approval_rule (
            id INTEGER PRIMARY KEY,
            above INTEGER NOT NULL CHECK (above >= 0),
            set_by TEXT NOT NULL CHECK (set_by <> ''),
            set_at TEXT NOT NULL
        ) STRICT;
        INSERT INTO order_approval_rule (above, set_by, set_at) VALUES (1000000, 'QMS', '2026-12-19 00:00:00.000');
        CREATE TRIGGER order_approval_rule_no_update BEFORE UPDATE ON order_approval_rule BEGIN SELECT RAISE(ABORT, 'order_approval_rule is append-only'); END;
        CREATE TRIGGER order_approval_rule_no_delete BEFORE DELETE ON order_approval_rule BEGIN SELECT RAISE(ABORT, 'order_approval_rule is append-only'); END;
        """;

    private sealed record Line(
        string ITEMNUM, string Warehouse, string VendorCode, string TransportMode, string? ITEMDESC, string? OrderReason, long AvailableStock, long OnOrder, double SafetyStock,
        double Forecast_within_LT, long LeadDays, DateOnly? NeedDate, string Source, long? DecisionId, long? DecidedQty, string? Note, string? DecidedBy, bool Stale);

    private readonly OverridesFile _file = new(path);
    private readonly ApprovalLog _log = new(path, ApprovalLog.Order);

    /// <summary>The yen above which a replenishment line needs an approval.</summary>
    public long Above
    {
        get
        {
            using SqliteConnection connection = _file.Open();
            using SqliteCommand command = connection.CreateCommand();
            command.CommandText = "SELECT above FROM order_approval_rule ORDER BY id DESC LIMIT 1";
            return (long)command.ExecuteScalar()!;
        }
    }

    /// <summary>Sets <see cref="Above"/>; those before are kept.</summary>
    public void Set(long above, string by)
    {
        if (above < 0) throw new ArgumentException($"The amount above which an order needs an approval is 0 yen or more, not {above}.", nameof(above));
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = "INSERT INTO order_approval_rule (above, set_by, set_at) VALUES ($above, $by, $at)";
        command.Parameters.AddWithValue("$above", above);
        command.Parameters.AddWithValue("$by", by);
        command.Parameters.AddWithValue("$at", Approval.Text(DateTime.UtcNow));
        command.ExecuteNonQuery();
    }

    /// <summary>Whether an order for this reason only fills the stock: no customer's order waits for it.</summary>
    public static bool Replenishes(string? reason) => reason?.Contains("On-Demand", StringComparison.Ordinal) != true;

    /// <summary>The day's large orders as decided on its plan as it is now; null where the day is not published.</summary>
    public List<LargeOrder>? Of(DateOnly day)
    {
        if (worklist.ForBuyers(day) is not DataFrame rows) return null;
        using (rows) return Of(rows, BuyerOrders.LastSent(_file, day), day);
    }

    /// <param name="rows">The lines for the buyers (<see cref="Worklist.ForBuyers"/>).</param>
    internal List<LargeOrder> Of(DataFrame rows, IReadOnlyList<SentLine> sent, DateOnly day)
    {
        List<Line> decided = [.. rows.AsQueryable<Line>().Where(l => l.DecidedQty > 0 && !l.Stale && l.Source != Worklist.Flight).ToList().Where(l => Replenishes(l.OrderReason))];
        if (decided.Count == 0) return [];
        long above = Above;
        Dictionary<string, double> costs = worklist.Costs([.. decided.Select(l => l.ITEMNUM).Distinct()]);
        Dictionary<(string, string, string, string), long> told = sent.ToDictionary(s => (s.ITEMNUM, s.Warehouse, s.VendorCode, s.TransportMode), s => s.Quantity);
        Dictionary<string, ApprovalAnswer> answers = _log.Of(day).GroupBy(a => a.Subject).ToDictionary(g => g.Key, g => g.Last());
        return
        [
            .. from l in decided
               let quantity = l.DecidedQty!.Value
               let amount = (long)Math.Round(quantity * costs.GetValueOrDefault(l.ITEMNUM))
               where amount > above && quantity > told.GetValueOrDefault((l.ITEMNUM, l.Warehouse, l.VendorCode, l.TransportMode))
               let key = new PlanLineKey(day, l.ITEMNUM, l.Warehouse, l.VendorCode, l.TransportMode)
               let answer = answers.GetValueOrDefault(Subject(key))
               // Approved up to its quantity and amount; asked or declined of that quantity alone.
               let stands = answer != null && (answer.State == Approval.Approved ? quantity <= answer.Quantity && amount <= answer.Amount : quantity == answer.Quantity)
               orderby amount descending, l.ITEMNUM
               select new LargeOrder(
                   key, l.ITEMDESC, l.OrderReason, quantity, amount, l.AvailableStock, l.OnOrder, l.SafetyStock, l.Forecast_within_LT, l.LeadDays, l.NeedDate, l.DecisionId!.Value,
                   l.DecidedBy!, l.Note, stands ? answer!.State : Approval.Open, answer, answer != null && !stands),
        ];
    }

    private static string Subject(PlanLineKey line) => $"{line.ITEMNUM}|{line.Warehouse}|{line.VendorCode}|{line.TransportMode}";

    /// <summary>Records one request or answer for several order lines, all or none; what is wrong with it, else null. The approver's limit is on what they come to together.</summary>
    public string? RecordAll(OrderBatch request, string by, DateTime? at = null)
    {
        DateTime now = at ?? DateTime.UtcNow;
        if (Approval.Broken(request.State, request.On, now) is string broken) return broken;
        string? note = string.IsNullOrWhiteSpace(request.Note) ? null : request.Note.Trim();
        if (request.State == Approval.Approved && note == null) return Approval.Unsaid;
        if (request.Orders.Count == 0) return "Choose an order to ask for.";
        if (request.Orders.Select(o => o.Line).Distinct().Count() < request.Orders.Count) return "An order is in the request twice.";
        if (Of(request.Day) is not List<LargeOrder> large) return $"No plan of {request.Day:yyyy-MM-dd} is published.";
        Dictionary<PlanLineKey, LargeOrder> known = large.ToDictionary(o => o.Line);
        foreach (AskedOrder asked in request.Orders)
        {
            if (!known.TryGetValue(asked.Line, out LargeOrder? order)) return $"{asked.Line.ITEMNUM} needs no approval as it is decided now: read it again.";
            if (order.Quantity != asked.Quantity) return $"{asked.Line.ITEMNUM} is decided at {order.Quantity} now, not {asked.Quantity}: read it again.";
            if (request.State == Approval.Asked && order.State == Approval.Approved) return $"{asked.Line.ITEMNUM} is approved already: record that it was declined to take it back.";
        }
        if (new Approvers(path).OfOrders().FirstOrDefault(a => a.Id == request.ApproverId) is not Approver approver)
            return "Say who was asked: an approver of orders who is not retired (qms approver save --orders).";
        long together = request.Orders.Sum(o => known[o.Line].Amount), limit = approver.OrdersLimit!.Value;
        if (together > limit)
            return string.Create(CultureInfo.InvariantCulture, $"{approver.Name} may approve orders up to {limit:#,0} yen, and this is {together:#,0}: ask someone who may.");
        _log.Insert(request.Day, [.. request.Orders.Select(o => new ApprovalEntry(Subject(o.Line), o.Quantity, known[o.Line].Amount))], request.State, approver, limit, request.On, note, by, now);
        return null;
    }
}
