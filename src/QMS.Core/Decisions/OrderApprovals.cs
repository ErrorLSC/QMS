using System.Globalization;
using Microsoft.Data.Sqlite;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Fcl;

namespace QMS.Core.Decisions;

/// <summary>
/// An order line too large to go to the buyers on the planner's word: what was decided of it, how many of those customers
/// wait for (<paramref name="Waited"/>), what the others, which fill the stock, are worth at standard cost
/// (<paramref name="Amount"/>), and how the question stands (<see cref="Approval"/>).
/// </summary>
/// <param name="Earlier">The last answer was about less, or was no approval of this quantity: to be asked again.</param>
public sealed record LargeOrder(
    PlanLineKey Line, string? ITEMDESC, long Quantity, long Waited, long Amount, long Available, long OnOrder, double SafetyStock, double Forecast, long LeadDays,
    DateOnly? NeedDate, long DecisionId, string DecidedBy, string? Note, string State, ApprovalAnswer? Answer, bool Earlier)
{
    public bool Held => State != Approval.Approved;
}

/// <summary>An order line as planned: what it brings and when, and the stock of its item there.</summary>
public sealed record PlannedOrder(PlanLineKey Line, string Plan, long OrderQty, DateOnly ArrivalDate, long AvailableStock, long OnOrder);

/// <summary>An order line asked for: which, and the quantity the planner saw.</summary>
public sealed record AskedOrder(PlanLineKey Line, long Quantity);

/// <summary>One answer to one e-mail, for every order line in it.</summary>
public sealed record OrderBatch(DateOnly Day, IReadOnlyList<AskedOrder> Orders, string State, long ApproverId, DateOnly On, string? Note);

/// <summary>
/// Large replenishment: an order line whose pieces that only fill the stock, no customer waiting for them, are worth more
/// than <see cref="Above"/> is the buyers' only once someone entitled to has approved it.
/// </summary>
/// <remarks>
/// <para>
/// Asked of what the planner decided, at the quantity decided, valued at standard cost, less the pieces customers wait for
/// (<see cref="Waited"/>): by the pieces, not by the reason of the line, or one piece owed would let any replenishment
/// through with it. Not of a flight that was approved as one, nor of a line the buyers have at that quantity or more already.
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
        string ITEMNUM, string Warehouse, string VendorCode, string TransportMode, string? ITEMDESC, string Plan, long OrderQty, DateOnly ArrivalDate, long AvailableStock, long OnOrder, double SafetyStock,
        double Forecast_within_LT, long LeadDays, DateOnly? NeedDate, string Source, long? DecisionId, long? DecidedQty, string? Note, string? DecidedBy, bool Stale);

    private readonly OverridesFile _file = new(path);
    private readonly ApprovalLog _log = new(path, ApprovalLog.Order);

    /// <summary>The yen above which a replenishment line needs an approval.</summary>
    public long Above
    {
        get
        {
            using SqliteConnection connection = _file.Open();
            using SqliteCommand command = connection.Command("SELECT above FROM order_approval_rule ORDER BY id DESC LIMIT 1");
            return (long)command.ExecuteScalar()!;
        }
    }

    /// <summary>Sets <see cref="Above"/>; those before are kept.</summary>
    public void Set(long above, string by)
    {
        if (above < 0) throw new ArgumentException($"The approval threshold must be 0 yen or more, not {above}.", nameof(above));
        using SqliteConnection connection = _file.Open();
        connection.Run("INSERT INTO order_approval_rule (above, set_by, set_at) VALUES ($above, $by, $at)",
            ("$above", above), ("$by", by), ("$at", PlannersSql.Text(DateTime.UtcNow)));
    }

    /// <summary>
    /// The pieces each line brings that customers wait for: what is owed beyond the stock (available below 0), and beyond
    /// what is on order too but for a bridge, which is flown to be there before it. What is owed of an item counts once,
    /// for the lines there first, as planned; for an order placed by hand, what the plan's lines leave.
    /// </summary>
    public static Dictionary<PlanLineKey, long> Waited(IEnumerable<PlannedOrder> lines)
    {
        Dictionary<PlanLineKey, long> waited = [];
        foreach (var item in lines.GroupBy(l => (l.Line.ITEMNUM, l.Line.Warehouse)))
        {
            long brought = 0;
            foreach (PlannedOrder l in item.OrderBy(l => l.Plan == ProposedOrders.Manual).ThenBy(l => l.Plan != SmartMrp.Bridge).ThenBy(l => l.ArrivalDate).ThenBy(l => l.Line.VendorCode, StringComparer.Ordinal).ThenBy(l => l.Line.TransportMode, StringComparer.Ordinal))
            {
                long owed = Math.Max(-(l.AvailableStock + (l.Plan == SmartMrp.Bridge ? 0 : l.OnOrder)), 0);
                waited[l.Line] = Math.Max(owed - brought, 0);
                brought += l.OrderQty;
            }
        }
        return waited;
    }

    /// <summary>What <paramref name="quantity"/> pieces are worth but for those <paramref name="waited"/> for, at <paramref name="cost"/> yen each.</summary>
    public static long Replenishment(long quantity, long waited, double cost) => (long)Math.Round(Math.Max(quantity - waited, 0) * cost);

    /// <summary>The day's large orders as decided on its plan as it is now; null where the day is not published.</summary>
    public List<LargeOrder>? Of(DateOnly day)
    {
        if (worklist.ForBuyers(day) is not DataFrame rows) return null;
        using (rows) return Of(rows, BuyerOrders.LastSent(_file, day), day);
    }

    /// <param name="rows">The lines for the buyers (<see cref="Worklist.ForBuyers"/>).</param>
    internal List<LargeOrder> Of(DataFrame rows, IReadOnlyList<SentLine> sent, DateOnly day)
    {
        List<Line> lines = rows.AsQueryable<Line>().Where(l => l.Source != Worklist.Flight).ToList(), decided = [.. lines.Where(l => l.DecidedQty > 0 && !l.Stale)];
        if (decided.Count == 0) return [];
        PlanLineKey Key(Line l) => new(day, l.ITEMNUM, l.Warehouse, l.VendorCode, l.TransportMode);
        Dictionary<PlanLineKey, long> waited = Waited(lines.Select(l => new PlannedOrder(Key(l), l.Plan, l.OrderQty, l.ArrivalDate, l.AvailableStock, l.OnOrder)));
        long above = Above;
        Dictionary<string, double> costs = worklist.Costs([.. decided.Select(l => l.ITEMNUM).Distinct()]);
        Dictionary<(string, string, string, string), long> told = sent.ToDictionary(s => (s.ITEMNUM, s.Warehouse, s.VendorCode, s.TransportMode), s => s.Quantity);
        Dictionary<string, ApprovalAnswer> answers = _log.Of(day).GroupBy(a => a.Subject).ToDictionary(g => g.Key, g => g.Last());
        return
        [
            .. from l in decided
               let quantity = l.DecidedQty!.Value
               let key = Key(l)
               let customers = Math.Min(waited[key], quantity)
               let amount = Replenishment(quantity, customers, costs.GetValueOrDefault(l.ITEMNUM))
               where amount > above && quantity > told.GetValueOrDefault((l.ITEMNUM, l.Warehouse, l.VendorCode, l.TransportMode))
               let answer = answers.GetValueOrDefault(Subject(key))
               // Approved up to its quantity and amount; asked or declined of that quantity alone.
               let stands = answer != null && (answer.State == Approval.Approved ? quantity <= answer.Quantity && amount <= answer.Amount : quantity == answer.Quantity)
               orderby amount descending, l.ITEMNUM
               select new LargeOrder(
                   key, l.ITEMDESC, quantity, customers, amount, l.AvailableStock, l.OnOrder, l.SafetyStock, l.Forecast_within_LT, l.LeadDays, l.NeedDate, l.DecisionId!.Value,
                   l.DecidedBy!, l.Note, stands ? answer!.State : Approval.Open, answer, answer != null && !stands),
        ];
    }

    private static string Subject(PlanLineKey line) => $"{line.ITEMNUM}|{line.Warehouse}|{line.VendorCode}|{line.TransportMode}";

    /// <summary>Records one request or answer for several order lines, all or none; what is wrong with it, else null. The approver's limit is on what they come to together.</summary>
    public string? RecordAll(OrderBatch request, string by, DateTime? at = null) => Record(request, by, at).Message;

    /// <summary>The same, and whether it was refused for what changed since the asker looked (<see cref="DecisionRefusal.Republished"/>).</summary>
    public (DecisionRefusal? Refusal, string? Message) Record(OrderBatch request, string by, DateTime? at = null)
    {
        static (DecisionRefusal?, string?) No(string why) => (DecisionRefusal.Invalid, why);
        DateTime now = at ?? DateTime.UtcNow;
        if (Approval.Broken(request.State, request.On, now) is string broken) return No(broken);
        string? note = string.IsNullOrWhiteSpace(request.Note) ? null : request.Note.Trim();
        if (request.State == Approval.Approved && note == null) return No(Approval.Unsaid);
        if (request.Orders.Count == 0) return No("Select at least one order.");
        if (request.Orders.Select(o => o.Line).Distinct().Count() < request.Orders.Count) return No("The request contains duplicate orders.");
        if (Of(request.Day) is not List<LargeOrder> large) return (DecisionRefusal.NotPublished, $"No published plan exists for {request.Day:yyyy-MM-dd}.");
        Dictionary<PlanLineKey, LargeOrder> known = large.ToDictionary(o => o.Line);
        foreach (AskedOrder asked in request.Orders)
        {
            if (!known.TryGetValue(asked.Line, out LargeOrder? order)) return (DecisionRefusal.Republished, $"{asked.Line.ITEMNUM} no longer requires approval. Reload the page.");
            if (order.Quantity != asked.Quantity) return (DecisionRefusal.Republished, $"{asked.Line.ITEMNUM} now has a quantity of {order.Quantity} instead of {asked.Quantity}. Reload the page.");
            if (request.State == Approval.Asked && order.State == Approval.Approved) return No($"{asked.Line.ITEMNUM} is already approved. To revoke the approval, record it as declined.");
        }
        if (new Approvers(path).OfOrders().FirstOrDefault(a => a.Id == request.ApproverId) is not Approver approver)
            return No("Select an active approver with order authority.");
        if (request.Orders.Select(o => Approval.Own(request.State, approver, known[o.Line].DecidedBy, $"placed the order for {o.Line.ITEMNUM}")).FirstOrDefault(no => no != null) is string own) return No(own);
        long together = request.Orders.Sum(o => known[o.Line].Amount), limit = approver.OrdersLimit!.Value;
        if (together > limit)
            return No(string.Create(CultureInfo.InvariantCulture, $"{approver.Name} is authorized up to {limit:#,0} yen. The request totals {together:#,0} yen."));
        _log.Insert(request.Day, [.. request.Orders.Select(o => new ApprovalEntry(Subject(o.Line), o.Quantity, known[o.Line].Amount))], request.State, approver, limit, request.On, note, by, now);
        return (null, null);
    }
}
