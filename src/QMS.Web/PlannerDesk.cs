using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Decisions;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.Storage;

namespace QMS.Web;

/// <summary>A line to decide on as the page shows it: the order proposed, what it is worth, and the decision on it.</summary>
/// <param name="Value">At the item's standard cost (IIM.ISCST); null where it has none.</param>
/// <param name="NeedDate">None for a line of the box with nothing due now: it comes early, so it is not late either.</param>
/// <param name="State">One of <see cref="OrderState"/>.</param>
public sealed record OrderRow(
    string ITEMNUM, string? ITEMDESC, string Warehouse, string VendorCode, string TransportMode, string Source, string Plan, long OrderQty, long DueQty, long EarlyQty,
    double? Value, DateOnly? NeedDate, DateOnly ArrivalDate, string InTime, long LeadDays, long MOQ, string DemandType, string ActivityLevel, long AvailableStock,
    long OnOrder, double SafetyStock, double Forecast_within_LT, string? OrderReason, DateOnly? ShipWeekStart, string? Why, long? DecidedQty, string? ReasonCode,
    string? Note, string? DecidedBy, DateTime? DecidedAt, string State)
{
    public PlanLineKey Key(DateOnly day) => new(day, ITEMNUM, Warehouse, VendorCode, TransportMode);
}

/// <summary>Where a line stands.</summary>
public static class OrderState
{
    /// <summary>Not decided; approved as recommended; at another quantity; at none; decided on a plan published again since.</summary>
    public const string Open = "open", Approved = "approved", Changed = "changed", Rejected = "rejected", Stale = "stale";

    public static readonly IReadOnlyList<string> All = [Open, Stale, Approved, Changed, Rejected];
}

/// <summary>A day's lines, as a frame queries run on, the plan version they are of, and what to mind of the decisions so far.</summary>
public sealed record OrderBook(DateOnly Day, long Version, DataFrame Frame, HeldBack Held, long Replaced) : IDisposable
{
    public IQueryable<OrderRow> Rows => Frame.AsQueryable<OrderRow>();

    public void Dispose() => Frame.Dispose();
}

/// <summary>A flight the rule stops, as it stands, and who waits without it.</summary>
public sealed record FlightCase(FlightRow Row, Waiting Waiting);

/// <summary>A day's cargo for the sailings, the charges of its vendors, and the items' descriptions.</summary>
public sealed record LoadingBook(DateOnly Day, IReadOnlyList<LoadLine> Lines, IReadOnlyDictionary<string, Lane> Lanes, IReadOnlyDictionary<string, string?> Names);

/// <summary>What is wrong with an item, and why, in the planners' words.</summary>
public sealed record ItemIssue(string Symptom, DateOnly NeedDate, double ShortQty, IReadOnlyList<IssueCause> Causes);

/// <summary>A cause of an issue, and what to do about it.</summary>
public sealed record IssueCause(string Label, string Action, string? Detail);

/// <summary>An item behind a line: which supply meets which of its demand, and its exceptions.</summary>
public sealed record ItemStory(IReadOnlyList<Peg> Pegs, IReadOnlyList<ItemIssue> Issues);

/// <summary>
/// What the planners' pages read and do: a published day's orders with their decisions, an item's story, decisions made.
/// Every page open hears of a decision (<see cref="Changed"/>).
/// </summary>
public sealed class PlannerDesk(PlanLake lake, Worklist worklist, DecisionStore decisions, BuyerOrders buyers, CauseLabels labels, FlightApprovals approvals)
{
    private sealed record Name(string ITEMNUM, string? IDESC);

    private sealed record Line(
        string ITEMNUM, string? ITEMDESC, string Warehouse, string VendorCode, string TransportMode, string Source, string Plan, long OrderQty, long? DueQty,
        long? EarlyQty, DateOnly? NeedDate, DateOnly ArrivalDate, string InTime, long LeadDays, long MOQ, string DemandType, string ActivityLevel,
        long AvailableStock, long OnOrder, double SafetyStock, double Forecast_within_LT, string? OrderReason, DateOnly? ShipWeekStart, string? Why,
        long? DecidedQty, string? ReasonCode, string? Note, string? DecidedBy, DateTime? DecidedAt, bool Stale);

    /// <summary>A day's decisions changed, made on this server.</summary>
    public event Action<DateOnly>? Changed;

    /// <summary>The days with a published plan, the newest first.</summary>
    public List<DateOnly> Days() => lake.PublishedDays(MrpTable.Name);

    /// <summary>The reasons a decision may give.</summary>
    public List<Reason> Reasons() => decisions.Reasons();

    /// <summary>The day's lines; null where it is not published.</summary>
    public OrderBook? Open(DateOnly day)
    {
        if (worklist.Version(day) is not long version || worklist.Of(day) is not DataFrame lines) return null;
        using (lines)
        using (DataFrame costs = new LakeWarehouse(lake).Read("IIM", "ITEMNUM", "ISCST"))
        using (DataFrame? replaced = worklist.Replaced(day))
            return new(day, version, Rows(lines.AsQueryable<Line>(), costs.AsQueryable<ItemCost>()).ToDataFrame(), buyers.Open(day)!.Value.Held, replaced?.Height ?? 0);

        static IQueryable<OrderRow> Rows(IQueryable<Line> lines, IQueryable<ItemCost> costs) =>
            from l in lines
            join c in costs on l.ITEMNUM equals c.ITEMNUM into priced
            from c in priced.DefaultIfEmpty()
            orderby l.VendorCode, l.TransportMode, l.ITEMNUM, l.Warehouse
            select new OrderRow(
                l.ITEMNUM, l.ITEMDESC, l.Warehouse, l.VendorCode, l.TransportMode, l.Source, l.Plan, l.OrderQty, l.DueQty ?? l.OrderQty, l.EarlyQty ?? 0,
                c == null ? null : l.OrderQty * c.ISCST, l.DueQty == 0 ? null : l.NeedDate, l.ArrivalDate, l.DueQty == 0 ? "Y" : l.InTime, l.LeadDays, l.MOQ, l.DemandType, l.ActivityLevel, l.AvailableStock,
                l.OnOrder, l.SafetyStock, l.Forecast_within_LT, l.OrderReason, l.ShipWeekStart, l.Why, l.DecidedQty, l.ReasonCode, l.Note, l.DecidedBy, l.DecidedAt,
                l.DecidedQty == null ? OrderState.Open : l.Stale ? OrderState.Stale : l.DecidedQty == 0 ? OrderState.Rejected
                    : l.DecidedQty == l.OrderQty ? OrderState.Approved : OrderState.Changed);
    }

    /// <summary>The lines a planner asked for: a state, a source, a vendor, a mode (each null: all), and a text in the item's number or description.</summary>
    public static IQueryable<OrderRow> Filter(IQueryable<OrderRow> rows, string? state, string? source, string? vendor, string? mode, string? text)
    {
        if (!string.IsNullOrEmpty(state)) rows = rows.Where(r => r.State == state);
        if (!string.IsNullOrEmpty(source)) rows = rows.Where(r => r.Source == source);
        if (!string.IsNullOrEmpty(vendor)) rows = rows.Where(r => r.VendorCode == vendor);
        if (!string.IsNullOrEmpty(mode)) rows = rows.Where(r => r.TransportMode == mode);
        if (text?.Trim().ToUpperInvariant() is { Length: > 0 } wanted)
            rows = rows.Where(r => r.ITEMNUM.ToUpper().Contains(wanted) || (r.ITEMDESC ?? "").ToUpper().Contains(wanted));
        return rows;
    }

    /// <summary>Who may approve a flight.</summary>
    public List<Approver> Approvers() => approvals.Approvers();

    /// <summary>The day's flights that need an approval, those not asked for first, the most pieces it is sooner for before; null where it is not published.</summary>
    public (long Version, List<FlightCase> Cases)? Flights(DateOnly day)
    {
        if (worklist.Version(day) is not long version || approvals.Of(day) is not List<FlightRow> rows) return null;
        if (rows.Count == 0) return (version, []);
        using DataFrame? pegs = Published(Pegging.Name, day);
        string[] items = [.. rows.Select(r => r.Flight.ITEMNUM).Distinct()];
        ILookup<(string, string), Peg> byItem = (pegs == null ? [] : pegs.AsQueryable<Peg>().Where(p => items.Contains(p.ITEMNUM) && p.DemandKind != "").ToList()).ToLookup(p => (p.ITEMNUM, p.Warehouse));
        return (version,
        [
            .. rows.Select(r => new FlightCase(r, Waiting.Of(byItem[(r.Flight.ITEMNUM, r.Flight.Warehouse)], r.Flight.ArrivalDate, r.Flight.OrderQty)))
                .OrderBy(c => c.Row.State == FlightApprovals.Open ? 0 : c.Row.State == FlightApprovals.Asked ? 1 : 2).ThenByDescending(c => c.Waiting.Helped),
        ]);
    }

    /// <summary>How many of the day's flights would help someone who waits, and nobody has asked for yet.</summary>
    public int FlightsOpen(DateOnly day) => Flights(day)?.Cases.Count(c => c.Row.State == FlightApprovals.Open && c.Waiting.Helped > 0) ?? 0;

    /// <summary>Records an approver asked, or their answer; what is wrong with it, else null.</summary>
    public string? Answer(AnswerRequest answer, long seen) => Told(answer.Line.PlanDate, approvals.Record(answer, seen, Environment.UserName).Message);

    /// <summary>Records one request or answer for several flights; what is wrong with it, else null.</summary>
    public string? Answer(BatchRequest answer, long seen) => Told(answer.Day, approvals.RecordAll(answer, seen, Environment.UserName).Message);

    /// <summary>Records that a flight is not worth asking for; what is wrong with it, else null.</summary>
    public string? Drop(PlanLineKey line, string reason, string? note, long seen) => Told(line.PlanDate, approvals.Drop(line, reason, note, seen, Environment.UserName).Message);

    private string? Told(DateOnly day, string? refusal)
    {
        if (refusal == null) Changed?.Invoke(day);
        return refusal;
    }

    /// <summary>The day's sailings to load; null where its plan kept none, or was kept before it kept their charges.</summary>
    public LoadingBook? Loading(DateOnly day)
    {
        using DataFrame? lanes = Published(Core.Fcl.Loading.Lanes, day), lines = Published(Consolidation.Name, day), open = Published(Consolidation.OpenName, day);
        if (lanes == null || lanes.IsEmpty) return null;
        List<LoadLine> cargo = Core.Fcl.Loading.Of(lines?.AsQueryable<ConsolidationLine>().ToList() ?? [], open?.AsQueryable<OpenCargoLine>().ToList() ?? [], day);
        string[] items = [.. cargo.Select(l => l.ITEMNUM).Distinct()];
        using DataFrame masters = new LakeWarehouse(lake).Read("IIM", "ITEMNUM", "IDESC");
        return new(day, cargo, lanes.AsQueryable<LaneRow>().ToList().ToDictionary(l => l.VendorCode, l => l.ToLane()),
            masters.AsQueryable<Name>().Where(n => items.Contains(n.ITEMNUM)).ToList().DistinctBy(n => n.ITEMNUM).ToDictionary(n => n.ITEMNUM, n => n.IDESC));
    }

    /// <summary>The item's pegs and exceptions in the day's published plan.</summary>
    public ItemStory Story(DateOnly day, string item, string warehouse)
    {
        using DataFrame? pegs = Published(Pegging.Name, day), symptoms = Published(PlanExceptions.Name, day), causes = Published(PlanExceptions.Causes, day);
        List<Peg> story = pegs == null ? [] : pegs.AsQueryable<Peg>().Where(p => p.ITEMNUM == item && p.Warehouse == warehouse && p.DemandKind != "").ToList();
        List<PlanException> found = symptoms == null ? [] : symptoms.AsQueryable<PlanException>().Where(e => e.ITEMNUM == item && e.Warehouse == warehouse).ToList();
        if (found.Count == 0) return new(story, []);
        string[] ids = [.. found.Select(e => e.ExceptionId)];
        ILookup<string, ExceptionCause> why = (causes == null ? [] : causes.AsQueryable<ExceptionCause>().Where(c => ids.Contains(c.ExceptionId)).ToList()).ToLookup(c => c.ExceptionId);
        Dictionary<string, CauseLabel> words = labels.All().ToDictionary(l => l.Code);
        return new(story,
        [
            .. found.OrderBy(e => e.NeedDate).Select(e => new ItemIssue(e.Symptom, e.NeedDate, e.ShortQty,
                [.. why[e.ExceptionId].Select(c => words.TryGetValue(c.CauseCode, out CauseLabel? word) ? new IssueCause(word.Label, word.Action, c.Detail) : new(c.CauseCode, "", c.Detail))])),
        ]);
    }

    /// <summary>Records the decisions, all or none, on the plan version the planner saw; every open page hears of it.</summary>
    public DecisionsOutcome Decide(OrderBook book, IReadOnlyList<DecisionRequest> requests)
    {
        DecisionsOutcome outcome = worklist.DecideAll(book.Day, requests, book.Version, Environment.UserName);
        if (outcome.Refusal == null) Changed?.Invoke(book.Day);
        return outcome;
    }

    private DataFrame? Published(string table, DateOnly day) =>
        lake.SnapshotOf(table, PlanLake.Tag(day)) == null ? null : lake.ReadDay(table, day, PlanLake.Tag(day));
}
