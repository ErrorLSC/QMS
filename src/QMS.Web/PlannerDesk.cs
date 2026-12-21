using QMS.Core.Runs;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Accounts;
using QMS.Core.Decisions;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.Scenarios;
using QMS.Core.Storage;

namespace QMS.Web;

/// <summary>A line to decide on as the page shows it: the order proposed, what it is worth, and the decision on it.</summary>
/// <param name="Value">At the item's standard cost (IIM.ISCST); null where it has none.</param>
/// <param name="NeedDate">None for a line of the container with nothing due now: it comes early, so it is not late either.</param>
/// <param name="State">One of <see cref="OrderState"/>.</param>
/// <param name="PieceKg">What a piece weighs, packed, an estimate as its litres are; null where nobody knows.</param>
public sealed record OrderRow(
    string ITEMNUM, string? ITEMDESC, string Warehouse, string VendorCode, string TransportMode, string Source, string Plan, long OrderQty, long DueQty, long EarlyQty,
    double? Value, DateOnly? NeedDate, DateOnly ArrivalDate, string InTime, long LeadDays, long MOQ, string DemandType, string ActivityLevel, long AvailableStock,
    long OnOrder, double SafetyStock, double Forecast_within_LT, string? OrderReason, DateOnly? ShipWeekStart, string? Why, long? DecidedQty, string? ReasonCode,
    string? Note, string? DecidedBy, DateTime? DecidedAt, string State, double? PieceKg = null, double? PieceLitres = null)
{
    public PlanLineKey Key(DateOnly day) => new(day, ITEMNUM, Warehouse, VendorCode, TransportMode);

    /// <summary>Whether the buyers have it at <paramref name="quantity"/> only once someone approved it (<see cref="OrderApprovals"/>): the pieces beyond those <paramref name="waited"/> for are worth more than <paramref name="above"/> yen.</summary>
    public bool IsLarge(long quantity, long waited, long above) =>
        Plan != SmartMrp.Transfer && OrderQty > 0 && Value is double value && OrderApprovals.Replenishment(quantity, waited, value / OrderQty) > above;

    /// <summary>The line as planned, for <see cref="OrderApprovals.Waited"/>.</summary>
    public PlannedOrder Planned(DateOnly day) => new(Key(day), Plan, OrderQty, ArrivalDate, AvailableStock, OnOrder);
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

/// <summary>What is wrong with an item, and why, in the planners' words.</summary>
public sealed record ItemIssue(string Symptom, DateOnly NeedDate, double ShortQty, IReadOnlyList<IssueCause> Causes);

/// <summary>A cause of an issue, and what to do about it.</summary>
public sealed record IssueCause(string Label, string Action, string? Detail);

/// <summary>An item behind a line: which supply meets which of its demand, and its exceptions.</summary>
/// <param name="Chain">The pegs across the warehouses of the item here: what a transfer it is sent meets at the warehouse that sends it, and what a transfer it sends meets where it goes.</param>
public sealed record ItemStory(IReadOnlyList<Peg> Pegs, IReadOnlyList<ItemIssue> Issues, IReadOnlyList<PegLink>? Chain = null);

/// <summary>
/// What the planners' pages read and do: a published day's orders with their decisions, an item's story, decisions made
/// (<see cref="OrdersDesk"/>, <see cref="ApprovalDesk"/> and <see cref="LoadingDesk"/>, which the API asks too).
/// Every page open hears of a decision (<see cref="Changed"/>).
/// </summary>
public sealed class PlannerDesk(PlanLake lake, Worklist worklist, DecisionStore decisions, BuyerOrders buyers, CauseLabels labels, Approvers approvers, OrderApprovals large, InactiveItems inactive, RunDesk runs, OrdersDesk orders, ApprovalDesk approvals, LoadingDesk loadings)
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
        using (DataFrame volumes = lake.Published(Cargo.Name, day) ?? DataFrame.From<ItemVolume>([]))
        using (DataFrame? replaced = worklist.Replaced(day))
            return new(day, version, Rows(lines.AsQueryable<Line>(), costs.AsQueryable<ItemCost>(), volumes.AsQueryable<ItemVolume>()).ToDataFrame(), buyers.Open(day)!.Value.Held, replaced?.Height ?? 0);

        static IQueryable<OrderRow> Rows(IQueryable<Line> lines, IQueryable<ItemCost> costs, IQueryable<ItemVolume> volumes) =>
            from l in lines
            join c in costs on l.ITEMNUM equals c.ITEMNUM into priced
            from c in priced.DefaultIfEmpty()
            join w in volumes on l.ITEMNUM equals w.ITEMNUM into weighed
            from w in weighed.DefaultIfEmpty()
            orderby l.VendorCode, l.TransportMode, l.ITEMNUM, l.Warehouse
            select new OrderRow(
                l.ITEMNUM, l.ITEMDESC, l.Warehouse, l.VendorCode, l.TransportMode, l.Source, l.Plan, l.OrderQty, l.DueQty ?? l.OrderQty, l.EarlyQty ?? 0,
                c == null ? null : l.OrderQty * c.ISCST, l.DueQty == 0 ? null : l.NeedDate, l.ArrivalDate, l.DueQty == 0 ? "Y" : l.InTime, l.LeadDays, l.MOQ, l.DemandType, l.ActivityLevel, l.AvailableStock,
                l.OnOrder, l.SafetyStock, l.Forecast_within_LT, l.OrderReason, l.ShipWeekStart, l.Why, l.DecidedQty, l.ReasonCode, l.Note, l.DecidedBy, l.DecidedAt,
                l.DecidedQty == null ? OrderState.Open : l.Stale ? OrderState.Stale : l.DecidedQty == 0 ? OrderState.Rejected
                    : l.DecidedQty == l.OrderQty ? OrderState.Approved : OrderState.Changed,
                w == null ? null : (double?)w.GrossKg, w == null ? null : (double?)w.Litres);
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
    public List<Approver> Approvers() => approvers.OfFlights();

    /// <summary>The day's flights that need an approval, those not asked for first, the most pieces it is sooner for before; null where it is not published.</summary>
    public (long Version, List<FlightCase> Cases)? Flights(DateOnly day) => approvals.Flights(day);

    /// <summary>How many of the day's flights would help someone who waits, and nobody has asked for yet.</summary>
    public int FlightsOpen(DateOnly day) => Flights(day)?.Cases.Count(c => c.WorthAsking) ?? 0;

    /// <summary>Records an approver asked, or their answer; what is wrong with it, else null.</summary>
    public string? Answer(Person by, AnswerRequest answer, long seen) =>
        Answer(by, new BatchRequest(answer.Line.PlanDate, [new(answer.Line, answer.Quantity)], answer.State, answer.ApproverId, answer.On, answer.Note), seen);

    /// <summary>Records one request or answer for several flights; what is wrong with it, else null.</summary>
    public string? Answer(Person by, BatchRequest answer, long seen) => Told(answer.Day, approvals.Answer(by, answer, seen).Message);

    /// <summary>Records that a flight is not worth asking for; what is wrong with it, else null.</summary>
    public string? Drop(Person by, PlanLineKey line, string reason, string? note, long seen) => Told(line.PlanDate, approvals.Drop(by, line, reason, note, seen).Message);

    /// <summary>An item of the item master, to order by hand; null where there is none of that number.</summary>
    public ItemChoice? Find(string item) => orders.Find(item);

    /// <summary>The item's figures and routes as the plan of <paramref name="day"/> has them, or why they cannot be told.</summary>
    public (ItemQuote? Quote, string? Refusal) Quote(DateOnly day, string item, string warehouse) => orders.Quote(day, item, warehouse);

    /// <summary>Places an order by hand on the plan the planner sees.</summary>
    public DecisionOutcome Order(Person by, OrderBook book, ManualOrder order)
    {
        DecisionOutcome outcome = orders.Order(by, order, book.Version);
        if (outcome.Refusal == null) Changed?.Invoke(book.Day);
        return outcome;
    }

    /// <summary>Another plan of the day is published now: the pages read it anew.</summary>
    public void Republished(DateOnly day) => Changed?.Invoke(day);

    /// <summary>Publishes the draft that waits as the plan of its day (<see cref="RunDesk.PublishDraft"/>); what keeps it from it, else null.</summary>
    public string? PublishDraft(Person by, long? seen)
    {
        (DateOnly? done, string? refusal) = runs.PublishDraft(by, seen);
        if (done is DateOnly day) Republished(day);
        return refusal;
    }

    private string? Told(DateOnly day, string? refusal)
    {
        if (refusal == null) Changed?.Invoke(day);
        return refusal;
    }

    /// <summary>The day's sailings to load; null where its plan kept none, or was kept before it kept their charges.</summary>
    public LoadingBook? Loading(DateOnly day) => loadings.Open(day);

    public TransferBook? Transfers(DateOnly day) => loadings.Transfers(day);

    /// <summary>Records the PO lines' weeks as settled with the vendor, null to hold one: every run keeps to them.</summary>
    public string? Settle(Person by, DateOnly day, IEnumerable<LoadLine> lines, Func<LoadLine, int?> week) =>
        Told(day, loadings.Settle(by, day, [.. lines.Where(l => l.PONUM != null).Select(l => new SettledLine(l.PONUM!, l.POLINE!, week(l)))]).Message);

    /// <summary>Leaves the PO lines to the plan again.</summary>
    public string? Release(Person by, DateOnly day, IEnumerable<LoadLine> lines) =>
        Told(day, loadings.Release(by, day, [.. lines.Where(l => l.PONUM != null).Select(l => new PoLine(l.PONUM!, l.POLINE!))]).Message);

    /// <summary>Records the transfer orders' weeks as agreed, null to hold one: every run keeps to them.</summary>
    public string? SettleTransfers(Person by, DateOnly day, IEnumerable<Core.Network.TruckLine> lines, Func<Core.Network.TruckLine, int?> week) =>
        Told(day, loadings.Settle(by, day, [.. lines.Where(l => l.PONUM != null).Select(l => new SettledLine(l.PONUM!, l.POLINE!, week(l)))]).Message);

    /// <summary>Leaves the transfer orders to the plan again.</summary>
    public string? ReleaseTransfers(Person by, DateOnly day, IEnumerable<Core.Network.TruckLine> lines) =>
        Told(day, loadings.Release(by, day, [.. lines.Where(l => l.PONUM != null).Select(l => new PoLine(l.PONUM!, l.POLINE!))]).Message);

    /// <summary>The supply network of the newest plan: who sends what to whom, and the transfers planned; null where nothing is published.</summary>
    public NetworkMap? Network()
    {
        if (Days() is not [DateOnly day, ..]) return null;
        using DataFrame? volumes = lake.Published(Cargo.Name, day), transfers = lake.Published(Core.Network.Transfers.Name, day), pegs = lake.Published(Pegging.Name, day), exceptions = lake.Published(PlanExceptions.Name, day);
        using DataFrame sizes = volumes?.Clone() ?? DataFrame.From<ItemVolume>([]);
        return NetworkMap.Of(Store(day), day, lake.WarehouseNames(), sizes.AsQueryable<ItemVolume>(),
            transfers?.AsQueryable<Core.Network.PlannedTransfer>().ToList() ?? [], pegs?.AsQueryable<Peg>().Where(p => p.DemandKind == Pegging.Transfer).ToList() ?? [],
            exceptions?.AsQueryable<PlanException>().ToList() ?? []);
    }

    /// <summary>The day's return to forecast; null where its plan kept none.</summary>
    public PromiseBook? Promises(DateOnly day)
    {
        using DataFrame? weeks = lake.Published(ReturnToForecast.Name, day);
        if (weeks == null) return null;
        using DataFrame masters = new LakeWarehouse(lake).Read("IIM", "ITEMNUM", "IDESC"), named = masters.Unique(["ITEMNUM"]);
        return new(day, PromiseBook.Of(weeks, named).ToDataFrame());
    }

    /// <summary>The day's stock against the most each item needs; null where its plan kept none.</summary>
    public StockBook? Stock(DateOnly day)
    {
        using DataFrame? levels = lake.Published(StockHealth.Name, day);
        if (levels == null) return null;
        using DataFrame kinds = lake.Published(DemandTypeTable.Name, day) ?? DataFrame.From<DemandClass>([]);
        LakeWarehouse warehouse = new(lake);
        using DataFrame masters = warehouse.Read("IIM", "ITEMNUM", "IDESC"), named = masters.Unique(["ITEMNUM"]);
        using DataFrame costs = warehouse.Read("IIM", "ITEMNUM", "ISCST"), costed = costs.Unique(["ITEMNUM"]);
        return new(day, StockBook.Of(levels, named, costed, kinds).ToDataFrame());
    }

    /// <summary>The day's supply without demand, each with its reason; null where the day is not published.</summary>
    public ExcessBook? Excess(DateOnly day)
    {
        using DataFrame? pegs = lake.Published(Pegging.Name, day);
        if (pegs == null) return null;
        using DataFrame? kept = lake.Published(Core.Runs.PlanParameters.Name, day);
        int horizon = kept?.AsQueryable<Core.Runs.PlanParameter>().Where(p => p.Step == "mrp" && p.Name == "forecast.horizon_weeks").ToList().FirstOrDefault() is { } h
            && int.TryParse(h.Value, System.Globalization.CultureInfo.InvariantCulture, out int weeks) && weeks > 0 ? weeks : ForecastParams.DefaultHorizonWeeks;
        using DataFrame kinds = lake.Published(DemandTypeTable.Name, day) ?? DataFrame.From<DemandClass>([]);
        LakeWarehouse warehouse = new(lake);
        using DataFrame masters = warehouse.Read("IIM", "ITEMNUM", "IDESC"), named = masters.Unique(["ITEMNUM"]);
        using DataFrame costs = warehouse.Read("IIM", "ITEMNUM", "ISCST"), costed = costs.Unique(["ITEMNUM"]);
        return new(day, ExcessBook.Of(pegs, named, costed, kinds, horizon).ToDataFrame());
    }

    /// <summary>The item's pegs and exceptions in the day's published plan.</summary>
    public ItemStory Story(DateOnly day, string item, string warehouse)
    {
        using DataFrame? pegs = lake.Published(Pegging.Name, day), symptoms = lake.Published(PlanExceptions.Name, day), causes = lake.Published(PlanExceptions.Causes, day),
            links = lake.Published(PegChain.Name, day);
        List<Peg> story = pegs == null ? [] : pegs.AsQueryable<Peg>().Where(p => p.ITEMNUM == item && p.Warehouse == warehouse).ToList();
        List<PegLink> chain = links == null ? [] : links.AsQueryable<PegLink>().Where(l => l.ITEMNUM == item && (l.Warehouse == warehouse || l.FromWarehouse == warehouse)).ToList();
        List<PlanException> found = symptoms == null ? [] : symptoms.AsQueryable<PlanException>().Where(e => e.ITEMNUM == item && e.Warehouse == warehouse).ToList();
        if (found.Count == 0) return new(story, [], chain);
        string[] ids = [.. found.Select(e => e.ExceptionId)];
        ILookup<string, ExceptionCause> why = (causes == null ? [] : causes.AsQueryable<ExceptionCause>().Where(c => ids.Contains(c.ExceptionId)).ToList()).ToLookup(c => c.ExceptionId);
        Dictionary<string, CauseLabel> words = labels.All().ToDictionary(l => l.Code);
        return new(story,
        [
            .. found.OrderBy(e => e.NeedDate).Select(e => new ItemIssue(e.Symptom, e.NeedDate, e.ShortQty,
                [.. why[e.ExceptionId].Select(c => words.TryGetValue(c.CauseCode, out CauseLabel? word) ? new IssueCause(word.Label, word.Action, c.Detail) : new(c.CauseCode, "", c.Detail))])),
        ], chain);
    }

    /// <summary>Records the decisions, all or none, on the plan version the planner saw; every open page hears of it.</summary>
    public DecisionsOutcome Decide(Person by, OrderBook book, IReadOnlyList<DecisionRequest> requests)
    {
        DecisionsOutcome outcome = orders.Decide(by, book.Day, requests, book.Version);
        if (outcome.Refusal == null) Changed?.Invoke(book.Day);
        return outcome;
    }

    /// <summary>The day's orders too large for the buyers without an approval, and the yen that is large above; null where the day is not published.</summary>
    public (List<LargeOrder> Orders, long Above)? Large(DateOnly day) => approvals.Large(day);

    /// <summary>The yen above which a replenishment line needs an approval.</summary>
    public long LargeAbove() => large.Above;

    /// <summary>Who may approve them.</summary>
    public List<Approver> OrderApprovers() => approvers.OfOrders();

    /// <summary>Records one request or answer for several large orders; what is wrong with it, else null.</summary>
    public string? Answer(Person by, OrderBatch answer) => Told(answer.Day, approvals.Answer(by, answer).Message);

    /// <summary>Who may release a plan whose history is in doubt.</summary>
    public List<Approver> Releasers() => approvers.OfReleases();

    /// <summary>The plan that waits in the draft, whether it may be published, and how big it is beside the one published before; null where none waits.</summary>
    public PlanWaiting? NextPlan() => approvals.NextPlan();

    /// <summary>The lake as a run of <paramref name="day"/> reads it: the draft where there is one, the items planning leaves out aside.</summary>
    private LakeStore Store(DateOnly day) => new(lake, new LakeWarehouse(lake), day) { Inactive = inactive.Now() };

    /// <summary>Records an approver asked to release the plan that waits, or their answer; what is wrong with it, else null.</summary>
    public string? Release(Person by, ReleaseCase seen, string state, long approver, DateOnly on, string? note) =>
        Told(seen.Day, approvals.Release(by, seen.Day, seen.Subject, state, approver, on, note).Message);

    /// <summary>The day's demand and its alerts; null where its plan kept none.</summary>
    public DemandBook? Demand(DateOnly day)
    {
        using DataFrame? weeks = lake.Published(DemandAlerts.Pulse, day), alerts = lake.Published(DemandAlerts.Name, day);
        // In the order written: what is wrong with the history, then the most money first.
        return weeks == null || alerts == null ? null : new(day, weeks.AsQueryable<DemandPulse>().ToList(),
            [.. alerts.AsQueryable<DemandAlert>().ToList().OrderBy(a => a.ITEMNUM != "").ThenByDescending(a => Math.Abs(a.ChangeValue)).ThenBy(a => a.ITEMNUM, StringComparer.Ordinal).ThenBy(a => a.Warehouse, StringComparer.Ordinal)]);
    }

    /// <summary>An item's year of weeks, seven days each back from <paramref name="day"/>, and its orders of the last four, the largest first; from the orders as last imported.</summary>
    public ItemDemand ItemDemand(DateOnly day, string item, string warehouse)
    {
        using Sources source = new(Store(day));
        DateOnly since = day.AddDays(-7 * 56);
        List<AskedLine> lines = DemandAlerts.Lines(source, day).Where(l => l.ITEMNUM == item && l.Warehouse == warehouse && l.Ordered > since).ToList();
        ILookup<int, double> weeks = lines.ToLookup(l => (day.DayNumber - l.Ordered.DayNumber) / 7, l => l.LQORD);
        return new([.. Enumerable.Range(0, 56).Reverse().Select(w => new WeekValue(day.AddDays(-7 * w - 6), weeks[w].Sum(), w < 4))],
            [.. lines.Where(l => l.Ordered > day.AddDays(-DemandAlerts.Days)).OrderByDescending(l => l.LQORD).ThenByDescending(l => l.Ordered)]);
    }
}
