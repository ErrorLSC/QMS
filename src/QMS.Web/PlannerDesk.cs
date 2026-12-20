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
/// <param name="NeedDate">None for a line of the box with nothing due now: it comes early, so it is not late either.</param>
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

/// <summary>A flight the rule stops, as it stands, and who waits without it.</summary>
public sealed record FlightCase(FlightRow Row, Waiting Waiting);

/// <summary>A day's cargo for the sailings as planners decided it, the charges of its vendors, the items' descriptions, and what was settled of each line, by its id.</summary>
/// <param name="DecidedItems">How many items to be ordered sail at another quantity than proposed, or not at all.</param>
public sealed record LoadingBook(DateOnly Day, IReadOnlyList<LoadLine> Lines, IReadOnlyDictionary<string, LaneRow> Lanes, IReadOnlyDictionary<string, string?> Names,
    IReadOnlyDictionary<string, LoadingAgreement> Agreed, int DecidedItems);

/// <summary>What is wrong with an item, and why, in the planners' words.</summary>
public sealed record ItemIssue(string Symptom, DateOnly NeedDate, double ShortQty, IReadOnlyList<IssueCause> Causes);

/// <summary>A cause of an issue, and what to do about it.</summary>
public sealed record IssueCause(string Label, string Action, string? Detail);

/// <summary>An item to order by hand, and the warehouses it may be for: those that keep it, or any where none does yet.</summary>
public sealed record ItemChoice(string ITEMNUM, string? IDESC, IReadOnlyList<(string Code, string? Name)> Warehouses);

/// <summary>An item behind a line: which supply meets which of its demand, and its exceptions.</summary>
public sealed record ItemStory(IReadOnlyList<Peg> Pegs, IReadOnlyList<ItemIssue> Issues);

/// <summary>
/// What the planners' pages read and do: a published day's orders with their decisions, an item's story, decisions made.
/// Every page open hears of a decision (<see cref="Changed"/>).
/// </summary>
public sealed class PlannerDesk(PlanLake lake, Worklist worklist, DecisionStore decisions, BuyerOrders buyers, CauseLabels labels, FlightApprovals approvals, Approvers approvers, PlanReleases releases, OrderApprovals large, LoadingAgreements loadings, InactiveItems inactive, ProductionOverrides production, RunSettings settings, RunDesk runs)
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
    public (long Version, List<FlightCase> Cases)? Flights(DateOnly day)
    {
        if (worklist.Version(day) is not long version || approvals.Of(day) is not List<FlightRow> rows) return null;
        if (rows.Count == 0) return (version, []);
        using DataFrame? pegs = lake.Published(Pegging.Name, day);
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
    public string? Answer(Person by, AnswerRequest answer, long seen) => Barred(by, answer.ApproverId, answer.State, out string? note, answer.Note)
        ?? Told(answer.Line.PlanDate, approvals.Record(answer with { Note = note }, seen, by.Login).Message);

    /// <summary>
    /// Why they may not record this answer, else null: an approver may give their own, whatever their role; what another
    /// was asked or wrote is recorded by who may ask. The record tells the two apart: who answered is who recorded it, or is not.
    /// </summary>
    private string? Barred(Person by, long approver, string state, out string? said, string? note)
    {
        bool own = state != Approval.Asked && approvers.All().Any(a => a.Id == approver && by.Is(a.Email));
        said = own && string.IsNullOrWhiteSpace(note) ? "Decision recorded in QMS." : note;
        return own ? null : by.Lacks(Right.AskApproval);
    }

    /// <summary>Records one request or answer for several flights; what is wrong with it, else null.</summary>
    public string? Answer(Person by, BatchRequest answer, long seen) => Barred(by, answer.ApproverId, answer.State, out string? note, answer.Note)
        ?? Told(answer.Day, approvals.RecordAll(answer with { Note = note }, seen, by.Login).Message);

    /// <summary>Records that a flight is not worth asking for; what is wrong with it, else null.</summary>
    public string? Drop(Person by, PlanLineKey line, string reason, string? note, long seen) => by.Lacks(Right.Orders) ?? Told(line.PlanDate, approvals.Drop(line, reason, note, seen, by.Login).Message);

    private sealed record KeptAt(string ITEMNUM, string Warehouse);

    /// <summary>An item of the item master, to order by hand; null where there is none of that number.</summary>
    public ItemChoice? Find(string item)
    {
        LakeWarehouse masters = new(lake);
        using DataFrame items = masters.Read("IIM", "ITEMNUM", "IDESC"), kept = masters.Read("IWI", "ITEMNUM", "Warehouse");
        if (items.AsQueryable<Name>().Where(i => i.ITEMNUM == item).ToList().FirstOrDefault() is not Name found) return null;
        List<string> at = kept.AsQueryable<KeptAt>().Where(k => k.ITEMNUM == item).Select(k => k.Warehouse).Distinct().ToList();
        if (at.Count == 0) at = kept.AsQueryable<KeptAt>().Select(k => k.Warehouse).Distinct().ToList();
        Dictionary<string, string> names = lake.WarehouseNames();
        return new(item, found.IDESC?.Trim(), [.. at.Order(StringComparer.Ordinal).Select(w => (w, names.GetValueOrDefault(w)))]);
    }

    /// <summary>The item's figures and routes as the plan of <paramref name="day"/> has them, or why they cannot be told.</summary>
    public (ItemQuote? Quote, string? Refusal) Quote(DateOnly day, string item, string warehouse)
    {
        try
        {
            CargoRules cargo = settings.Config().CargoRules;
            // A branch no table has: what is published is read, whatever waits in the draft.
            LakeStore published = new(lake, new LakeWarehouse(lake), day, "published-only") { Standing = production.ValidOn(day), Manual = production.PrioritiesOn(day) };
            return (ManualOrders.Quote(published, day, item, warehouse, cargo), null);
        }
        catch (Exception e) when (e is InvalidOperationException or InvalidDataException) { return (null, e.Message); }
    }

    /// <summary>Places an order by hand on the plan the planner sees.</summary>
    public DecisionOutcome Order(Person by, OrderBook book, ManualOrder order)
    {
        if (by.Lacks(Right.Orders) is string no) return new(null, DecisionRefusal.Invalid, no);
        DecisionOutcome outcome = worklist.Order(order, book.Version, by.Login);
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
    public LoadingBook? Loading(DateOnly day)
    {
        using DataFrame? lanes = lake.Published(Core.Fcl.Loading.Lanes, day), lines = lake.Published(Consolidation.Name, day), open = lake.Published(Consolidation.OpenName, day);
        if (lanes == null || lanes.IsEmpty) return null;
        List<LoadLine> cargo = Core.Fcl.Loading.Of(lines?.AsQueryable<ConsolidationLine>().ToList() ?? [], open?.AsQueryable<OpenCargoLine>().ToList() ?? [], day);
        // Only what was decided on this version of the plan, as the buyers are told.
        using DataFrame current = decisions.Decisions(day);
        long? version = worklist.Version(day);
        Dictionary<(string, string, string), long> decided = current.AsQueryable<LineDecision>().Where(d => d.TransportMode == "Vessel").ToList()
            .Where(d => d.Snapshot == version).ToDictionary(d => (d.ITEMNUM, d.Warehouse, d.VendorCode), d => d.DecidedQty);
        int changed = cargo.Where(l => l.PONUM == null && l.Planned == l.Ready).GroupBy(l => (l.ITEMNUM, l.Warehouse, l.VendorCode))
            .Count(g => decided.TryGetValue(g.Key, out long quantity) && quantity != g.Sum(l => l.Quantity));
        cargo = Core.Fcl.Loading.Decided(cargo, decided);
        string[] items = [.. cargo.Select(l => l.ITEMNUM).Distinct()];
        using DataFrame masters = new LakeWarehouse(lake).Read("IIM", "ITEMNUM", "IDESC");
        return new(day, cargo, lanes.AsQueryable<LaneRow>().ToList().ToDictionary(l => l.VendorCode),
            masters.AsQueryable<Name>().Where(n => items.Contains(n.ITEMNUM)).ToList().DistinctBy(n => n.ITEMNUM).ToDictionary(n => n.ITEMNUM, n => n.IDESC),
            loadings.Now().ToDictionary(a => $"{a.PONUM}|{a.POLINE}"), changed);
    }

    /// <summary>Records the PO lines' weeks as settled with the vendor, null to hold one: every run keeps to them.</summary>
    public string? Settle(Person by, DateOnly day, IEnumerable<LoadLine> lines, Func<LoadLine, int?> week)
    {
        if (by.Lacks(Right.Orders) is string no) return no;
        loadings.Settle(lines.Where(l => l.PONUM != null).Select(l => (l.PONUM!, l.POLINE!, week(l) is int w ? Core.Fcl.Loading.Monday(day, w) : (DateOnly?)null)), by.Login);
        return Told(day, null);
    }

    /// <summary>Leaves the PO lines to the plan again.</summary>
    public string? Release(Person by, DateOnly day, IEnumerable<LoadLine> lines)
    {
        if (by.Lacks(Right.Orders) is string no) return no;
        loadings.Release(lines.Where(l => l.PONUM != null).Select(l => (l.PONUM!, l.POLINE!)), by.Login);
        return Told(day, null);
    }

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

    /// <summary>The item's pegs and exceptions in the day's published plan.</summary>
    public ItemStory Story(DateOnly day, string item, string warehouse)
    {
        using DataFrame? pegs = lake.Published(Pegging.Name, day), symptoms = lake.Published(PlanExceptions.Name, day), causes = lake.Published(PlanExceptions.Causes, day);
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
    public DecisionsOutcome Decide(Person by, OrderBook book, IReadOnlyList<DecisionRequest> requests)
    {
        if (by.Lacks(Right.Orders) is string no) return new([], DecisionRefusal.Invalid, no);
        DecisionsOutcome outcome = worklist.DecideAll(book.Day, requests, book.Version, by.Login);
        if (outcome.Refusal == null) Changed?.Invoke(book.Day);
        return outcome;
    }

    /// <summary>The day's orders too large for the buyers without an approval, and the yen that is large above; null where the day is not published.</summary>
    public (List<LargeOrder> Orders, long Above)? Large(DateOnly day) => large.Of(day) is List<LargeOrder> orders ? (orders, large.Above) : null;

    /// <summary>The yen above which a replenishment line needs an approval.</summary>
    public long LargeAbove() => large.Above;

    /// <summary>Who may approve them.</summary>
    public List<Approver> OrderApprovers() => approvers.OfOrders();

    /// <summary>Records one request or answer for several large orders; what is wrong with it, else null.</summary>
    public string? Answer(Person by, OrderBatch answer) => Barred(by, answer.ApproverId, answer.State, out string? note, answer.Note) ?? Told(answer.Day, large.RecordAll(answer with { Note = note }, by.Login));

    /// <summary>Who may release a plan whose history is in doubt.</summary>
    public List<Approver> Releasers() => approvers.OfReleases();

    /// <summary>The plan that waits in the draft, whether it may be published, and how big it is beside the one published before; null where none waits.</summary>
    public PlanWaiting? NextPlan()
    {
        if (runs.Ready() is not { Day: DateOnly day }) return null;
        DateOnly? before = Days() is [DateOnly newest, ..] ? newest : null;
        return new(releases.Of(Store(day)), Size(day, PlanLake.Draft), before, before is DateOnly b ? Size(b, PlanLake.Tag(b)) : null);
    }

    /// <summary>The lake as a run of <paramref name="day"/> reads it: the draft where there is one, the items planning leaves out aside.</summary>
    private LakeStore Store(DateOnly day) => new(lake, new LakeWarehouse(lake), day) { Inactive = inactive.Now() };

    private sealed record Ordered(string ITEMNUM, long OrderQty);

    private sealed record Foreseen(string ITEMNUM, double Forecast_monthly);

    /// <summary>What a plan orders now and forecasts for four weeks, at standard cost.</summary>
    private PlanSize Size(DateOnly day, string reference)
    {
        DataFrame? Rows(string table) => lake.Has(table) && lake.Current(table, reference) is string at && lake.SnapshotOf(table, at) != null ? lake.ReadDay(table, day, at) : null;
        using DataFrame? orders = Rows(MrpTable.Name), forecasts = Rows(ForecastTable.Name);
        using DataFrame masters = new LakeWarehouse(lake).Read("IIM", "ITEMNUM", "ISCST");
        Dictionary<string, double> costs = masters.AsQueryable<ItemCost>().ToList().DistinctBy(c => c.ITEMNUM).ToDictionary(c => c.ITEMNUM, c => c.ISCST ?? 0);
        List<Ordered> lines = orders?.AsQueryable<Ordered>().ToList() ?? [];
        return new(lines.Count, lines.Sum(l => l.OrderQty * costs.GetValueOrDefault(l.ITEMNUM)), (forecasts?.AsQueryable<Foreseen>().ToList() ?? []).Sum(f => f.Forecast_monthly * costs.GetValueOrDefault(f.ITEMNUM)));
    }

    /// <summary>Records an approver asked to release the plan that waits, or their answer; what is wrong with it, else null.</summary>
    public string? Release(Person by, ReleaseCase seen, string state, long approver, DateOnly on, string? note) => Barred(by, approver, state, out string? said, note)
        ?? Told(seen.Day, releases.Record(Store(seen.Day), state, approver, on, said, by.Login, seen.Subject).Message);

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
