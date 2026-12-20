using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Bins;
using QMS.Core.Decisions;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.Planning;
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
public sealed class PlannerDesk(PlanLake lake, Worklist worklist, DecisionStore decisions, BuyerOrders buyers, CauseLabels labels, FlightApprovals approvals, Approvers approvers, PlanReleases releases, OrderApprovals large, LoadingAgreements loadings, InactiveItems inactive, BinCodes codes, BinMeasures measures, QMS.Core.Scenarios.ProductionOverrides production, RunSettings settings)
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
        using (DataFrame volumes = Published(Cargo.Name, day) ?? DataFrame.From<ItemVolume>([]))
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

    private sealed record KeptAt(string ITEMNUM, string Warehouse);

    /// <summary>An item of the item master, to order by hand; null where there is none of that number.</summary>
    public ItemChoice? Find(string item)
    {
        LakeWarehouse masters = new(lake);
        using DataFrame items = masters.Read("IIM", "ITEMNUM", "IDESC"), kept = masters.Read("IWI", "ITEMNUM", "Warehouse");
        if (items.AsQueryable<Name>().Where(i => i.ITEMNUM == item).ToList().FirstOrDefault() is not Name found) return null;
        List<string> at = kept.AsQueryable<KeptAt>().Where(k => k.ITEMNUM == item).Select(k => k.Warehouse).Distinct().ToList();
        if (at.Count == 0) at = kept.AsQueryable<KeptAt>().Select(k => k.Warehouse).Distinct().ToList();
        Dictionary<string, string> names = WarehouseNames();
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
    public DecisionOutcome Order(OrderBook book, ManualOrder order)
    {
        DecisionOutcome outcome = worklist.Order(order, book.Version, Environment.UserName);
        if (outcome.Refusal == null) Changed?.Invoke(book.Day);
        return outcome;
    }

    /// <summary>Another plan of the day is published now: the pages read it anew.</summary>
    public void Republished(DateOnly day) => Changed?.Invoke(day);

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
    public void Settle(DateOnly day, IEnumerable<LoadLine> lines, Func<LoadLine, int?> week)
    {
        loadings.Settle(lines.Where(l => l.PONUM != null).Select(l => (l.PONUM!, l.POLINE!, week(l) is int w ? Core.Fcl.Loading.Monday(day, w) : (DateOnly?)null)), Environment.UserName);
        Changed?.Invoke(day);
    }

    /// <summary>Leaves the PO lines to the plan again.</summary>
    public void Release(DateOnly day, IEnumerable<LoadLine> lines)
    {
        loadings.Release(lines.Where(l => l.PONUM != null).Select(l => (l.PONUM!, l.POLINE!)), Environment.UserName);
        Changed?.Invoke(day);
    }

    /// <summary>The supply network of the newest plan: who sends what to whom, and the transfers planned; null where nothing is published.</summary>
    public NetworkMap? Network()
    {
        if (Days() is not [DateOnly day, ..]) return null;
        using DataFrame? volumes = Published(Cargo.Name, day), transfers = Published(Core.Network.Transfers.Name, day), pegs = Published(Pegging.Name, day), exceptions = Published(PlanExceptions.Name, day);
        using DataFrame sizes = volumes?.Clone() ?? DataFrame.From<ItemVolume>([]);
        return NetworkMap.Of(new LakeStore(lake, new LakeWarehouse(lake), day) { Inactive = inactive.Now() }, day, WarehouseNames(), sizes.AsQueryable<ItemVolume>(),
            transfers?.AsQueryable<Core.Network.PlannedTransfer>().ToList() ?? [], pegs?.AsQueryable<Peg>().Where(p => p.DemandKind == Pegging.Transfer).ToList() ?? [],
            exceptions?.AsQueryable<PlanException>().ToList() ?? []);
    }

    private sealed record Site(string Warehouse, string? LDESC);

    /// <summary>What the warehouses are called (IWM), where they are called anything.</summary>
    public Dictionary<string, string> WarehouseNames()
    {
        if (!lake.Has("IWM")) return [];
        using DataFrame sites = new LakeWarehouse(lake).Read("IWM", "Warehouse", "LDESC");
        return sites.AsQueryable<Site>().Where(s => s.LDESC != null).ToList().DistinctBy(s => s.Warehouse).ToDictionary(s => s.Warehouse, s => s.LDESC!.Trim());
    }

    /// <summary>The warehouses whose bins have known places.</summary>
    public List<string> BinWarehouses() => lake.Has("ILM") ? BinMap.Warehouses(new LakeWarehouse(lake)) : [];

    /// <summary>A warehouse's bins, their stock as last imported and the orders to the newest day planned, the items planning leaves out aside.</summary>
    public BinMap Bins(string warehouse)
    {
        DateOnly day = Days() is [DateOnly newest, ..] ? newest : DateOnly.FromDateTime(DateTime.Today);
        using DataFrame? volumes = Published(Cargo.Name, day);
        return BinMap.Of(new LakeStore(lake, new LakeWarehouse(lake), day) { Inactive = inactive.Now() }, warehouse, day, codes.Now(), measures.Now(),
            volumes?.AsQueryable<ItemVolume>().Select(v => new PieceVolume(v.ITEMNUM, v.Litres)).ToList().ToDictionary(v => v.ITEMNUM, v => v.Litres));
    }

    /// <summary>
    /// The warehouse of <paramref name="map"/> week by week, the quarter gone by and its day's inventory plan, with the orders
    /// proposed as the planners decided them where <paramref name="proposed"/>; null where the day was published without an
    /// inventory plan, its calendar or its pegs.
    /// </summary>
    public StockWeeks? Weeks(BinMap map, bool proposed)
    {
        using DataFrame? plan = Published(InventoryPlan.Name, map.Day), calendar = Published(PlanCalendar.Name, map.Day), pegs = Published(Pegging.Name, map.Day);
        if (plan == null || pegs == null || calendar == null || calendar.IsEmpty) return null;
        using DataFrame? lines = proposed ? worklist.Of(map.Day) : null;
        // A decision on an earlier version of the plan does not count, as for the sailings.
        using DataFrame orders = lines == null ? DataFrame.From<ProposedArrival>([]) : (
            from l in lines.AsQueryable<Line>()
            select new ProposedArrival(l.ITEMNUM, l.Warehouse, l.ArrivalDate, l.DecidedQty == null || l.Stale ? l.OrderQty : l.DecidedQty.Value)).ToDataFrame();
        using Sources source = new(new LakeStore(lake, new LakeWarehouse(lake), map.Day) { Inactive = inactive.Now() });
        IQueryable<CalendarDay> days = calendar.AsQueryable<CalendarDay>();
        IQueryable<Peg> pegged = pegs.AsQueryable<Peg>();
        using DataFrame gone = StockWeeks.CalendarBack(map.Day, days.Select(d => d.WeekStart).First().DayOfWeek);
        IQueryable<CalendarDay> past = gone.AsQueryable<CalendarDay>();
        return StockWeeks.Of(map, StockWeeks.Opening(source.OnHand(), map.Warehouse).ToList(),
            StockWeeks.BucketsOf(past).ToList(), StockWeeks.Back(source.Deliveries(), source.Orders(), pegged, past, map.Warehouse, map.Day).ToList(),
            StockWeeks.BucketsOf(days).ToList(), StockWeeks.Ahead(plan.AsQueryable<InventoryMove>(), pegged, orders.AsQueryable<ProposedArrival>(), days, map.Warehouse, map.Day).ToList());
    }

    private sealed record BinLine(
        string Bin, string Kind, double X, double Y, double Z, double WidthM, double DepthM, double HeightM, long SharedBy, double Litres, string Source, long Items, double? LitresInIt);

    private sealed record MoveLine(
        long Step, string Item, string? Description, double? KgEach, double Pieces, string From, string? To, string Why, long? ForkliftPicksLessAYear, double? MetresLessAYear);

    private sealed record PlaceLine(
        string Item, string? Description, string? Line, double? KgEach, double Pieces, string? LiesOnTheFloor, double OnOrder, long OrdersAYear, string? Bin, string? Or, string? OrElse);

    /// <summary>The bins with their kind and size, guessed or measured, and how full they are, to hand out.</summary>
    public DataFrame BinRows(string warehouse)
    {
        BinMap map = Bins(warehouse);
        ILookup<string, BinStock> stock = map.Stock.ToLookup(s => s.LOCATION);
        List<BinLine> rows = [];
        foreach (Bin b in map.Bins.Where(b => map.Sizes!.ContainsKey(b.WLOC)))
        {
            BinSize s = map.Sizes![b.WLOC];
            rows.Add(new(b.WLOC, s.Kind == Slotting.Above ? Slotting.Rack : s.Kind, b.X, b.Y, b.Z, s.Width, s.Depth, s.Height, s.Share, Math.Round(s.Litres, 1), s.Measured ? "measured" : "guessed",
                stock[b.WLOC].Count(), map.Litres == null ? null : Math.Round(stock[b.WLOC].Sum(i => map.Litres.GetValueOrDefault(i.ITEMNUM) * i.QTYOH), 1)));
        }
        return DataFrame.From<BinLine>(rows);
    }

    /// <summary>What to move in a warehouse, a row a step, for who moves it: what makes room goes first.</summary>
    public DataFrame MoveRows(string warehouse, double liftKg)
    {
        List<MoveLine> rows = [];
        int step = 0;
        foreach (SlotMove m in Slotting.Of(Bins(warehouse), liftKg).Moves)
        {
            if (m.Other is HomedItem o) rows.Add(new(++step, o.ITEMNUM, o.IDESC, o.Kg, o.Quantity, o.WLOC, m.OtherTo, $"makes room for {m.Item.ITEMNUM}", null, null));
            rows.Add(new(++step, m.Item.ITEMNUM, m.Item.IDESC, m.Item.Kg, m.Item.Quantity, m.From, m.To, m.Why == Slotting.Lift ? m.Residents > 0 ? $"light, needs no forklift below; shares the bin with {m.Residents}" : "light, needs no forklift below" : "shorter walk", m.Trucks, m.Metres));
        }
        return DataFrame.From<MoveLine>(rows);
    }

    private sealed record Master(string ITEMNUM, string? IDESC, string? CXPPLC, string? PGC, double? NETWEIGHT_KG);

    /// <summary>An item of the item master, to ask where it may go; null where there is none of that number.</summary>
    public PlacelessItem? ToPlace(string item)
    {
        using DataFrame masters = new LakeWarehouse(lake).Read("IIM", "ITEMNUM", "IDESC", "CXPPLC", "PGC", "NETWEIGHT_KG");
        return masters.AsQueryable<Master>().Where(m => m.ITEMNUM == item).ToList().Select(m => new PlacelessItem(m.ITEMNUM, m.IDESC, m.NETWEIGHT_KG, m.CXPPLC, m.PGC, 0, 0, 0)).FirstOrDefault();
    }

    /// <summary>Where the goods without a bin may go, to hand out.</summary>
    public DataFrame PlaceRows(string warehouse, double liftKg)
    {
        BinMap map = Bins(warehouse);
        PutAway away = new(map, liftKg, Slotting.Of(map, liftKg).Moves.Select(m => m.To));
        List<PlaceLine> rows = [];
        foreach (Placing p in away.All(map.Placeless))
            rows.Add(new(p.Item.ITEMNUM, p.Item.IDESC, p.Item.Line, p.Item.Kg, p.Item.Quantity, p.Item.Lies, p.Item.OnOrder, p.Item.OrdersYear,
                p.Choices.ElementAtOrDefault(0)?.WLOC, p.Choices.ElementAtOrDefault(1)?.WLOC, p.Choices.ElementAtOrDefault(2)?.WLOC));
        return DataFrame.From<PlaceLine>(rows);
    }

    /// <summary>The day's return to forecast; null where its plan kept none.</summary>
    public PromiseBook? Promises(DateOnly day)
    {
        using DataFrame? weeks = Published(ReturnToForecast.Name, day);
        if (weeks == null) return null;
        using DataFrame masters = new LakeWarehouse(lake).Read("IIM", "ITEMNUM", "IDESC"), named = masters.Unique(["ITEMNUM"]);
        return new(day, PromiseBook.Of(weeks, named).ToDataFrame());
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

    /// <summary>The day's orders too large for the buyers without an approval, and the yen that is large above; null where the day is not published.</summary>
    public (List<LargeOrder> Orders, long Above)? Large(DateOnly day) => large.Of(day) is List<LargeOrder> orders ? (orders, large.Above) : null;

    /// <summary>The yen above which a replenishment line needs an approval.</summary>
    public long LargeAbove() => large.Above;

    /// <summary>Who may approve them.</summary>
    public List<Approver> OrderApprovers() => approvers.OfOrders();

    /// <summary>Records one request or answer for several large orders; what is wrong with it, else null.</summary>
    public string? Answer(OrderBatch answer) => Told(answer.Day, large.RecordAll(answer, Environment.UserName));

    /// <summary>Who may release a plan whose history is in doubt.</summary>
    public List<Approver> Releasers() => approvers.OfReleases();

    /// <summary>The plan that waits in the draft, whether it may be published, and how big it is beside the one published before; null where none waits.</summary>
    public PlanWaiting? NextPlan()
    {
        // The alerts are written last: a draft of them is of a whole run. Else the orders', of a step run alone.
        if (new[] { DemandAlerts.Name, MrpTable.Name }.FirstOrDefault(t => lake.SnapshotOf(t, PlanLake.Draft) is long d && d != lake.SnapshotOf(t, PlanLake.Main)) is not string table
            || lake.LatestDay(table, DateOnly.MaxValue, PlanLake.Draft) is not DateOnly day) return null;
        DateOnly? before = Days() is [DateOnly newest, ..] ? newest : null;
        return new(releases.Of(Draft(day)), Size(day, PlanLake.Draft), before, before is DateOnly b ? Size(b, PlanLake.Tag(b)) : null);
    }

    private LakeStore Draft(DateOnly day) => new(lake, new LakeWarehouse(lake), day) { Inactive = inactive.Now() };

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
    public string? Release(ReleaseCase seen, string state, long approver, DateOnly on, string? note) =>
        Told(seen.Day, releases.Record(Draft(seen.Day), state, approver, on, note, Environment.UserName, seen.Subject).Message);

    /// <summary>The day's demand and its alerts; null where its plan kept none.</summary>
    public DemandBook? Demand(DateOnly day)
    {
        using DataFrame? weeks = Published(DemandAlerts.Pulse, day), alerts = Published(DemandAlerts.Name, day);
        // In the order written: what is wrong with the history, then the most money first.
        return weeks == null || alerts == null ? null : new(day, weeks.AsQueryable<DemandPulse>().ToList(),
            [.. alerts.AsQueryable<DemandAlert>().ToList().OrderBy(a => a.ITEMNUM != "").ThenByDescending(a => Math.Abs(a.ChangeValue)).ThenBy(a => a.ITEMNUM, StringComparer.Ordinal).ThenBy(a => a.Warehouse, StringComparer.Ordinal)]);
    }

    /// <summary>An item's year of weeks, seven days each back from <paramref name="day"/>, and its orders of the last four, the largest first; from the orders as last imported.</summary>
    public ItemDemand ItemDemand(DateOnly day, string item, string warehouse)
    {
        using Sources source = new(new LakeStore(lake, new LakeWarehouse(lake), day) { Inactive = inactive.Now() });
        DateOnly since = day.AddDays(-7 * 56);
        List<AskedLine> lines = DemandAlerts.Lines(source, day).Where(l => l.ITEMNUM == item && l.Warehouse == warehouse && l.Ordered > since).ToList();
        ILookup<int, double> weeks = lines.ToLookup(l => (day.DayNumber - l.Ordered.DayNumber) / 7, l => l.LQORD);
        return new([.. Enumerable.Range(0, 56).Reverse().Select(w => new WeekValue(day.AddDays(-7 * w - 6), weeks[w].Sum(), w < 4))],
            [.. lines.Where(l => l.Ordered > day.AddDays(-DemandAlerts.Days)).OrderByDescending(l => l.LQORD).ThenByDescending(l => l.Ordered)]);
    }

    private DataFrame? Published(string table, DateOnly day) =>
        lake.SnapshotOf(table, PlanLake.Tag(day)) == null ? null : lake.ReadDay(table, day, PlanLake.Tag(day));
}
