using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Eta;

namespace QMS.Core.Demand;

/// <summary>
/// A peg: <paramref name="Quantity"/> of a demand (<paramref name="DemandKind"/> <paramref name="DemandRef"/>, needed on
/// <paramref name="NeedDate"/>) met by a supply (<paramref name="SupplyKind"/> <paramref name="SupplyRef"/>, there on
/// <paramref name="AvailableDate"/>, from <paramref name="VendorCode"/> where bought), <paramref name="DaysLate"/> after it
/// was needed (0 in time). A demand without supply has an empty supply (short); a supply without demand an empty demand
/// (excess). Empty texts, not nulls, in the key.
/// </summary>
public sealed record Peg(
    string ITEMNUM, string Warehouse, string DemandKind, string DemandRef, DateOnly? NeedDate, string SupplyKind, string SupplyRef, string VendorCode,
    DateOnly? AvailableDate, double Quantity, long? DaysLate);

/// <summary>An item's on hand stock (STKOH_IWI_AVAIL): QTYOH, and AVAIL, on hand less what is allocated to open orders.</summary>
public sealed record OnHand(string ITEMNUM, string Warehouse, double? QTYOH, double? AVAIL);

/// <summary>
/// Pegging: which supply meets which demand, item by item. Demand takes supply earliest first: by the day it is needed,
/// on one day the past-due allocation, then the order lines, then the forecast; then the safety stock, a buffer; last the
/// forecast beyond the item's lead time, which a later order buys. This is the pegging of short-term (execution) planning:
/// MRP buys the forecast within the lead time and the safety stock, no more.
/// Supply comes in the order it is there: on hand, the open PO lines by their ETA, the planned orders by arrival.
/// </summary>
/// <remarks>
/// <para>
/// The demand: the known order lines (<see cref="ForecastConsumption"/>), each needed when wanted; what is allocated
/// (QTYOH - AVAIL) beyond them, one block an item needed at the as-of: the open orders wanted by then and not shipped,
/// which the data cannot tell apart (no ship status) and among them the orders sales place to hold stock; the net
/// forecast, each week needed from its Monday (its reference); the safety stock. The supply is on hand in full (QTYOH): the allocation
/// is a demand, so nothing counts twice. A replaced item's stock and PO lines are its replacement's, as MRP plans them.
/// </para>
/// <para>
/// A known order line met late or not at all is a plan exception (<see cref="PlanExceptions.OrderLate"/>), its causes the
/// PO lines and planned orders that come late (<see cref="PlanExceptions.SupplyLate"/>, a planned order's chained to its
/// item's Late exception) or the lack of any (<see cref="PlanExceptions.NoSupply"/>).
/// </para>
/// <para>
/// The matching is columnar, intervals on one axis: each item's demand, in its order, lies end to end from 0, each its
/// quantity long (a cumulative sum over the item), and so does its supply. The ends of both cut the axis into segments,
/// each within one demand and one supply (a forward as-of join on its end, by item); a segment past the last supply is
/// short, past the last demand excess. The segments of one demand and one supply summed are their peg.
/// </para>
/// </remarks>
public static class Pegging
{
    public const string Name = "PEGGING";

    public static readonly string[] Key = ["ITEMNUM", "Warehouse", "DemandKind", "DemandRef", "SupplyKind", "SupplyRef"];

    /// <summary>The kinds of demand.</summary>
    public const string Allocated = "allocated", Order = "order", Forecast = "forecast", Safety = "safety", Transfer = "transfer";

    /// <summary>The kinds of supply.</summary>
    public const string OnHandSupply = "on_hand", PoLine = "po_line", Planned = "planned";

    /// <summary>
    /// Why a supply has no demand (an excess peg's DemandRef). Excess is the supply that comes last: what no demand within
    /// the horizon, safety stock included, is left for. Its item has no demand at all; or a planned order is bought by its
    /// lot (the minimum order quantity, or whole units); or a PO line of a new item, whose demand is not known yet; or a PO
    /// line, or the stock on hand, beyond what the horizon needs.
    /// </summary>
    public const string NoDemand = "no_demand", LotSize = "lot_size", NewItem = "new_item", PoBeyondDemand = "po_beyond_demand", StockBeyondDemand = "stock_beyond_demand";

    /// <summary>The reasons for excess, in the order they are given.</summary>
    public static readonly string[] ExcessReasons = [NoDemand, LotSize, NewItem, PoBeyondDemand, StockBeyondDemand];

    /// <summary>The demand types (ITEM_DEMAND_TYPE) of an item too new for its demand to be known.</summary>
    private const string NewItemType = "New Item", NewProductType = NewProducts.Type;

    /// <summary>
    /// The pegs with each excess (a supply without demand) given its reason (<see cref="ExcessReasons"/>) as its demand's
    /// reference; the other pegs as they are. <paramref name="kinds"/> is the items' classification (ITEM_DEMAND_TYPE).
    /// </summary>
    public static IQueryable<Peg> WithExcessReasons(IQueryable<Peg> pegs, IQueryable<DemandClass> kinds)
    {
        IQueryable<Route.ItemPlace> demanded = pegs.Where(p => p.DemandKind != "").Select(p => new Route.ItemPlace(p.ITEMNUM, p.Warehouse)).Distinct();
        IQueryable<Route.ItemPlace> young = kinds.Where(k => k.DemandType == NewItemType || k.DemandType == NewProductType).Select(k => new Route.ItemPlace(k.ITEMNUM, k.Warehouse)).Distinct();
        return
            from p in pegs
            join d in demanded on new { p.ITEMNUM, p.Warehouse } equals new { d.ITEMNUM, d.Warehouse } into known
            from d in known.DefaultIfEmpty()
            join y in young on new { p.ITEMNUM, p.Warehouse } equals new { y.ITEMNUM, y.Warehouse } into fresh
            from y in fresh.DefaultIfEmpty()
            let reason = d == null ? NoDemand : p.SupplyKind == Planned ? LotSize : p.SupplyKind == PoLine ? (y == null ? PoBeyondDemand : NewItem) : StockBeyondDemand
            orderby p.ITEMNUM, p.Warehouse, p.NeedDate, p.DemandKind, p.DemandRef, p.AvailableDate, p.SupplyRef
            select new Peg(
                p.ITEMNUM, p.Warehouse, p.DemandKind, p.DemandKind == "" && p.SupplyKind != "" ? reason : p.DemandRef, p.NeedDate, p.SupplyKind, p.SupplyRef,
                p.VendorCode, p.AvailableDate, p.Quantity, p.DaysLate);
    }

    /// <summary>A demand or a supply: <paramref name="Tier"/> 1 for safety stock, which comes after the demand within the lead time, 2 for the forecast beyond it; then by day and rank.</summary>
    private sealed record Element(string ITEMNUM, string Warehouse, string Kind, string Ref, DateOnly Date, int Tier, int Rank, double Quantity, string Vendor);

    /// <summary>The demand and the supply of every item.</summary>
    private sealed record Sides(IQueryable<Element> Demand, IQueryable<Element> Supply);

    /// <summary>How pegging names a forecast week.</summary>
    internal static string WeekRef(int step) => "W" + step.ToString("D2", System.Globalization.CultureInfo.InvariantCulture);

    /// <summary>An element as an interval of its item's axis, ending at <paramref name="End"/>.</summary>
    private sealed record Interval(string ITEMNUM, string Warehouse, string Kind, string Ref, DateOnly Date, string Vendor, double End);

    private sealed record Point(string ITEMNUM, string Warehouse, double End);

    private sealed record Segment(string ITEMNUM, string Warehouse, double Start, double End);

    private sealed record Wanted(string ITEMNUM, string Warehouse, double Start, double End, string Kind, string Ref, DateOnly? Date);

    private sealed record Matched(
        string ITEMNUM, string Warehouse, double Quantity, string DemandKind, string DemandRef, DateOnly? NeedDate, string SupplyKind, string SupplyRef,
        string VendorCode, DateOnly? AvailableDate);

    private sealed record KnownLine(string ITEMNUM, string Warehouse, string LORD, string LLINE, DateOnly Requested, double Quantity);

    /// <summary>Of a transfer order placed, the part the stock allocated holds (<paramref name="Rank"/> 0) or the rest (1).</summary>
    private sealed record PlacedLine(string ITEMNUM, string Warehouse, string Ref, double Quantity, int Rank);

    /// <summary>
    /// How pegging names a transfer order placed and not sent, at the warehouse that sends it: the one it goes to and the PO
    /// line it is there ("3|P1|2"), as a transfer planned is named by the week it is due ("3|W02").
    /// </summary>
    public static string PlacedRef(string toWarehouse, string poNum, string poLine) => toWarehouse + "|" + poNum + "|" + poLine;

    /// <summary>A transfer's reference names a transfer order placed, not one planned.</summary>
    public static bool IsPlaced(string transferRef) => transferRef.Count(c => c == '|') == 2;

    /// <summary>The pegs of the plan as of <paramref name="asOf"/>; see <see cref="Pegging"/>.</summary>
    /// <param name="lines">The demand history, which says where a replaced item's stock went.</param>
    /// <param name="planned">SmartMRP's orders that are bought (not its unsourced lines).</param>
    public static IQueryable<Peg> Of(
        NetForecast net, IQueryable<ItemSafety> safeties, IQueryable<OnHand> stock, IQueryable<EtaRow> etas, IQueryable<SmartOrder> planned,
        IQueryable<DemandLine> lines, IQueryable<Replacement> replacements, DateOnly asOf, IQueryable<ItemLead>? leads = null)
    {
        Sides sides = Elements(net, safeties, stock, etas, planned, lines, replacements, asOf, leads);
        return Match(Intervals(sides.Demand), Intervals(sides.Supply));
    }

    /// <summary>
    /// The pegs of the plan with the demand's classes (<see cref="Netting"/>) served by priority where supply does not meet
    /// all that is needed within the lead time.
    /// </summary>
    /// <remarks>
    /// <para>
    /// An item whose demand within its lead time is all met in time by date (<see cref="Of"/>) keeps those pegs: there is
    /// nothing to choose. Of the others, each demand is promised a day, one after another: the allocated block, then the
    /// classes by <see cref="NettingParams.Priority"/>, earliest needed first, then the demand beyond the lead time, which a later
    /// order can still buy in time and so holds nothing back. A demand is promised the day it is needed as far as the
    /// supply there by then is not wanted for what was promised before it, the rest the first later day supply allows.
    /// The promises are all kept by serving the demand in their order, which the same columnar matching does.
    /// </para>
    /// <para>
    /// So a forecast committed before does not take the stock on hand where a PO line comes in time for it: an order new
    /// since has the stock. Only where one of the two must wait does the priority decide. The promises go one after another,
    /// each on what those before left: C#, for the items in short supply only.
    /// </para>
    /// </remarks>
    /// <param name="leads">The lead time each item is planned by; an item without one has all its demand within it.</param>
    /// <param name="orders">The customer order lines' priorities (<see cref="Storage.Sources.OrderPriorities"/>), which the Demand Priority module ranks by (<see cref="NettingParams.Demand"/>).</param>
    /// <param name="preempted">Where given, told of each order line met in time by date that is met late, or not at all, by priority.</param>
    public static DataFrame ByPriority(
        NetForecast net, IQueryable<ItemSafety> safeties, IQueryable<OnHand> stock, IQueryable<EtaRow> etas, IQueryable<SmartOrder> planned,
        IQueryable<DemandLine> lines, IQueryable<Replacement> replacements, DateOnly asOf, IReadOnlyList<NettedDemand> netted,
        IReadOnlyDictionary<(string, string), long?> leads, NettingParams? netting = null, IReadOnlyList<OrderPriority>? orders = null,
        List<Preempted>? preempted = null)
    {
        DemandPriorityParams priority = (netting ?? new()).Demand;
        Dictionary<(string, string), OrderPriority> lineRanks = (orders ?? []).GroupBy(o => (o.Warehouse, o.Ref)).ToDictionary(g => g.Key, g => g.First());
        Dictionary<string, long> typeRanks = priority.CustomerRanks.GroupBy(r => r.CustomerType).ToDictionary(g => g.Key, g => g.First().Rank);
        long[] Keys(Element e, long commitment)
        {
            OrderPriority? line = e.Kind == Order ? lineRanks.GetValueOrDefault((e.Warehouse, e.Ref)) : null;
            long? customer = line?.CustomerType is string type && typeRanks.TryGetValue(type, out long rank) ? rank : null;
            return priority.Rank(commitment, line?.Priority, customer);
        }
        using DataFrame leadRows = DataFrame.From<ItemLead>([.. leads.Select(l => new ItemLead(l.Key.Item1, l.Key.Item2, l.Value))]);
        Sides sides = Elements(net, safeties, stock, etas, planned, lines, replacements, asOf, leadRows.AsQueryable<ItemLead>());
        DataFrame byDate = Match(Intervals(sides.Demand), Intervals(sides.Supply)).ToDataFrame();
        bool InLead(string item, string warehouse, DateOnly need) =>
            leads.GetValueOrDefault((item, warehouse)) is not long days || need <= asOf.AddDays((int)days);
        HashSet<(string, string)> contested =
        [
            .. byDate.AsQueryable<Peg>().Where(p => (p.DemandKind == Order || p.DemandKind == Forecast || p.DemandKind == Transfer) && (p.SupplyKind == "" || p.DaysLate > 0)).ToList()
                .Where(p => InLead(p.ITEMNUM, p.Warehouse, p.NeedDate!.Value)).Select(p => (p.ITEMNUM, p.Warehouse)),
        ];
        if (contested.Count == 0) return byDate;

        using (byDate)
        {
            using DataFrame places = DataFrame.From<Route.ItemPlace>([.. contested.Select(c => new Route.ItemPlace(c.Item1, c.Item2))]);
            IQueryable<Element> Contested(IQueryable<Element> elements) =>
                from e in elements
                join i in places.AsQueryable<Route.ItemPlace>() on new { e.ITEMNUM, e.Warehouse } equals new { i.ITEMNUM, i.Warehouse }
                select e;
            List<Element> demand = Contested(sides.Demand).Where(e => e.Quantity > 1e-9).ToList(), supply = Contested(sides.Supply).Where(e => e.Quantity > 1e-9).ToList();
            ILookup<(string, string), Element> supplies = supply.ToLookup(e => (e.ITEMNUM, e.Warehouse));
            ILookup<(string, string, string, string), NettedDemand> classes = netted.ToLookup(n => (n.ITEMNUM, n.Warehouse, n.DemandKind, n.DemandRef));

            string[] ranks = [.. (netting ?? new()).Priority];
            List<Promise> promises = [];
            foreach (var item in demand.GroupBy(e => (e.ITEMNUM, e.Warehouse)))
            {
                // What each element is of: its classes, in their order of priority (the allocated block before them).
                var parts = (
                    from e in item
                    where e.Kind != Safety
                    from part in e.Kind == Allocated
                        ? [(Rank: -1, Millionths: Netting.Millionths(e.Quantity))]
                        // Another warehouse's need is served as a customer's new order is: whoever is first, has it.
                        // What the stock allocated holds of a transfer order placed is served as the allocated block is; the rest as an order.
                        : e.Kind == Transfer && IsPlaced(e.Ref) && e.Rank == 0 ? [(Rank: -1, Millionths: Netting.Millionths(e.Quantity))]
                        : e.Kind == Transfer ? [(Rank: Array.IndexOf(ranks, Netting.NewOrder), Millionths: Netting.Millionths(e.Quantity))]
                        : classes[(e.ITEMNUM, e.Warehouse, e.Kind, e.Ref)].Select(n => (Rank: Array.IndexOf(ranks, n.DemandClass), Millionths: Netting.Millionths(n.Quantity)))
                    let beyond = e.Kind != Allocated && !(e.Kind == Transfer && IsPlaced(e.Ref) && e.Rank == 0) && !InLead(e.ITEMNUM, e.Warehouse, e.Date)
                    select (Element: e, Part: part, Beyond: beyond))
                    // Beyond the lead time by date, as Of has it; within it what the ERP allocated first, then the Demand Priority keys.
                    .OrderBy(x => x.Beyond)
                    .ThenBy(x => x.Beyond || x.Part.Rank < 0 ? 0 : 1)
                    .ThenBy(x => x.Beyond || x.Part.Rank < 0 ? [] : Keys(x.Element, x.Part.Rank), DemandPriorityParams.ByKeys)
                    .ThenBy(x => x.Element.Date).ThenBy(x => x.Element.Rank).ThenBy(x => x.Element.Ref).ThenBy(x => x.Part.Rank)
                    .Select(x => (x.Element, x.Part.Millionths));
                promises.AddRange(Promised(parts, [.. supplies[item.Key]]));
                promises.AddRange(item.Where(e => e.Kind == Safety).Select(e => new Promise(e, e.Date, Netting.Millionths(e.Quantity))));
            }
            using DataFrame promised = DataFrame.From<PromisedElement>(
            [
                .. promises.GroupBy(p => (p.Element.ITEMNUM, p.Element.Warehouse, p.Element.Kind, p.Element.Ref, p.Day)).Select(g =>
                {
                    Element e = g.First().Element;
                    return new PromisedElement(e.ITEMNUM, e.Warehouse, e.Kind, e.Ref, e.Date, e.Tier, e.Rank, g.Sum(p => p.Millionths) / 1e6, g.Key.Day);
                }),
            ]);
            using DataFrame there = DataFrame.From<Element>([.. supply.Select(e => e with { Quantity = Netting.Millionths(e.Quantity) / 1e6 })]);
            IQueryable<Interval> needed =
                from e in promised.AsQueryable<PromisedElement>()
                let end = e.Quantity.CumSum().Over(new { e.ITEMNUM, e.Warehouse }, new { e.Tier, e.Day, e.Date, e.Rank, e.Ref })
                select new Interval(e.ITEMNUM, e.Warehouse, e.Kind, e.Ref, e.Date, "", Math.Round(end * 1e6) / 1e6);
            using DataFrame byPriority = Match(needed, Intervals(there.AsQueryable<Element>())).ToDataFrame();
            if (preempted != null) preempted.AddRange(Preemptions(byDate, byPriority, InLead));
            return (
                from p in byDate.AsQueryable<Peg>().Where(p => !places.AsQueryable<Route.ItemPlace>().Any(i => i.ITEMNUM == p.ITEMNUM && i.Warehouse == p.Warehouse))
                    .Concat(byPriority.AsQueryable<Peg>())
                orderby p.ITEMNUM, p.Warehouse, p.NeedDate, p.DemandKind, p.DemandRef, p.AvailableDate, p.SupplyRef
                select p).ToDataFrame();
        }
    }

    /// <summary>The order lines within their lead time met in time by date, every part, but late or not at all by priority.</summary>
    private static IEnumerable<Preempted> Preemptions(DataFrame byDate, DataFrame byPriority, Func<string, string, DateOnly, bool> inLead)
    {
        static bool Late(Peg p) => p.SupplyKind == "" || p.DaysLate > 0;
        HashSet<(string, string, string)> timely =
        [
            .. byDate.AsQueryable<Peg>().Where(p => p.DemandKind == Order).ToList().GroupBy(p => (p.ITEMNUM, p.Warehouse, p.DemandRef))
                .Where(g => g.All(p => !Late(p))).Select(g => g.Key),
        ];
        return byPriority.AsQueryable<Peg>().Where(p => p.DemandKind == Order).ToList()
            .Where(p => Late(p) && timely.Contains((p.ITEMNUM, p.Warehouse, p.DemandRef)) && inLead(p.ITEMNUM, p.Warehouse, p.NeedDate!.Value))
            .Select(p => new Preempted(p.ITEMNUM, p.Warehouse, p.DemandRef)).Distinct();
    }

    /// <summary>A demand, or the part of it, promised for a day.</summary>
    private sealed record Promise(Element Element, DateOnly Day, long Millionths);

    private sealed record PromisedElement(
        string ITEMNUM, string Warehouse, string Kind, string Ref, DateOnly Date, int Tier, int Rank, double Quantity, DateOnly Day);

    /// <summary>
    /// The days <paramref name="demand"/> is promised, in its order. On each day supply comes, the free is what is there by
    /// then less what is promised by then; a demand promised for a day takes from the free of that day and all after it, so
    /// it can have at most the least of them. In whole millionths: the ends of two promises never fall together. What no supply is left for is promised for no day (the last there is).
    /// </summary>
    private static IEnumerable<Promise> Promised(IEnumerable<(Element Element, long Millionths)> demand, List<Element> supply)
    {
        // Days of supply, and the free on each, which holds until the day before the next. Promises cut further days in.
        SortedDictionary<DateOnly, long> there = [];
        foreach (Element s in supply) there[s.Date] = there.GetValueOrDefault(s.Date) + Netting.Millionths(s.Quantity);
        List<DateOnly> days = [.. there.Keys];
        List<long> free = [];
        foreach (long quantity in there.Values) free.Add((free.Count == 0 ? 0 : free[^1]) + quantity);

        foreach (var (element, quantity) in demand)
        {
            long rest = quantity;
            int at = days.BinarySearch(element.Date);
            if (at < 0)
            {
                at = ~at;
                days.Insert(at, element.Date);
                free.Insert(at, at == 0 ? 0 : free[at - 1]);
            }
            for (; at < days.Count && rest > 0; at++)
            {
                long least = rest;
                for (int i = at; i < days.Count; i++) least = Math.Min(least, free[i]);
                if (least <= 0) continue;
                for (int i = at; i < days.Count; i++) free[i] -= least;
                rest -= least;
                yield return new(element, days[at], least);
            }
            if (rest > 0) yield return new(element, DateOnly.MaxValue, rest);
        }
    }

    private static Sides Elements(
        NetForecast net, IQueryable<ItemSafety> safeties, IQueryable<OnHand> stock, IQueryable<EtaRow> etas, IQueryable<SmartOrder> planned,
        IQueryable<DemandLine> lines, IQueryable<Replacement> replacements, DateOnly asOf, IQueryable<ItemLead>? leads)
    {
        IQueryable<Succession> successors = WeeklyDemand.Successors(lines, replacements, asOf);
        DateOnly week = WeeklyDemand.MondayOf(asOf);
        int offset = week.DayNumber - asOf.DayNumber; // a week's Monday, in days from the as-of

        IQueryable<KnownLine> orders =
            from c in net.Consumptions.Select(c => new KnownLine(c.ITEMNUM, c.Warehouse, c.LORD, c.LLINE, c.Requested, c.Quantity)).AsPolarsQueryable()
            group c.Quantity by new { c.ITEMNUM, c.Warehouse, c.LORD, c.LLINE, c.Requested } into g
            select new KnownLine(g.Key.ITEMNUM, g.Key.Warehouse, g.Key.LORD, g.Key.LLINE, g.Key.Requested, g.Sum());
        var known =
            from o in orders
            group o.Quantity by new { o.ITEMNUM, o.Warehouse } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, Quantity = g.Sum() };

        var held =
            from s in stock
            join r in successors on new { s.ITEMNUM, s.Warehouse } equals new { ITEMNUM = r.ITEMNUM_PARENT, r.Warehouse } into taken
            from r in taken.DefaultIfEmpty()
            group s by new { ITEMNUM = r == null ? s.ITEMNUM : r.Successor, s.Warehouse } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, OnHand = g.Sum(s => s.QTYOH ?? 0), Allocated = g.Sum(s => (s.QTYOH ?? 0) - (s.AVAIL ?? 0)) };

        // The transfer orders placed, at the warehouse that sends them: what of each the stock allocated there holds, the
        // oldest first, is out of its allocated block, as the known orders are; the rest is an order like a customer's, as
        // the users there decide what the stock is allocated to.
        List<PlacedLine> placedParts = [];
        if (net.Placed.Count > 0)
        {
            HashSet<(string, string)> sending = [.. net.Placed.Select(p => (p.ITEMNUM, p.FromWarehouse))];
            Dictionary<(string, string), double> free = (
                from h in held
                join k in known on new { h.ITEMNUM, h.Warehouse } equals new { k.ITEMNUM, k.Warehouse } into ordered
                from k in ordered.DefaultIfEmpty()
                select new { h.ITEMNUM, h.Warehouse, Free = h.Allocated - (k == null ? 0 : k.Quantity) })
                .ToList().Where(h => sending.Contains((h.ITEMNUM, h.Warehouse))).ToDictionary(h => (h.ITEMNUM, h.Warehouse), h => Math.Max(h.Free, 0));
            // A sequence: each order takes of what those before it left.
            foreach (Network.OpenTransfer p in net.Placed.OrderBy(p => p.POEntryDate).ThenBy(p => p.PONUM, StringComparer.Ordinal).ThenBy(p => p.POLINE, StringComparer.Ordinal))
            {
                double held2 = Math.Min(p.Quantity, free.GetValueOrDefault((p.ITEMNUM, p.FromWarehouse)));
                free[(p.ITEMNUM, p.FromWarehouse)] = free.GetValueOrDefault((p.ITEMNUM, p.FromWarehouse)) - held2;
                string reference = PlacedRef(p.ToWarehouse, p.PONUM, p.POLINE);
                placedParts.Add(new(p.ITEMNUM, p.FromWarehouse, reference, held2, 0));
                placedParts.Add(new(p.ITEMNUM, p.FromWarehouse, reference, p.Quantity - held2, 1));
            }
        }
        IQueryable<PlacedLine> placed = placedParts.AsPolarsQueryable();
        var sent =
            from p in placed
            where p.Rank == 0
            group p.Quantity by new { p.ITEMNUM, p.Warehouse } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, Quantity = g.Sum() };

        IQueryable<Element> demand =
            orders.Select(o => new Element(o.ITEMNUM, o.Warehouse, Order, o.LORD + "|" + o.LLINE, o.Requested, 0, 1, o.Quantity, ""))
            .Concat(
                from h in held
                join k in known on new { h.ITEMNUM, h.Warehouse } equals new { k.ITEMNUM, k.Warehouse } into ordered
                from k in ordered.DefaultIfEmpty()
                join p in sent on new { h.ITEMNUM, h.Warehouse } equals new { p.ITEMNUM, p.Warehouse } into going
                from p in going.DefaultIfEmpty()
                select new Element(h.ITEMNUM, h.Warehouse, Allocated, "", asOf, 0, 0, h.Allocated - (k == null ? 0 : k.Quantity) - (p == null ? 0 : p.Quantity), ""))
            .Concat(placed.Select(p => new Element(p.ITEMNUM, p.Warehouse, Transfer, p.Ref, asOf, 0, p.Rank, p.Quantity, "")))
            .Concat(
                from w in net.Weeks
                where w.Quantity > 0
                join l in leads ?? Array.Empty<ItemLead>().AsPolarsQueryable() on new { w.ITEMNUM, w.Warehouse } equals new { l.ITEMNUM, l.Warehouse } into led
                from l in led.DefaultIfEmpty()
                // A week beyond the lead time is bought by a later order: it comes after the safety stock (Tier 2).
                let beyond = l != null && l.LeadDays != null && offset + 7 * w.Step > l.LeadDays
                select new Element(w.ITEMNUM, w.Warehouse, Forecast, "W" + w.Step.ToString("D2"), week.AddDays(7 * w.Step), beyond ? 2 : 0, 2, w.Quantity!.Value, ""))
            .Concat(
                from f in safeties
                where f.FinalSafetyStock > 0
                select new Element(f.ITEMNUM, f.Warehouse, Safety, "", asOf, 1, 3, f.FinalSafetyStock, ""));

        // What other warehouses are to be sent, each week's due on its Monday (now: at once), an order like the customers'.
        if (net.Transfers.Count > 0)
            demand = demand.Concat(net.Transfers
                .Select(t => new Element(t.ITEMNUM, t.FromWarehouse, Transfer, t.ToWarehouse + "|" + WeekRef((int)t.DueWeek), t.DueWeek == 0 ? asOf : week.AddDays(7 * (int)t.DueWeek), 0, 1, t.Quantity, ""))
                .AsPolarsQueryable());

        IQueryable<Element> supply =
            held.Select(h => new Element(h.ITEMNUM, h.Warehouse, OnHandSupply, "", asOf, 0, 0, h.OnHand, ""))
            .Concat(
                from e in etas
                join r in successors on new { e.ITEMNUM, e.Warehouse } equals new { ITEMNUM = r.ITEMNUM_PARENT, r.Warehouse } into taken
                from r in taken.DefaultIfEmpty()
                select new Element(
                    r == null ? e.ITEMNUM : r.Successor, e.Warehouse, PoLine, e.PONUM + "|" + e.POLINE, e.ETA_Date < asOf ? asOf : e.ETA_Date, 0, 1, e.InTransitQty,
                    e.VendorCode))
            .Concat(
                from o in planned
                select new Element(o.ITEMNUM, o.Warehouse, Planned, o.VendorCode + "|" + o.TransportMode, o.ArrivalDate, 0, 2, o.OrderQty, o.VendorCode));

        return new(demand, supply);
    }

    /// <summary>The pegs of the demand and the supply, each laid end to end on its item's axis.</summary>
    private static IQueryable<Peg> Match(IQueryable<Interval> needed, IQueryable<Interval> there)
    {
        IQueryable<Segment> segments =
            from p in needed.Select(i => new Point(i.ITEMNUM, i.Warehouse, i.End)).Union(there.Select(i => new Point(i.ITEMNUM, i.Warehouse, i.End)))
            let start = ((double?)p.End).Shift(1).Over(new { p.ITEMNUM, p.Warehouse }, p.End)
            select new Segment(p.ITEMNUM, p.Warehouse, start ?? 0, p.End);

        IQueryable<Wanted> wanted = segments.JoinAsOf(
            needed, s => s.End, i => i.End, s => new { s.ITEMNUM, s.Warehouse }, i => new { i.ITEMNUM, i.Warehouse },
            (s, i) => new Wanted(s.ITEMNUM, s.Warehouse, s.Start, s.End, i == null ? "" : i.Kind, i == null ? "" : i.Ref, i == null ? null : i.Date),
            strategy: Polars.CSharp.AsofStrategy.Forward);
        IQueryable<Matched> matched = wanted.JoinAsOf(
            there, w => w.End, i => i.End, w => new { w.ITEMNUM, w.Warehouse }, i => new { i.ITEMNUM, i.Warehouse },
            (w, i) => new Matched(
                w.ITEMNUM, w.Warehouse, w.End - w.Start, w.Kind, w.Ref, w.Date, i == null ? "" : i.Kind, i == null ? "" : i.Ref, i == null ? "" : i.Vendor,
                i == null ? null : i.Date),
            strategy: Polars.CSharp.AsofStrategy.Forward);

        return
            from m in matched
            group m.Quantity by new { m.ITEMNUM, m.Warehouse, m.DemandKind, m.DemandRef, m.NeedDate, m.SupplyKind, m.SupplyRef, m.VendorCode, m.AvailableDate } into g
            let quantity = Math.Round(g.Sum() * 1e6) / 1e6 // to the millionth, as the ends
            where quantity > 0
            orderby g.Key.ITEMNUM, g.Key.Warehouse, g.Key.NeedDate, g.Key.DemandKind, g.Key.DemandRef, g.Key.AvailableDate, g.Key.SupplyRef
            select new Peg(
                g.Key.ITEMNUM, g.Key.Warehouse, g.Key.DemandKind, g.Key.DemandRef, g.Key.NeedDate, g.Key.SupplyKind, g.Key.SupplyRef, g.Key.VendorCode,
                g.Key.AvailableDate, quantity,
                g.Key.NeedDate == null || g.Key.AvailableDate == null ? null
                    : (long?)Math.Max(0, g.Key.AvailableDate.Value.DayNumber - g.Key.NeedDate.Value.DayNumber));
    }

    /// <summary>
    /// Each element's interval on its item's axis, in its order: by tier (the safety stock, then the forecast beyond the lead time, after the rest), then by day, rank and reference. Ends
    /// to the millionth, so that demand and supply that end together cut no sliver between them.
    /// </summary>
    private static IQueryable<Interval> Intervals(IQueryable<Element> elements) =>
        from e in elements
        where e.Quantity > 1e-9
        let end = e.Quantity.CumSum().Over(new { e.ITEMNUM, e.Warehouse }, new { e.Tier, e.Date, e.Rank, e.Ref })
        select new Interval(e.ITEMNUM, e.Warehouse, e.Kind, e.Ref, e.Date, e.Vendor, Math.Round(end * 1e6) / 1e6);

    /// <summary>
    /// The known order lines met late or not at all (<see cref="PlanExceptions.OrderLate"/>, one an order line, needed
    /// when wanted, short what comes late or never), each with its causes: a PO line or planned order late
    /// (<see cref="PlanExceptions.SupplyLate"/>, a planned order's chained to its item's Late exception, where it has one),
    /// or no supply (<see cref="PlanExceptions.NoSupply"/>, chained to its item's Unsourced exception, where it has one).
    /// No supply is an exception only for an order wanted within its item's lead time (<paramref name="leads"/>, days; all
    /// where it has none): MRP orders what is needed now, and one wanted later is bought in time by a later order.
    /// </summary>
    /// <param name="preempted">The order lines served after demand of higher priority (<see cref="ByPriority"/>): each late one has that cause too (<see cref="PlanExceptions.Preempted"/>).</param>
    public static (List<PlanException> Symptoms, List<ExceptionCause> Causes) Exceptions(
        IReadOnlyList<Peg> pegs, IReadOnlySet<string> exceptionIds, IReadOnlyDictionary<(string, string), long?>? leads = null, DateOnly? asOf = null,
        IReadOnlyCollection<Preempted>? preempted = null)
    {
        var (symptoms, causes) = Late(pegs, exceptionIds, leads, asOf, Order, PlanExceptions.OrderLate, p => p.Warehouse);
        HashSet<string> ids = [.. symptoms.Select(s => s.ExceptionId)];
        foreach (Preempted p in preempted ?? [])
        {
            string id = p.ITEMNUM + "|" + p.Warehouse + "|" + PlanExceptions.OrderLate + "|" + p.Ref;
            if (!ids.Contains(id)) continue;
            PlanException symptom = symptoms.First(s => s.ExceptionId == id);
            causes.Add(new(id, PlanExceptions.Preempted, symptom.NeedDate, p.ITEMNUM, p.Warehouse, PlanExceptions.OrderLineObject, p.Ref.Replace('|', '-'), null,
                "In time by date; its supply went first to demand of higher priority"));
        }
        return (symptoms, causes);
    }

    /// <summary>
    /// The transfers sent late or not at all (<see cref="PlanExceptions.TransferLate"/>), as <see cref="Exceptions"/> has the orders: an
    /// exception of the warehouse that waits, its causes at the one that sends.
    /// </summary>
    public static (List<PlanException> Symptoms, List<ExceptionCause> Causes) TransferExceptions(
        IReadOnlyList<Peg> pegs, IReadOnlySet<string> exceptionIds, IReadOnlyDictionary<(string, string), long?>? leads = null, DateOnly? asOf = null) =>
        Late(pegs, exceptionIds, leads, asOf, Transfer, PlanExceptions.TransferLate, p => p.DemandRef.Split('|')[0]);

    /// <summary>A flight SmartMRP would plan were the goods allowed to fly (<see cref="Fcl.BlockedFlight"/>), as the safety stock's causes take it.</summary>
    public sealed record Stopped(string ITEMNUM, string Warehouse, string VendorCode, string TransportMode, long OrderQty, DateOnly ArrivalDate);

    /// <summary>
    /// The items whose safety stock is not all there by the end of their lead time (<see cref="PlanExceptions.SafetyShort"/>,
    /// needed then, short what of it no supply meets or only supply that comes after), the root causes of each: a PO line
    /// that comes after (<see cref="PlanExceptions.SafetyPoAfterLead"/>: expedite it, an order now comes no sooner), a planned
    /// order that cannot come sooner (<see cref="PlanExceptions.LateByLeadTime"/>, chained to the item's Late exception), no
    /// supply (<see cref="PlanExceptions.NoSupply"/>, chained to its Unsourced exception); and, of the item, its orders above
    /// the forecast (<see cref="PlanExceptions.OrderAboveForecast"/>, chained to its OverConsumed exception) and a flight
    /// that waits for an approval (<see cref="PlanExceptions.FlightNotApproved"/>). Only items with a lead time: the
    /// safety stock is measured where an order placed now arrives. Pegging puts it before the forecast beyond the lead time,
    /// so what it lacks is not what later demand took.
    /// </summary>
    public static (List<PlanException> Symptoms, List<ExceptionCause> Causes) SafetyExceptions(
        IReadOnlyList<Peg> pegs, IReadOnlySet<string> exceptionIds, IReadOnlyDictionary<(string, string), long?> leads, DateOnly asOf, IReadOnlyList<Stopped>? stopped = null)
    {
        ILookup<(string, string), Stopped> flights = (stopped ?? []).ToLookup(f => (f.ITEMNUM, f.Warehouse));
        List<PlanException> symptoms = [];
        List<ExceptionCause> causes = [];
        foreach (var item in pegs.Where(p => p.DemandKind == Safety).GroupBy(p => (p.ITEMNUM, p.Warehouse)).OrderBy(g => g.Key))
        {
            if (leads.GetValueOrDefault(item.Key) is not long days) continue;
            DateOnly end = asOf.AddDays((int)days);
            List<Peg> wanting = [.. item.Where(p => p.SupplyKind == "" || p.AvailableDate > end)];
            double short_ = Math.Round(wanting.Sum(p => p.Quantity), 6);
            if (short_ <= 1e-6) continue;
            var (itemNum, warehouse) = item.Key;
            string id = itemNum + "|" + warehouse + "|" + PlanExceptions.SafetyShort;
            string? Parent(string symptom) => exceptionIds.Contains(itemNum + "|" + warehouse + "|" + symptom) ? itemNum + "|" + warehouse + "|" + symptom : null;
            symptoms.Add(new(id, itemNum, warehouse, end, short_, PlanExceptions.SafetyShort));
            foreach (Peg p in wanting.OrderBy(p => p.AvailableDate ?? DateOnly.MaxValue).ThenBy(p => p.SupplyRef, StringComparer.Ordinal))
                causes.Add(p.SupplyKind switch
                {
                    "" => new(id, PlanExceptions.NoSupply, end, itemNum, warehouse, "", "", Parent(PlanExceptions.Unsourced),
                        FormattableString.Invariant($"{p.Quantity:0.##} of the safety stock without planned supply")),
                    PoLine => new(id, PlanExceptions.SafetyPoAfterLead, p.AvailableDate!.Value, itemNum, p.VendorCode, PlanExceptions.PoLine, p.SupplyRef, null,
                        FormattableString.Invariant($"{p.Quantity:0.##} available on {p.AvailableDate:yyyy-MM-dd}, {p.AvailableDate!.Value.DayNumber - end.DayNumber} days after the lead time ends")),
                    _ => new(id, PlanExceptions.LateByLeadTime, p.AvailableDate!.Value, itemNum, p.VendorCode, PlanExceptions.PlannedOrder, p.SupplyRef, Parent(PlanExceptions.Late),
                        FormattableString.Invariant($"{p.Quantity:0.##} by the planned order, available on {p.AvailableDate:yyyy-MM-dd}")),
                });
            if (Parent(PlanExceptions.OverConsumed) is string over)
                causes.Add(new(id, PlanExceptions.OrderAboveForecast, asOf, itemNum, warehouse, PlanExceptions.Exception, over, over, "Open orders exceed the forecast"));
            foreach (Stopped f in flights[item.Key])
                causes.Add(new(id, PlanExceptions.FlightNotApproved, f.ArrivalDate, itemNum, f.VendorCode, PlanExceptions.RouteObject, f.VendorCode + "|" + f.TransportMode, null,
                    FormattableString.Invariant($"{f.OrderQty} by air would be available on {f.ArrivalDate:yyyy-MM-dd}")));
        }
        return (symptoms, causes);
    }

    private static (List<PlanException> Symptoms, List<ExceptionCause> Causes) Late(
        IReadOnlyList<Peg> pegs, IReadOnlySet<string> exceptionIds, IReadOnlyDictionary<(string, string), long?>? leads, DateOnly? asOf, string kind, string name, Func<Peg, string> waits)
    {
        bool InLead(Peg p) =>
            asOf is not DateOnly day || leads == null || leads.GetValueOrDefault((p.ITEMNUM, p.Warehouse)) is not long days || p.NeedDate!.Value <= day.AddDays((int)days);
        List<Peg> late = [.. pegs.Where(p => p.DemandKind == kind && (p.SupplyKind == "" ? InLead(p) : p.DaysLate > 0))];
        string Id(Peg p) => p.ITEMNUM + "|" + waits(p) + "|" + name + "|" + p.DemandRef;
        string? Parent(Peg p, string symptom) => exceptionIds.Contains(p.ITEMNUM + "|" + p.Warehouse + "|" + symptom) ? p.ITEMNUM + "|" + p.Warehouse + "|" + symptom : null;

        List<PlanException> symptoms =
        [
            .. late.GroupBy(Id).Select(g => new PlanException(
                g.Key, g.First().ITEMNUM, waits(g.First()), g.First().NeedDate!.Value, Math.Round(g.Sum(p => p.Quantity), 6), name)),
        ];
        List<ExceptionCause> causes =
        [
            .. late.Select(p => p.SupplyKind == ""
                ? new ExceptionCause(Id(p), PlanExceptions.NoSupply, p.NeedDate!.Value, p.ITEMNUM, p.Warehouse, "", "", Parent(p, PlanExceptions.Unsourced),
                    FormattableString.Invariant($"{p.Quantity:0.##} without planned supply"))
                : new ExceptionCause(Id(p), PlanExceptions.SupplyLate, p.AvailableDate!.Value, p.ITEMNUM, p.VendorCode,
                    p.SupplyKind == PoLine ? PlanExceptions.PoLine : PlanExceptions.PlannedOrder, p.SupplyRef,
                    p.SupplyKind == Planned ? Parent(p, PlanExceptions.Late) : null,
                    FormattableString.Invariant($"{p.Quantity:0.##} available on {p.AvailableDate:yyyy-MM-dd}, {p.DaysLate} days after the required date"))),
        ];
        return (symptoms, causes);
    }
}
