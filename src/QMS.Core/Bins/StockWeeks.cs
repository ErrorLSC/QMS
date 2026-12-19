using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.LeadTime;
using QMS.Core.Planning;

namespace QMS.Core.Bins;

/// <summary>An order the plan proposes, not placed yet: the pieces and the day they would arrive.</summary>
public sealed record ProposedArrival(string ITEMNUM, string Warehouse, DateOnly ArrivalDate, double Quantity);

/// <summary>
/// An item's movements in a bucket: received or due on an open PO line, coming on an order only proposed, and what goes, or
/// is wanted, for customers' orders and for the forecast. None below 0.
/// </summary>
public sealed record StockMoves(string ITEMNUM, DateOnly BucketStart, double Received, double Proposed, double Orders, double Forecast);

/// <summary>The pieces of an item in the warehouse now.</summary>
public sealed record StockNow(string ITEMNUM, double Quantity);

/// <summary>A bucket of the plan's calendar or of the weeks before it: its key there, and the days of it shown.</summary>
public sealed record StockBucket(DateOnly Start, DateOnly First, DateOnly End);

/// <summary>An item in a bin (null: in none on the map): the pieces at the end of each bucket.</summary>
public sealed record BinLot(string? WLOC, string ITEMNUM, double[] Pieces);

/// <summary>What moves of an item in a bucket (<paramref name="Step"/>), through the bin <paramref name="WLOC"/> (null: none on the map). What is wanted and not there does not move until it is.</summary>
public sealed record StockFlow(string ITEMNUM, string? WLOC, int Step, double Received, double Proposed, double Orders, double Forecast);

/// <summary>An item that runs out: the first step it is short at, the most it is short of, and the bin it is at home in.</summary>
public sealed record RunsOut(string ITEMNUM, string? WLOC, int Step, double Short);

/// <summary>A bin that goods are to come into for which it has no room: the first step, and the fullest it gets, of what it holds.</summary>
public sealed record Overflow(string WLOC, int Step, double Full);

/// <summary>Goods to come that have no bin on the map: the pieces, and the first step some come at.</summary>
/// <param name="Placeless">They have no home bin at all; else theirs is not on the map.</param>
public sealed record Homeless(string ITEMNUM, int Step, double Pieces, bool Placeless);

/// <summary>
/// The warehouse week by week: what lies in each bin at the end of every bucket, the weeks gone by and those of the
/// inventory plan (<see cref="InventoryPlan"/>). At the step <paramref name="Now"/> it is the stock <see cref="BinMap"/> shows.
/// </summary>
/// <remarks>
/// <para>
/// Ahead: the plan's arrivals come, and where asked for the orders proposed, which are not in it. The plan has its demand
/// in one sum; pegging has it apart, the customers' orders on the day each is wanted, what else is allocated at once, and the
/// net forecast by week. What is wanted and not there is served when goods come, orders before forecast: so the balance
/// runs on below 0, and the bins hold what is above it.
/// </para>
/// <para>
/// Back: no ledger of the stock is kept, so it is an estimate, from the stock now back: less what was received, and with what
/// customers ordered, on the day they wanted it, but for the orders that wait still (allocated, the newest). Below 0 they waited
/// then too, and were served when goods came. An item still below 0 before the first week does not add up
/// (<paramref name="Unexplained"/>): more came in than the stock and the orders account for.
/// </para>
/// <para>Both ways the bins are taken to be today's: goods come into the item's home bin, else to where most of it lies, and leave from there first.</para>
/// </remarks>
public sealed record StockWeeks(
    IReadOnlyList<StockBucket> Buckets, int Now, IReadOnlyList<BinLot> Lots, IReadOnlyList<StockFlow> Flows, IReadOnlyList<RunsOut> Out,
    IReadOnlyList<Overflow> Overflows, IReadOnlyList<Homeless> NoBin, IReadOnlyList<string> Unexplained)
{
    /// <summary>The weeks shown before the as-of's.</summary>
    public const int WeeksBack = 13;

    /// <summary>Pieces: a forecast is in fractions, so an item is short from half a piece on.</summary>
    private const double Half = 0.5;

    private sealed record Waiting(string ITEMNUM, double Quantity);

    /// <summary>The days gone by in the buckets the plan's calendar would have them in, to <paramref name="asOf"/>.</summary>
    public static DataFrame CalendarBack(DateOnly asOf, DayOfWeek weekStart)
    {
        using DataFrame days = PlanCalendar.Of(WeeklyDemand.MondayOf(asOf).AddDays(-7 * WeeksBack), WeeksBack, new() { WeekStart = weekStart });
        return days.AsQueryable<CalendarDay>().Where(d => d.Date <= asOf).ToDataFrame();
    }

    /// <summary>What is to move in <paramref name="warehouse"/>, by item and bucket of the plan's calendar.</summary>
    public static IQueryable<StockMoves> Ahead(
        IQueryable<InventoryMove> plan, IQueryable<Peg> pegs, IQueryable<ProposedArrival> proposed, IQueryable<CalendarDay> calendar, string warehouse, DateOnly asOf)
    {
        IQueryable<StockMoves> due =
            from m in plan
            where m.Warehouse == warehouse && m.QtyChange > 0
            select new StockMoves(m.ITEMNUM, m.BucketStart, m.QtyChange, 0.0, 0.0, 0.0);
        IQueryable<StockMoves> coming =
            from o in proposed
            where o.Warehouse == warehouse && o.Quantity > 0
            join d in calendar on (o.ArrivalDate < asOf ? asOf : o.ArrivalDate) equals d.Date
            select new StockMoves(o.ITEMNUM, d.BucketStart, 0.0, o.Quantity, 0.0, 0.0);
        IQueryable<StockMoves> ordered =
            from p in pegs
            where p.Warehouse == warehouse && (p.DemandKind == Pegging.Order || p.DemandKind == Pegging.Allocated || p.DemandKind == Pegging.Transfer) && p.NeedDate != null
            join d in calendar on p.NeedDate!.Value equals d.Date
            select new StockMoves(p.ITEMNUM, d.BucketStart, 0.0, 0.0, p.Quantity, 0.0);
        // Each forecast week, named by its Monday, over its seven days, as the inventory plan spreads it.
        var mondays =
            from d in calendar
            where d.Step >= 1
            group d by d.Step into g
            select new { Step = g.Key, Monday = g.Min(d => d.Date) };
        var shares =
            from d in calendar
            where d.Step >= 1
            group d by new { d.Step, d.BucketStart } into g
            select new { g.Key.Step, g.Key.BucketStart, Days = g.Count() };
        var weeks =
            from s in shares
            join m in mondays on s.Step equals m.Step
            select new { m.Monday, s.BucketStart, s.Days };
        IQueryable<StockMoves> forecast =
            from p in pegs
            where p.Warehouse == warehouse && p.DemandKind == Pegging.Forecast && p.NeedDate != null
            join w in weeks on p.NeedDate!.Value equals w.Monday
            select new StockMoves(p.ITEMNUM, w.BucketStart, 0.0, 0.0, 0.0, p.Quantity * w.Days / 7.0);
        return Summed(due.Concat(coming).Concat(ordered).Concat(forecast));
    }

    /// <summary>What moved in <paramref name="warehouse"/>, by item and bucket of the days gone by (<see cref="CalendarBack"/>).</summary>
    public static IQueryable<StockMoves> Back(
        IQueryable<Delivery> deliveries, IQueryable<OrderLine> orders, IQueryable<Peg> pegs, IQueryable<CalendarDay> calendar, string warehouse, DateOnly asOf)
    {
        IQueryable<StockMoves> received =
            from r in deliveries
            where r.Warehouse == warehouse && r.ReceivedQty > 0
            join d in calendar on r.ActualDeliveryDate equals d.Date
            select new StockMoves(r.ITEMNUM, d.BucketStart, r.ReceivedQty ?? 0, 0.0, 0.0, 0.0);
        IQueryable<StockMoves> returned =
            from o in orders
            where o.Warehouse == warehouse && o.LQORD < 0
            join d in calendar on o.Requested equals d.Date
            select new StockMoves(o.ITEMNUM, d.BucketStart, -o.LQORD, 0.0, 0.0, 0.0);
        IQueryable<Waiting> waiting =
            from p in pegs
            where p.Warehouse == warehouse && p.DemandKind == Pegging.Allocated
            group p by p.ITEMNUM into g
            select new Waiting(g.Key, g.Sum(p => p.Quantity));
        // The pieces ordered since each line: what waits still is taken off the newest.
        var lines =
            from o in orders
            where o.Warehouse == warehouse && o.LQORD > 0 && o.Requested <= asOf
            let since = o.LQORD.Sum().Over(o.ITEMNUM) - o.LQORD.CumSum().Over(o.ITEMNUM, new { o.Requested, o.LORD, o.LLINE })
            select new { o.ITEMNUM, o.Requested, o.LQORD, Since = since };
        IQueryable<StockMoves> shipped =
            from l in lines
            join w in waiting on l.ITEMNUM equals w.ITEMNUM into some
            from w in some.DefaultIfEmpty()
            let left = l.LQORD - Math.Min(Math.Max((w == null ? 0 : w.Quantity) - l.Since, 0), l.LQORD)
            where left > 0
            join d in calendar on l.Requested equals d.Date
            select new StockMoves(l.ITEMNUM, d.BucketStart, 0.0, 0.0, left, 0.0);
        return Summed(received.Concat(returned).Concat(shipped));
    }

    private static IQueryable<StockMoves> Summed(IQueryable<StockMoves> moves) =>
        from m in moves
        group m by new { m.ITEMNUM, m.BucketStart } into g
        orderby g.Key.ITEMNUM, g.Key.BucketStart
        select new StockMoves(g.Key.ITEMNUM, g.Key.BucketStart, g.Sum(m => m.Received), g.Sum(m => m.Proposed), g.Sum(m => m.Orders), g.Sum(m => m.Forecast));

    /// <summary>Each item's pieces in <paramref name="warehouse"/>, wherever they lie.</summary>
    public static IQueryable<StockNow> Opening(IQueryable<OnHand> stock, string warehouse) =>
        from s in stock
        where s.Warehouse == warehouse
        group s by s.ITEMNUM into g
        select new StockNow(g.Key, g.Sum(s => s.QTYOH ?? 0));

    /// <summary>The buckets of a calendar, in order.</summary>
    public static IQueryable<StockBucket> BucketsOf(IQueryable<CalendarDay> calendar) =>
        from d in calendar
        group d by d.BucketStart into g
        orderby g.Key
        select new StockBucket(g.Key, g.Min(d => d.Date), g.Max(d => d.Date));

    /// <summary>The warehouse of <paramref name="map"/> through the buckets gone by and those ahead, from the stock <paramref name="opening"/> now.</summary>
    /// <remarks>C#: which bin a piece comes to and goes from, and whom it serves, depends on what is left bucket after bucket.</remarks>
    public static StockWeeks Of(
        BinMap map, IReadOnlyList<StockNow> opening, IReadOnlyList<StockBucket> gone, IReadOnlyList<StockMoves> back, IReadOnlyList<StockBucket> coming, IReadOnlyList<StockMoves> ahead)
    {
        int now = gone.Count - 1, steps = gone.Count + coming.Count;
        // The as-of's week is in both, its days gone and its days to come: two steps.
        Dictionary<DateOnly, int> before = gone.Select((b, i) => (b.Start, i)).ToDictionary(b => b.Start, b => b.i);
        Dictionary<DateOnly, int> after = coming.Select((b, i) => (b.Start, i)).ToDictionary(b => b.Start, b => gone.Count + b.i);
        ILookup<string, (int Step, StockMoves Moves)> moving = back.Select(m => (Step: before[m.BucketStart], Moves: m)).Concat(ahead.Select(m => (Step: after[m.BucketStart], Moves: m))).ToLookup(m => m.Moves.ITEMNUM);
        Dictionary<string, double> had = opening.ToDictionary(o => o.ITEMNUM, o => o.Quantity);
        IReadOnlyDictionary<string, string> homes = map.HomeOf ?? new Dictionary<string, string>();
        HashSet<string> placeless = [.. map.Placeless.Select(p => p.ITEMNUM)];
        ILookup<string, (string WLOC, double Pieces)> lying = map.Stock.GroupBy(s => (s.ITEMNUM, s.LOCATION))
            .Select(g => (g.Key.ITEMNUM, g.Key.LOCATION, Pieces: g.Sum(s => s.QTYOH))).ToLookup(s => s.ITEMNUM, s => (s.LOCATION, s.Pieces));

        List<BinLot> lots = [];
        List<StockFlow> flows = [];
        List<RunsOut> runs = [];
        List<Homeless> homeless = [];
        List<string> unexplained = [];
        foreach (string item in lying.Select(g => g.Key).Union(moving.Select(g => g.Key)).Order(StringComparer.Ordinal))
        {
            List<(string WLOC, double Pieces)> there = [.. lying[item].OrderByDescending(l => l.Pieces).ThenBy(l => l.WLOC, StringComparer.Ordinal)];
            if (!moving.Contains(item))
            {
                lots.AddRange(there.Select(l => new BinLot(l.WLOC, item, [.. Enumerable.Repeat(l.Pieces, steps)])));
                continue;
            }
            StockMoves?[] at = new StockMoves?[steps];
            foreach (var (step, moves) in moving[item]) at[step] = moves;
            string? home = homes.GetValueOrDefault(item) ?? there.FirstOrDefault().WLOC;
            // Where it comes to and goes from first, then the others; last what lies off the map.
            List<string?> bins = [.. new[] { home }.Concat(there.Select(l => l.WLOC)).Append(null).Distinct()];
            double[][] pieces = [.. bins.Select(_ => new double[steps])];
            foreach (var (bin, quantity) in there) pieces[bins.IndexOf(bin)][now] = quantity;
            double all = had.GetValueOrDefault(item, there.Sum(l => l.Pieces));
            pieces[bins.IndexOf(null)][now] += Math.Max(all - there.Sum(l => l.Pieces), 0);

            // From the step known to the one beside it, so many pieces more or less.
            void Pass(int from, int to, double more)
            {
                foreach (double[] p in pieces) p[to] = p[from];
                if (more > 0) pieces[0][to] += more;
                else
                    foreach (double[] p in pieces)
                    {
                        double taken = Math.Min(p[to], -more);
                        p[to] -= taken;
                        more += taken;
                    }
            }

            double left = all, least = 0;
            for (int s = now; s >= 0; s--)
            {
                double held = Math.Max(left, 0), more = 0;
                if (at[s] is StockMoves m)
                {
                    left += m.Orders - m.Received;
                    more = Math.Max(left, 0) - held;
                    // What customers had waited for went when goods came, not when it was wanted.
                    if (m.Received > 0 || m.Received + more > 1e-9) flows.Add(new(item, home, s, m.Received, 0, m.Received + more, 0));
                }
                if (s > 0) Pass(s, s - 1, more); // what was before the first week is not shown
            }
            if (left <= -Half) unexplained.Add(item);

            left = all;
            double orders = 0, forecast = 0, incoming = 0; // wanted and not served; come in all
            int first = -1, arrives = -1;
            for (int s = now + 1; s < steps; s++)
            {
                double held = Math.Max(left, 0), more = 0;
                if (at[s] is StockMoves m)
                {
                    double came = m.Received + m.Proposed;
                    left += came - m.Orders - m.Forecast;
                    more = Math.Max(left, 0) - held;
                    (orders, forecast) = (orders + m.Orders, forecast + m.Forecast);
                    double gave = came - more, ordered = Math.Min(gave, orders), other = Math.Min(gave - ordered, forecast);
                    (orders, forecast) = (orders - ordered, forecast - other);
                    if (came > 0 || gave > 1e-9) flows.Add(new(item, home, s, m.Received, m.Proposed, ordered, other));
                    if (came > 0 && arrives < 0) arrives = s;
                    incoming += came;
                    if (left <= -Half && first < 0) first = s;
                    least = Math.Min(least, left);
                }
                Pass(s - 1, s, more);
            }
            lots.AddRange(bins.Select((b, i) => new BinLot(b, item, pieces[i])).Where(l => l.Pieces.Any(p => p > 1e-9)));
            if (first >= 0) runs.Add(new(item, home, first, -least));
            if (home == null && arrives >= 0) homeless.Add(new(item, arrives, incoming, placeless.Contains(item)));
        }

        List<Overflow> overflows = [];
        foreach (var bin in lots.Where(l => l.WLOC != null).GroupBy(l => l.WLOC!))
        {
            if (map.Sizes?.GetValueOrDefault(bin.Key) is not BinSize size || size.Litres <= 0) continue;
            double[] full = [.. Enumerable.Range(now + 1, coming.Count).Select(s => bin.Sum(l => l.Pieces[s] * (map.Litres?.GetValueOrDefault(l.ITEMNUM) ?? 0)) / size.Litres)];
            int over = Array.FindIndex(full, f => f > 1 + 1e-6);
            if (over >= 0) overflows.Add(new(bin.Key, now + 1 + over, full.Max()));
        }
        return new([.. gone, .. coming], now, lots, flows,
            [.. runs.OrderBy(r => r.Step).ThenByDescending(r => r.Short).ThenBy(r => r.ITEMNUM, StringComparer.Ordinal)],
            [.. overflows.OrderBy(o => o.Step).ThenByDescending(o => o.Full).ThenBy(o => o.WLOC, StringComparer.Ordinal)],
            [.. homeless.OrderBy(h => h.Step).ThenByDescending(h => h.Pieces).ThenBy(h => h.ITEMNUM, StringComparer.Ordinal)], unexplained);
    }
}
