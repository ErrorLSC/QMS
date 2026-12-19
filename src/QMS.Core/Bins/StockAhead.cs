using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Planning;

namespace QMS.Core.Bins;

/// <summary>An order the plan proposes, not placed yet: the pieces and the day they would arrive.</summary>
public sealed record ProposedArrival(string ITEMNUM, string Warehouse, DateOnly ArrivalDate, double Quantity);

/// <summary>
/// An item's stock over a bucket of the plan: what comes in of the open PO lines (<paramref name="Due"/>) and of the orders
/// proposed (<paramref name="Ordered"/>), what is wanted (<paramref name="Wanted"/>), and what is left at its end, below 0
/// where customers wait.
/// </summary>
public sealed record StockChange(string ITEMNUM, DateOnly BucketStart, double Due, double Ordered, double Wanted, double Left);

/// <summary>A bucket of the plan, from the as-of on.</summary>
public sealed record StockBucket(DateOnly Start, DateOnly First, DateOnly End);

/// <summary>An item in a bin (null: in none on the map): the pieces there now, then at the end of each bucket.</summary>
public sealed record BinLot(string? WLOC, string ITEMNUM, double[] Pieces);

/// <summary>An item that runs out: the first step it is short at, the most it is short of, and the bin it is at home in.</summary>
public sealed record RunsOut(string ITEMNUM, string? WLOC, int Step, double Short);

/// <summary>A bin that goods are to come into for which it has no room: the first step, and the fullest it gets, of what it holds.</summary>
public sealed record Overflow(string WLOC, int Step, double Full);

/// <summary>Goods to come that have no bin on the map: the pieces, and the first step some come at.</summary>
/// <param name="Placeless">They have no home bin at all; else theirs is not on the map.</param>
public sealed record Homeless(string ITEMNUM, int Step, double Pieces, bool Placeless);

/// <summary>
/// The warehouse ahead: what lies in each bin at the end of every bucket of the inventory plan (<see cref="InventoryPlan"/>).
/// Step 0 is the stock now, as <see cref="BinMap"/> shows it; step n the end of the nth bucket.
/// </summary>
/// <remarks>
/// <para>
/// The plan's movements already hold the known orders the stock's allocation does not; what is allocated (QTYOH - AVAIL) is
/// still in the bins, and leaves in the first bucket, when pegging needs it. The orders proposed are not in the plan and are
/// added where asked for.
/// </para>
/// <para>
/// What is wanted and not there is served when goods come, as pegging has it: so the balance runs on below 0, and the bins
/// hold what is above it. Goods come into the item's home bin, else to where most of it lies, and leave from there first.
/// </para>
/// </remarks>
public sealed record StockAhead(
    IReadOnlyList<StockBucket> Buckets, IReadOnlyList<BinLot> Lots, IReadOnlyList<StockChange> Changes, IReadOnlyList<RunsOut> Out,
    IReadOnlyList<Overflow> Overflows, IReadOnlyList<Homeless> NoBin)
{
    /// <summary>Pieces: a forecast is in fractions, so an item is short from half a piece on.</summary>
    private const double Half = 0.5;

    private sealed record Change(string ITEMNUM, DateOnly BucketStart, double Due, double Ordered, double Wanted);

    private sealed record Opening(string ITEMNUM, double Quantity);

    /// <summary>Each item's movements in <paramref name="warehouse"/> by bucket and what they leave of its stock.</summary>
    public static IQueryable<StockChange> Balance(
        IQueryable<InventoryMove> plan, IQueryable<ProposedArrival> orders, IQueryable<CalendarDay> calendar, IQueryable<OnHand> stock, string warehouse, DateOnly asOf)
    {
        IQueryable<Change> planned =
            from m in plan
            where m.Warehouse == warehouse
            select new Change(m.ITEMNUM, m.BucketStart, m.QtyChange > 0 ? m.QtyChange : 0.0, 0.0, m.QtyChange < 0 ? -m.QtyChange : 0.0);
        IQueryable<Change> ordered =
            from o in orders
            where o.Warehouse == warehouse && o.Quantity > 0
            join d in calendar on (o.ArrivalDate < asOf ? asOf : o.ArrivalDate) equals d.Date
            select new Change(o.ITEMNUM, d.BucketStart, 0.0, o.Quantity, 0.0);
        IQueryable<Change> allocated =
            from s in stock
            where s.Warehouse == warehouse && (s.QTYOH ?? 0) > (s.AVAIL ?? 0)
            from d in calendar
            where d.Date == asOf
            select new Change(s.ITEMNUM, d.BucketStart, 0.0, 0.0, (s.QTYOH ?? 0) - (s.AVAIL ?? 0));
        IQueryable<Opening> opening =
            from s in stock
            where s.Warehouse == warehouse
            group s by s.ITEMNUM into g
            select new Opening(g.Key, g.Sum(s => s.QTYOH ?? 0));

        var summed =
            from c in planned.Concat(ordered).Concat(allocated)
            group c by new { c.ITEMNUM, c.BucketStart } into g
            select new { g.Key.ITEMNUM, g.Key.BucketStart, Due = g.Sum(c => c.Due), Ordered = g.Sum(c => c.Ordered), Wanted = g.Sum(c => c.Wanted) };
        return
            from c in summed
            join o in opening on c.ITEMNUM equals o.ITEMNUM into held
            from o in held.DefaultIfEmpty()
            let net = (c.Due + c.Ordered - c.Wanted).CumSum().Over(c.ITEMNUM, c.BucketStart)
            orderby c.ITEMNUM, c.BucketStart
            select new StockChange(c.ITEMNUM, c.BucketStart, c.Due, c.Ordered, c.Wanted, (o == null ? 0 : o.Quantity) + net);
    }

    /// <summary>The buckets of a plan's calendar, in order.</summary>
    public static IQueryable<StockBucket> BucketsOf(IQueryable<CalendarDay> calendar) =>
        from d in calendar
        group d by new { d.BucketStart, d.BucketEnd } into g
        orderby g.Key.BucketStart
        select new StockBucket(g.Key.BucketStart, g.Min(d => d.Date), g.Key.BucketEnd);

    /// <summary>The warehouse of <paramref name="map"/> over <paramref name="buckets"/>, by the stock's <paramref name="changes"/> (<see cref="Balance"/>).</summary>
    /// <remarks>C#: which bin a piece comes to and goes from depends on what is left in each, bucket after bucket.</remarks>
    public static StockAhead Of(BinMap map, IReadOnlyList<StockBucket> buckets, IReadOnlyList<StockChange> changes)
    {
        int steps = buckets.Count + 1;
        Dictionary<DateOnly, int> step = buckets.Select((b, i) => (b.Start, i + 1)).ToDictionary(b => b.Start, b => b.Item2);
        IReadOnlyDictionary<string, string> homes = map.HomeOf ?? new Dictionary<string, string>();
        HashSet<string> placeless = [.. map.Placeless.Select(p => p.ITEMNUM)];
        ILookup<string, (string WLOC, double Pieces)> lying = map.Stock.GroupBy(s => (s.ITEMNUM, s.LOCATION))
            .Select(g => (g.Key.ITEMNUM, g.Key.LOCATION, Pieces: g.Sum(s => s.QTYOH))).ToLookup(s => s.ITEMNUM, s => (s.LOCATION, s.Pieces));
        Dictionary<string, List<StockChange>> moving = changes.GroupBy(c => c.ITEMNUM).ToDictionary(g => g.Key, g => g.OrderBy(c => c.BucketStart).ToList());

        List<BinLot> lots = [];
        List<RunsOut> runs = [];
        List<Homeless> homeless = [];
        foreach (string item in lying.Select(g => g.Key).Union(moving.Keys).Order(StringComparer.Ordinal))
        {
            List<(string? WLOC, double Pieces)> there = [.. lying[item].OrderByDescending(l => l.Pieces).ThenBy(l => l.WLOC, StringComparer.Ordinal).Select(l => ((string?)l.WLOC, l.Pieces))];
            if (!moving.TryGetValue(item, out List<StockChange>? moves))
            {
                lots.AddRange(there.Select(l => new BinLot(l.WLOC, item, [.. Enumerable.Repeat(l.Pieces, steps)])));
                continue;
            }
            string? home = homes.GetValueOrDefault(item) ?? there.FirstOrDefault().WLOC;
            double opening = moves[0].Left - moves[0].Due - moves[0].Ordered + moves[0].Wanted;
            // Where it comes to and goes from first, then the others; last what lies off the map.
            List<string?> bins = [.. new[] { home }.Concat(there.Select(l => l.WLOC)).Append(null).Distinct()];
            double[][] pieces = [.. bins.Select(_ => new double[steps])];
            foreach (var (bin, quantity) in there) pieces[bins.IndexOf(bin)][0] = quantity;
            pieces[bins.IndexOf(null)][0] += Math.Max(opening - there.Sum(l => l.Pieces), 0);
            double held = Math.Max(opening, 0);
            int next = 0;
            for (int s = 1; s < steps; s++)
            {
                foreach (double[] p in pieces) p[s] = p[s - 1];
                if (next == moves.Count || step[moves[next].BucketStart] != s) continue;
                double now = Math.Max(moves[next++].Left, 0), more = now - held;
                held = now;
                if (more > 0) pieces[0][s] += more;
                else
                    foreach (double[] p in pieces)
                    {
                        double taken = Math.Min(p[s], -more);
                        p[s] -= taken;
                        more += taken;
                    }
            }
            lots.AddRange(bins.Select((b, i) => new BinLot(b, item, pieces[i])).Where(l => l.Pieces.Any(p => p > 1e-9)));
            if (moves.Find(m => m.Left <= -Half) is StockChange first) runs.Add(new(item, home, step[first.BucketStart], -moves.Min(m => m.Left)));
            if (home == null && moves.Find(m => m.Due + m.Ordered > 0) is StockChange coming)
                homeless.Add(new(item, step[coming.BucketStart], moves.Sum(m => m.Due + m.Ordered), placeless.Contains(item)));
        }

        List<Overflow> overflows = [];
        foreach (var bin in lots.Where(l => l.WLOC != null).GroupBy(l => l.WLOC!))
        {
            if (map.Sizes?.GetValueOrDefault(bin.Key) is not BinSize size || size.Litres <= 0) continue;
            double[] full = [.. Enumerable.Range(0, steps).Select(s => bin.Sum(l => l.Pieces[s] * (map.Litres?.GetValueOrDefault(l.ITEMNUM) ?? 0)) / size.Litres)];
            int over = Array.FindIndex(full, f => f > 1 + 1e-6);
            if (over >= 0) overflows.Add(new(bin.Key, over, full.Max()));
        }
        return new(buckets, lots, changes,
            [.. runs.OrderBy(r => r.Step).ThenByDescending(r => r.Short).ThenBy(r => r.ITEMNUM, StringComparer.Ordinal)],
            [.. overflows.OrderBy(o => o.Step).ThenByDescending(o => o.Full).ThenBy(o => o.WLOC, StringComparer.Ordinal)],
            [.. homeless.OrderBy(h => h.Step).ThenByDescending(h => h.Pieces).ThenBy(h => h.ITEMNUM, StringComparer.Ordinal)]);
    }
}
