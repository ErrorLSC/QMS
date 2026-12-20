using QMS.Core.Bins;

namespace QMS.Web;

/// <summary>The weeks of a warehouse as the page draws them: by step, what each place holds and what moves.</summary>
public sealed class BinWeeks
{
    private readonly DateOnly _day;

    public BinWeeks(BinScene scene, StockWeeks plan)
    {
        (Plan, _day) = (plan, scene.Map.Day);
        LotsAt = plan.Lots.Where(l => l.WLOC != null).ToLookup(l => scene.At[l.WLOC!]);
        FlowsAt = plan.Flows.ToLookup(f => f.Step);
        OutOf = plan.Out.ToDictionary(o => o.ITEMNUM);
        double Of(string item) => scene.Map.Litres?.GetValueOrDefault(item) ?? 0;
        double[] Litres(IEnumerable<StockFlow> flows) => flows.Aggregate(new double[4], (sum, f) =>
        {
            double each = Of(f.ITEMNUM);
            return [sum[0] + f.Received * each, sum[1] + f.Proposed * each, sum[2] + f.Orders * each, sum[3] + f.Forecast * each];
        });
        int[] steps = [.. Enumerable.Range(0, plan.Buckets.Count)];
        LitresAt = [.. steps.Select(s => LotsAt.Sum(p => p.Sum(l => l.Pieces[s] * Of(l.ITEMNUM))))];
        FullAt = [.. steps.Select(s => Enumerable.Range(0, scene.Places.Count)
            .Select(p => LotsAt[p].GroupBy(l => l.WLOC!).Select(b => scene.Map.Sizes?.GetValueOrDefault(b.Key) is BinSize size ? b.Sum(l => l.Pieces[s] * Of(l.ITEMNUM)) / size.Litres : 0).DefaultIfEmpty().Max()).ToArray())];
        // Only what moves through a bin on the map, so that the weeks' sums explain the litres in the bins.
        FlowLitres = [.. steps.Select(s => Litres(FlowsAt[s].Where(f => f.WLOC != null)))];
        MovedAt = [.. steps.Select(s => FlowsAt[s].Where(f => f.WLOC != null).GroupBy(f => scene.At[f.WLOC!]).Select(g => (g.Key, Litres: Litres(g))).Where(g => g.Litres.Max() > 0).ToDictionary(g => g.Key, g => g.Litres))];
    }

    public StockWeeks Plan { get; }

    /// <summary>What lies in each place, step by step.</summary>
    public ILookup<int, BinLot> LotsAt { get; }

    /// <summary>By step, what comes and goes.</summary>
    public ILookup<int, StockFlow> FlowsAt { get; }

    /// <summary>The items that run out, by their number.</summary>
    public Dictionary<string, RunsOut> OutOf { get; }

    /// <summary>By step: how full each place is, its fullest bin counting; the litres in all of them; the litres that move, by kind; and by place.</summary>
    public double[][] FullAt { get; }

    public double[] LitresAt { get; }

    public double[][] FlowLitres { get; }

    public Dictionary<int, double[]>[] MovedAt { get; }

    public string When(int step) => step == Plan.Now ? $"Today, {_day:yyyy-MM-dd}" : $"As of {Plan.Buckets[step].End:yyyy-MM-dd}";

    public string Start(int step) => Plan.Buckets[step].First.ToString("yyyy-MM-dd");
}
