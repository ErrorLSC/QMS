using Google.OrTools.Sat;

namespace QMS.Core.Fcl;

/// <summary>
/// A sea lane from a vendor to the port: LCL charged <paramref name="LclBase"/> a shipment plus <paramref name="LclPerTon"/>
/// a revenue ton (the greater of tonnes and cubic metres, W/M), and a 20GP box at <paramref name="BoxPrice"/> carrying up to
/// <paramref name="BoxKg"/> kilograms and <paramref name="BoxLitres"/> litres; and <paramref name="Domestic"/> a shipment for
/// customs clearance and delivery in Japan, boxes and LCL of a week cleared together. Yen.
/// </summary>
public sealed record Lane(double LclBase, double LclPerTon, double BoxPrice, long BoxKg = 18_000, long BoxLitres = 28_000, double Domestic = 0);

/// <summary>
/// What holding a line a week before it is needed costs: rented storage a cubic metre a week, capital a year on its value
/// (yen), and the most weeks a line may come early (the ageing guard: stock is written down after a year).
/// </summary>
public sealed record Holding(double StoragePerM3Week = 300, double CapitalPerYear = 0.05, int MaxEarlyWeeks = 52)
{
    /// <summary>Yen a week early for a line of <paramref name="litres"/> and <paramref name="value"/>.</summary>
    public double PerWeek(double litres, double value) => StoragePerM3Week * litres / 1000 + CapitalPerYear * value / 52;
}

/// <summary>A line to ship: its gross kilograms, litres and value, and the last week (from 0) it can leave and still arrive in time.</summary>
public sealed record CargoLine(string Id, double Kg, double Litres, double Value, int LatestWeek);

/// <summary>What leaves in a week: the boxes, the kilograms in them, the LCL revenue tons (in kg) and the freight.</summary>
public sealed record ShipWeek(int Week, int Boxes, long Kg, long Litres, long LclRevenueKg, double Freight);

/// <summary>
/// A plan for a lane: the week each line leaves (as the lines were given), the weeks' shipments, the freight and the
/// holding; <paramref name="Optimal"/> if the solver proved it best.
/// </summary>
public sealed record LotPlan(bool Optimal, double Freight, double Holding, int[] LineWeeks, ShipWeek[] Weeks)
{
    public double Cost => Freight + Holding;
}

/// <summary>
/// Which week each line of a lane leaves in, and by LCL or in boxes: the least freight and holding, every line in time.
/// </summary>
/// <remarks>
/// <para>
/// A line leaves whole in one week, no later than its last week and no earlier than the ageing guard allows; a line already
/// late leaves in week 0. Each week the lines leaving fill some boxes, and what the boxes do not hold goes LCL, charged by
/// revenue ton. A line can come early to fill a box, and pays holding for each week early. The model is CP-SAT's: kilograms,
/// litres and yen cents as integers.
/// </para>
/// <para>
/// In a week the boxes take kilograms and litres apart, as if the cargo split at will between box and LCL: for RDT, which is
/// weight-bound, it is the weight that decides. <see cref="WeekCost"/> is the same charge in closed form.
/// </para>
/// </remarks>
public static class LotSizing
{
    /// <summary>
    /// The charge of shipping <paramref name="kg"/> and <paramref name="litres"/> in a week, in yen cents: the best number of
    /// boxes, the rest LCL, and the domestic charge.
    /// </summary>
    public static long WeekCost(Lane lane, long kg, long litres)
    {
        if (kg <= 0 && litres <= 0) return 0;
        (long boxCents, long baseCents, long tonCents) = Cents(lane);
        long domestic = (long)Math.Round(lane.Domestic * 100);
        long most = Math.Max(Ceiling(kg, lane.BoxKg), Ceiling(litres, lane.BoxLitres));
        long best = long.MaxValue;
        for (long n = 0; n <= most; n++)
        {
            long revenue = Math.Max(Math.Max(kg - n * lane.BoxKg, litres - n * lane.BoxLitres), 0);
            long cost = n * boxCents + (revenue > 0 ? baseCents + tonCents * revenue / 1000 : 0);
            best = Math.Min(best, cost);
        }
        return best + domestic;
    }

    /// <summary>Plans <paramref name="lines"/> over weeks 0 to <paramref name="horizon"/> − 1.</summary>
    /// <param name="workers">CP-SAT's workers; with 1 and a <paramref name="seed"/> it is deterministic.</param>
    public static LotPlan Solve(IReadOnlyList<CargoLine> lines, int horizon, Lane lane, Holding holding, double seconds = 10, int workers = 8, int seed = 0)
    {
        if (horizon < 1) throw new ArgumentOutOfRangeException(nameof(horizon), "A plan needs a week at least.");
        if (lines.Count == 0) return new(true, 0, 0, [], []);
        (long boxCents, long baseCents, long tonCents) = Cents(lane);

        long[] kg = [.. lines.Select(l => (long)Math.Round(l.Kg))];
        long[] litres = [.. lines.Select(l => (long)Math.Round(l.Litres))];
        long[] holdCents = [.. lines.Select(l => (long)Math.Round(holding.PerWeek(l.Litres, l.Value) * 100))];
        long totalKg = kg.Sum(), totalLitres = litres.Sum();
        long boxes = Math.Max(Ceiling(totalKg, lane.BoxKg), Ceiling(totalLitres, lane.BoxLitres));

        CpModel model = new();
        var leaves = new Dictionary<int, BoolVar>[lines.Count];
        LinearExprBuilder objective = LinearExpr.NewBuilder();
        for (int i = 0; i < lines.Count; i++)
        {
            (int first, int last) = Window(lines[i], horizon, holding);
            leaves[i] = [];
            for (int s = first; s <= last; s++)
            {
                BoolVar b = model.NewBoolVar($"l{i}w{s}");
                leaves[i][s] = b;
                objective.AddTerm(b, holdCents[i] * Math.Max(lines[i].LatestWeek - s, 0));
            }
            model.AddExactlyOne(leaves[i].Values);
        }

        IntVar[] boxVars = new IntVar[horizon];
        IntVar[] inBoxKg = new IntVar[horizon], inBoxLitres = new IntVar[horizon], revenue = new IntVar[horizon];
        for (int s = 0; s < horizon; s++)
        {
            LinearExprBuilder weekKg = LinearExpr.NewBuilder(), weekLitres = LinearExpr.NewBuilder();
            for (int i = 0; i < lines.Count; i++)
                if (leaves[i].TryGetValue(s, out BoolVar? b)) { weekKg.AddTerm(b, kg[i]); weekLitres.AddTerm(b, litres[i]); }

            boxVars[s] = model.NewIntVar(0, boxes, $"n{s}");
            inBoxKg[s] = model.NewIntVar(0, totalKg, $"bk{s}");
            inBoxLitres[s] = model.NewIntVar(0, totalLitres, $"bl{s}");
            revenue[s] = model.NewIntVar(0, Math.Max(totalKg, totalLitres), $"r{s}");
            BoolVar lcl = model.NewBoolVar($"z{s}");
            model.Add(inBoxKg[s] <= weekKg);
            model.Add(inBoxKg[s] <= lane.BoxKg * boxVars[s]);
            model.Add(inBoxLitres[s] <= weekLitres);
            model.Add(inBoxLitres[s] <= lane.BoxLitres * boxVars[s]);
            model.Add(revenue[s] >= weekKg - inBoxKg[s]);
            model.Add(revenue[s] >= weekLitres - inBoxLitres[s]);
            model.Add(revenue[s] == 0).OnlyEnforceIf(lcl.Not());
            BoolVar ships = model.NewBoolVar($"y{s}");
            for (int i = 0; i < lines.Count; i++)
                if (leaves[i].TryGetValue(s, out BoolVar? b)) model.AddImplication(b, ships);

            objective.AddTerm(boxVars[s], boxCents).AddTerm(lcl, baseCents).AddTerm(ships, (long)Math.Round(lane.Domestic * 100));
            // Cents a kilogram of revenue: a ton's over a thousand, the remainder spread as a ton's charge is.
            objective.AddTerm(revenue[s], tonCents / 1000);
        }
        model.Minimize(objective);

        CpSolver solver = new() { StringParameters = $"num_workers:{workers},random_seed:{seed},max_time_in_seconds:{seconds.ToString(System.Globalization.CultureInfo.InvariantCulture)}" };
        CpSolverStatus status = solver.Solve(model);
        if (status is not (CpSolverStatus.Optimal or CpSolverStatus.Feasible))
            throw new InvalidOperationException($"CP-SAT found no plan: {status}.");

        int[] weeks = [.. leaves.Select(l => l.First(x => solver.BooleanValue(x.Value)).Key)];
        List<ShipWeek> shipped = [];
        long freightCents = 0, holdingCents = 0;
        for (int i = 0; i < lines.Count; i++) holdingCents += holdCents[i] * Math.Max(lines[i].LatestWeek - weeks[i], 0);
        for (int s = 0; s < horizon; s++)
        {
            long k = Enumerable.Range(0, lines.Count).Where(i => weeks[i] == s).Sum(i => kg[i]);
            long l = Enumerable.Range(0, lines.Count).Where(i => weeks[i] == s).Sum(i => litres[i]);
            if (k == 0 && l == 0) continue;
            long cents = WeekCost(lane, k, l);
            (int n, long rev) = Split(lane, k, l);
            freightCents += cents;
            shipped.Add(new(s, n, k, l, rev, cents / 100.0));
        }
        return new(status == CpSolverStatus.Optimal, freightCents / 100.0, holdingCents / 100.0, weeks, [.. shipped]);
    }

    /// <summary>The weeks a line may leave in: not after its last (week 0 if that has passed), not more than the guard's weeks before it.</summary>
    public static (int First, int Last) Window(CargoLine line, int horizon, Holding holding)
    {
        int last = Math.Clamp(line.LatestWeek, 0, horizon - 1);
        return (Math.Clamp(line.LatestWeek - holding.MaxEarlyWeeks, 0, last), last);
    }

    /// <summary>The boxes and the LCL revenue kilograms of a week's best charge (<see cref="WeekCost"/>).</summary>
    public static (int Boxes, long Revenue) Split(Lane lane, long kg, long litres)
    {
        long cents = WeekCost(lane, kg, litres) - (kg <= 0 && litres <= 0 ? 0 : (long)Math.Round(lane.Domestic * 100));
        (long boxCents, long baseCents, long tonCents) = Cents(lane);
        for (long n = 0; ; n++)
        {
            long revenue = Math.Max(Math.Max(kg - n * lane.BoxKg, litres - n * lane.BoxLitres), 0);
            if (n * boxCents + (revenue > 0 ? baseCents + tonCents * revenue / 1000 : 0) == cents) return ((int)n, revenue);
        }
    }

    /// <summary>The lane's charges in yen cents; a ton's a whole number of cents a kilogram, so the model and the closed form agree.</summary>
    private static (long Box, long Base, long Ton) Cents(Lane lane) =>
        ((long)Math.Round(lane.BoxPrice * 100), (long)Math.Round(lane.LclBase * 100), (long)Math.Round(lane.LclPerTon / 10) * 1000);

    private static long Ceiling(long a, long b) => b <= 0 ? 0 : (a + b - 1) / b;
}
