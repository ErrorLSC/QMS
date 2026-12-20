using Google.OrTools.Sat;

namespace QMS.Core.Fcl;

/// <summary>
/// A sea lane from a vendor to the port: LCL charged <paramref name="LclBase"/> a shipment plus <paramref name="LclPerTon"/>
/// a revenue ton (the greater of tonnes and cubic metres, W/M), and a 20GP container at <paramref name="ContainerPrice"/> carrying up to
/// <paramref name="ContainerKg"/> kilograms and <paramref name="ContainerLitres"/> litres; and <paramref name="Domestic"/> a shipment for
/// customs clearance and delivery in Japan, containers and LCL of a week cleared together. Yen.
/// </summary>
public sealed record Lane(double LclBase, double LclPerTon, double ContainerPrice, long ContainerKg = 18_000, long ContainerLitres = 28_000, double Domestic = 0);

/// <summary>
/// What holding a line a week before it is needed costs: rented storage a cubic metre a week, capital a year on its value
/// (yen), and the most weeks a line may come early (the ageing guard: stock is written down after a year).
/// </summary>
public sealed record Holding(double StoragePerM3Week = 300, double CapitalPerYear = 0.05, int MaxEarlyWeeks = 52)
{
    /// <summary>Yen a week early for a line of <paramref name="litres"/> and <paramref name="value"/>.</summary>
    public double PerWeek(double litres, double value) => StoragePerM3Week * litres / 1000 + CapitalPerYear * value / 52;
}

/// <summary>
/// A line to ship: its gross kilograms, litres and value, the last week (from 0) it can leave and still arrive in time, and
/// the first it can leave at all (<paramref name="EarliestWeek"/>: when it is ready). <paramref name="Ordered"/>: goods
/// bought already, which leave when ready unless they wait to share a shipment, at the cost of holding each week waited;
/// goods still to be ordered cost it each week they come before their last.
/// </summary>
public sealed record CargoLine(string Id, double Kg, double Litres, double Value, int LatestWeek, int EarliestWeek = 0, bool Ordered = false);

/// <summary>What leaves in a week: the containers, the kilograms in them, the LCL revenue tons (in kg) and the freight.</summary>
public sealed record ShipWeek(int Week, int Containers, long Kg, long Litres, long LclRevenueKg, double Freight);

/// <summary>
/// A plan for a lane: the week each line leaves (as the lines were given), the weeks' shipments, the freight and the
/// holding; <paramref name="Optimal"/> if the solver proved it best.
/// </summary>
public sealed record LotPlan(bool Optimal, double Freight, double Holding, int[] LineWeeks, ShipWeek[] Weeks)
{
    public double Cost => Freight + Holding;
}

/// <summary>
/// Which week each line of a lane leaves in, and by LCL or in containers: the least freight and holding, every line in time.
/// </summary>
/// <remarks>
/// <para>
/// A line leaves whole in one week, no later than its last week and no earlier than the ageing guard allows; a line already
/// late leaves in week 0. Each week the lines leaving fill some containers, and what the containers do not hold goes LCL, charged by
/// revenue ton. A line can come early to fill a container, and pays holding for each week early. The model is CP-SAT's: kilograms,
/// litres and yen cents as integers.
/// </para>
/// <para>
/// In a week the containers take kilograms and litres apart, as if the cargo split at will between container and LCL: for heavy goods, which are
/// weight-bound, it is the weight that decides. <see cref="WeekCost"/> is the same charge in closed form.
/// </para>
/// </remarks>
public static class LotSizing
{
    /// <summary>
    /// The charge of shipping <paramref name="kg"/> and <paramref name="litres"/> in a week, in yen cents: the best number of
    /// containers, the rest LCL, and the domestic charge.
    /// </summary>
    public static long WeekCost(Lane lane, long kg, long litres)
    {
        if (kg <= 0 && litres <= 0) return 0;
        (long containerCents, long baseCents, long tonCents) = Cents(lane);
        long domestic = (long)Math.Round(lane.Domestic * 100);
        long most = Math.Max(Ceiling(kg, lane.ContainerKg), Ceiling(litres, lane.ContainerLitres));
        long best = long.MaxValue;
        for (long n = 0; n <= most; n++)
        {
            long revenue = Math.Max(Math.Max(kg - n * lane.ContainerKg, litres - n * lane.ContainerLitres), 0);
            long cost = n * containerCents + (revenue > 0 ? baseCents + tonCents * revenue / 1000 : 0);
            best = Math.Min(best, cost);
        }
        return best + domestic;
    }

    /// <summary>Plans <paramref name="lines"/> over weeks 0 to <paramref name="horizon"/> − 1, a choice for each line.</summary>
    /// <param name="workers">CP-SAT's workers; with 1 and a <paramref name="seed"/> it is deterministic.</param>
    /// <param name="hint">A week for each line to start the search from, such as last week's plan a week on.</param>
    public static LotPlan Solve(
        IReadOnlyList<CargoLine> lines, int horizon, Lane lane, Holding holding, double seconds = 10, int workers = 8, int seed = 0,
        IReadOnlyList<int>? hint = null)
    {
        if (horizon < 1) throw new ArgumentOutOfRangeException(nameof(horizon), "A plan needs a week at least.");
        if (lines.Count == 0) return new(true, 0, 0, [], []);

        long[] kg = [.. lines.Select(l => (long)Math.Round(l.Kg))];
        long[] litres = [.. lines.Select(l => (long)Math.Round(l.Litres))];
        long[] holdCents = HoldCents(lines, holding);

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
                objective.AddTerm(b, holdCents[i] * HeldWeeks(lines[i], s, horizon, holding));
                if (hint != null) model.AddHint(b, Math.Clamp(hint[i], first, last) == s);
            }
            model.AddExactlyOne(leaves[i].Values);
        }

        Bounds bounds = new(kg.Sum(), litres.Sum(), 1);
        for (int s = 0; s < horizon; s++)
        {
            LinearExprBuilder weekKg = LinearExpr.NewBuilder(), weekLitres = LinearExpr.NewBuilder();
            BoolVar ships = model.NewBoolVar($"y{s}");
            for (int i = 0; i < lines.Count; i++)
                if (leaves[i].TryGetValue(s, out BoolVar? b))
                {
                    weekKg.AddTerm(b, kg[i]);
                    weekLitres.AddTerm(b, litres[i]);
                    model.AddImplication(b, ships);
                }
            Charge(model, objective, lane, bounds, s, weekKg, weekLitres, ships);
        }
        model.Minimize(objective);

        (CpSolver solver, CpSolverStatus status) = Run(model, seconds, workers, seed);
        int[] weeks = [.. leaves.Select(l => l.First(x => solver.BooleanValue(x.Value)).Key)];
        return Plan(lines, weeks, horizon, lane, holding, status == CpSolverStatus.Optimal);
    }

    /// <summary>
    /// Plans <paramref name="lines"/> as <see cref="Solve"/> does, but by the kilograms of each due week that leave in each
    /// week rather than line by line: a model of a few dozen variables whatever the lines, then dealt back to whole lines.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Lines due the same week differ only in what they cost to hold a week a kilogram; the cheapest to hold go earliest.
    /// So the holding of a due week is, for each week early, a convex piecewise-linear function of the kilograms that left
    /// that early or earlier: the sum of the cheapest lines' holding up to them. The litres of a due week go with its
    /// kilograms at its mean litres a kilogram (heavy goods are weight-bound).
    /// </para>
    /// <para>
    /// The kilograms of each week are then dealt to whole lines, the cheapest to hold first into the earliest week, a line
    /// to the week its middle kilogram falls in; the plan is costed again line by line. Optimal means the kilograms' model
    /// was solved to optimality, not that the lines' plan is <see cref="Solve"/>'s.
    /// </para>
    /// <para>
    /// Lines ready in different weeks are told apart (a due week's kilograms are dealt only among weeks all its lines can
    /// leave in); those ordered already (<see cref="CargoLine.Ordered"/>) are few and leave each by a choice of its own.
    /// </para>
    /// </remarks>
    public static LotPlan SolveByDue(
        IReadOnlyList<CargoLine> lines, int horizon, Lane lane, Holding holding, double seconds = 10, int workers = 8, int seed = 0,
        IReadOnlyList<int>? hint = null)
    {
        if (horizon < 1) throw new ArgumentOutOfRangeException(nameof(horizon), "A plan needs a week at least.");
        if (lines.Count == 0) return new(true, 0, 0, [], []);

        long[] kg = [.. lines.Select(l => Math.Max((long)Math.Round(l.Kg), 1))];
        long[] holdCents = HoldCents(lines, holding);
        (int First, int Last)[] window = [.. lines.Select(l => Window(l, horizon, holding))];

        // Each due week's lines ready the same week, the cheapest to hold a kilogram first.
        var groups = Enumerable.Range(0, lines.Count).Where(i => !lines[i].Ordered).GroupBy(i => window[i])
            .ToDictionary(g => g.Key, g => g.OrderBy(i => (double)holdCents[i] / kg[i]).ThenBy(i => i).ToArray());

        CpModel model = new();
        LinearExprBuilder objective = LinearExpr.NewBuilder();
        var leave = new Dictionary<((int First, int Last) Group, int Week), IntVar>();
        var weekKg = Enumerable.Range(0, horizon).Select(_ => LinearExpr.NewBuilder()).ToArray();
        var weekLitres = Enumerable.Range(0, horizon).Select(_ => LinearExpr.NewBuilder()).ToArray();
        BoolVar[] ships = [.. Enumerable.Range(0, horizon).Select(s => model.NewBoolVar($"y{s}"))];
        var alone = new Dictionary<int, Dictionary<int, BoolVar>>();
        for (int i = 0; i < lines.Count; i++)
        {
            if (!lines[i].Ordered) continue;
            alone[i] = [];
            for (int s = window[i].First; s <= window[i].Last; s++)
            {
                BoolVar b = model.NewBoolVar($"o{i}w{s}");
                alone[i][s] = b;
                weekKg[s].AddTerm(b, kg[i]);
                weekLitres[s].AddTerm(b, (long)Math.Round(lines[i].Litres * 1000));
                model.AddImplication(b, ships[s]);
                objective.AddTerm(b, holdCents[i] * HeldWeeks(lines[i], s, horizon, holding));
                if (hint != null) model.AddHint(b, Math.Clamp(hint[i], window[i].First, window[i].Last) == s);
            }
            model.AddExactlyOne(alone[i].Values);
        }
        foreach (var (group, members) in groups)
        {
            (int first, int t) = group;
            long total = members.Sum(i => kg[i]);
            long milliLitres = (long)Math.Round(members.Sum(i => lines[i].Litres) * 1000.0 / total);

            for (int s = first; s <= t; s++)
            {
                IntVar x = model.NewIntVar(0, total, $"x{first}_{t}w{s}");
                leave[(group, s)] = x;
                weekKg[s].Add(x);
                weekLitres[s].AddTerm(x, milliLitres);
                model.Add(x <= total * ships[s]);
            }
            model.Add(LinearExpr.Sum(Enumerable.Range(first, t - first + 1).Select(s => leave[(group, s)])) == total);

            // The cumulative holding of the cheapest kilograms, at each line's end: a convex curve through (0, 0).
            long[] atKg = new long[members.Length + 1], atCents = new long[members.Length + 1];
            for (int j = 0; j < members.Length; j++) { atKg[j + 1] = atKg[j] + kg[members[j]]; atCents[j + 1] = atCents[j] + holdCents[members[j]]; }
            for (int d = 1; d <= t - first; d++)
            {
                // The kilograms that left d weeks early or more, and their holding for that week.
                LinearExpr early = LinearExpr.Sum(Enumerable.Range(first, t - d - first + 1).Select(s => leave[(group, s)]));
                IntVar held = model.NewIntVar(0, atCents[^1], $"h{first}_{t}d{d}");
                for (int j = 0; j < members.Length; j++)
                {
                    long width = atKg[j + 1] - atKg[j], rise = atCents[j + 1] - atCents[j];
                    // width · held ≥ width · atCents[j] + rise · (early − atKg[j])
                    model.Add(width * held >= width * atCents[j] + rise * (early - atKg[j]));
                }
                objective.Add(held);
            }
            if (hint != null)
                for (int s = first; s <= t; s++)
                    model.AddHint(leave[(group, s)], members.Where(i => Math.Clamp(hint[i], first, t) == s).Sum(i => kg[i]));
        }

        Bounds bounds = new(kg.Sum(), (long)Math.Ceiling(lines.Sum(l => l.Litres) * 1000) + kg.Sum(), 1000);
        for (int s = 0; s < horizon; s++) Charge(model, objective, lane, bounds, s, weekKg[s], weekLitres[s], ships[s]);
        model.Minimize(objective);

        (CpSolver solver, CpSolverStatus status) = Run(model, seconds, workers, seed);

        // Deal the kilograms out: the cheapest to hold first, into the earliest week, by each line's middle kilogram.
        int[] weeks = new int[lines.Count];
        foreach (var (i, choice) in alone) weeks[i] = choice.First(x => solver.BooleanValue(x.Value)).Key;
        foreach (var (group, members) in groups)
        {
            (int first, int t) = group;
            long[] upTo = new long[t - first + 1];
            long sum = 0;
            for (int s = first; s <= t; s++) upTo[s - first] = sum += solver.Value(leave[(group, s)]);
            long at = 0;
            foreach (int i in members)
            {
                double middle = at + kg[i] / 2.0;
                int s = first;
                while (s < t && middle > upTo[s - first]) s++;
                weeks[i] = s;
                at += kg[i];
            }
        }
        return Plan(lines, weeks, horizon, lane, holding, status == CpSolverStatus.Optimal);
    }

    /// <summary>The upper bounds of a week's variables: kilograms, litres (in <paramref name="LitreScale"/>ths of a litre).</summary>
    private sealed record Bounds(long Kg, long Litres, long LitreScale);

    /// <summary>A week's charge: the containers, the LCL by revenue ton (W/M), its base if any, and the domestic charge if it ships.</summary>
    private static void Charge(CpModel model, LinearExprBuilder objective, Lane lane, Bounds bounds, int s, LinearExpr kg, LinearExpr litres, BoolVar ships)
    {
        (long containerCents, long baseCents, long tonCents) = Cents(lane);
        long most = Math.Max(Ceiling(bounds.Kg, lane.ContainerKg), Ceiling(bounds.Litres, lane.ContainerLitres * bounds.LitreScale));
        IntVar containers = model.NewIntVar(0, most, $"n{s}");
        IntVar inContainerKg = model.NewIntVar(0, bounds.Kg, $"bk{s}");
        IntVar inContainerLitres = model.NewIntVar(0, bounds.Litres, $"bl{s}");
        IntVar revenue = model.NewIntVar(0, Math.Max(bounds.Kg, bounds.Litres / bounds.LitreScale + 1), $"r{s}");
        BoolVar lcl = model.NewBoolVar($"z{s}");
        model.Add(inContainerKg <= kg);
        model.Add(inContainerKg <= lane.ContainerKg * containers);
        model.Add(inContainerLitres <= litres);
        model.Add(inContainerLitres <= lane.ContainerLitres * bounds.LitreScale * containers);
        model.Add(revenue >= kg - inContainerKg);
        model.Add(bounds.LitreScale * revenue >= litres - inContainerLitres);
        model.Add(revenue == 0).OnlyEnforceIf(lcl.Not());
        objective.AddTerm(containers, containerCents).AddTerm(lcl, baseCents).AddTerm(ships, (long)Math.Round(lane.Domestic * 100));
        // Cents a kilogram of revenue: a ton's over a thousand, the remainder spread as a ton's charge is.
        objective.AddTerm(revenue, tonCents / 1000);
    }

    private static (CpSolver, CpSolverStatus) Run(CpModel model, double seconds, int workers, int seed)
    {
        CpSolver solver = new()
        {
            StringParameters = $"num_workers:{workers},random_seed:{seed},max_time_in_seconds:{seconds.ToString(System.Globalization.CultureInfo.InvariantCulture)}",
        };
        CpSolverStatus status = solver.Solve(model);
        if (status is not (CpSolverStatus.Optimal or CpSolverStatus.Feasible))
            throw new InvalidOperationException($"CP-SAT found no plan: {status}.");
        return (solver, status);
    }

    private static long[] HoldCents(IReadOnlyList<CargoLine> lines, Holding holding) =>
        [.. lines.Select(l => (long)Math.Round(holding.PerWeek(l.Litres, l.Value) * 100))];

    /// <summary>The plan of lines leaving in <paramref name="weeks"/>, costed line by line.</summary>
    public static LotPlan Plan(IReadOnlyList<CargoLine> lines, int[] weeks, int horizon, Lane lane, Holding holding, bool optimal)
    {
        long[] kg = [.. lines.Select(l => (long)Math.Round(l.Kg))];
        long[] litres = [.. lines.Select(l => (long)Math.Round(l.Litres))];
        long[] holdCents = HoldCents(lines, holding);
        List<ShipWeek> shipped = [];
        long freightCents = 0, holdingCents = 0;
        for (int i = 0; i < lines.Count; i++) holdingCents += holdCents[i] * HeldWeeks(lines[i], weeks[i], horizon, holding);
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
        return new(optimal, freightCents / 100.0, holdingCents / 100.0, weeks, [.. shipped]);
    }

    /// <summary>The weeks a line pays holding for when it leaves in <paramref name="week"/>: those it waits once ready where it is ordered already, else those it comes early.</summary>
    private static int HeldWeeks(CargoLine line, int week, int horizon, Holding holding) =>
        line.Ordered ? week - Window(line, horizon, holding).First : Math.Max(line.LatestWeek - week, 0);

    /// <summary>
    /// The weeks a line may leave in: not after its last (week 0 if that has passed), not more than the guard's weeks before
    /// it, not before it is ready; one ready only after its last leaves as soon as it is ready.
    /// </summary>
    public static (int First, int Last) Window(CargoLine line, int horizon, Holding holding)
    {
        int ready = Math.Clamp(line.EarliestWeek, 0, horizon - 1);
        int last = Math.Clamp(line.LatestWeek, ready, horizon - 1);
        return (Math.Clamp(line.Ordered ? ready : Math.Max(line.LatestWeek - holding.MaxEarlyWeeks, ready), 0, last), last);
    }

    /// <summary>The containers and the LCL revenue kilograms of a week's best charge (<see cref="WeekCost"/>).</summary>
    public static (int Containers, long Revenue) Split(Lane lane, long kg, long litres)
    {
        long cents = WeekCost(lane, kg, litres) - (kg <= 0 && litres <= 0 ? 0 : (long)Math.Round(lane.Domestic * 100));
        (long containerCents, long baseCents, long tonCents) = Cents(lane);
        for (long n = 0; ; n++)
        {
            long revenue = Math.Max(Math.Max(kg - n * lane.ContainerKg, litres - n * lane.ContainerLitres), 0);
            if (n * containerCents + (revenue > 0 ? baseCents + tonCents * revenue / 1000 : 0) == cents) return ((int)n, revenue);
        }
    }

    /// <summary>The lane's charges in yen cents; a ton's a whole number of cents a kilogram, so the model and the closed form agree.</summary>
    private static (long Container, long Base, long Ton) Cents(Lane lane) =>
        ((long)Math.Round(lane.ContainerPrice * 100), (long)Math.Round(lane.LclBase * 100), (long)Math.Round(lane.LclPerTon / 10) * 1000);

    private static long Ceiling(long a, long b) => b <= 0 ? 0 : (a + b - 1) / b;
}
