using Google.OrTools.Sat;
using QMS.Core.Fcl;

namespace QMS.Core.Network;

/// <summary>A truck to charter: what it carries, how long its bed is in metres, and the yen a trip costs, full or not.</summary>
public sealed record TruckType(string Name, double Kg, double Litres, double LengthM, double Price)
{
    /// <summary>The common Japanese sizes, in round figures; the prices are nobody's tariff. The freight tariffs' trucks take their place, else the settings' ([[network.trucks]]).</summary>
    public static readonly IReadOnlyList<TruckType> Common =
        [new("2 t", 2_000, 10_000, 3.1, 35_000), new("4 t", 4_000, 30_000, 6.2, 50_000), new("10 t", 10_000, 55_000, 9.6, 80_000)];
}

/// <summary>
/// A line to send: its kilograms, litres and value, the last week it can leave in, and which of the lanes it comes by
/// (<paramref name="Source"/>). <paramref name="Long"/> goods go by truck only, one with a bed of <paramref name="LengthM"/>
/// metres; where that is not known, the longest there is. It leaves no sooner than <paramref name="EarliestWeek"/>: a line
/// settled for a week has it its due week too.
/// </summary>
public sealed record TruckCargo(double Kg, double Litres, double Value, int DueWeek, int Source = 0, bool Long = false, double? LengthM = null, int EarliestWeek = 0);

/// <summary>What a parcel from a lane costs: <paramref name="Base"/> a week it sends any, and <paramref name="PerTon"/> a revenue ton (tonnes or cubic metres, the greater). Yen.</summary>
public sealed record ParcelRate(double Base, double PerTon);

/// <summary>What a warehouse is sent in a week: the trucks, and the kilograms, litres and freight, parcels with them.</summary>
public sealed record TruckWeek(int Week, IReadOnlyList<TruckType> Trucks, double Kg, double Litres, double Freight);

/// <summary>The week each line leaves in and whether a truck takes it, as the lines were given, and the weeks.</summary>
/// <remarks><paramref name="Work"/>: the solver's deterministic time, in its own seconds, the same on any machine however busy.</remarks>
public sealed record TruckPlan(bool Optimal, double Freight, double Holding, IReadOnlyList<(int Week, bool OnTruck)> Lines, IReadOnlyList<TruckWeek> Weeks, double Work = 0);

/// <summary>
/// Which week each line to a warehouse leaves in, by which trucks or by parcel: the least freight and holding, every line
/// in time.
/// </summary>
/// <remarks>
/// <para>
/// Long goods need a truck whose bed takes them, however few they are; a truck costs the same full or not, so other goods
/// ride along for nothing up to its kilograms and litres, and leave a little early for it where that saves their parcels.
/// Without long goods a truck still goes where it is cheaper than the parcels.
/// </para>
/// <para>
/// Goods too long for the shorter trucks must fit the longer ones together, at each length; which truck takes what is
/// the loader's. Kilograms and litres are sums, not a drawing of the load. Goods longer than every bed are counted to the
/// longest: whether they may stand out behind is for who charters it.
/// </para>
/// <para>CP-SAT's model, a choice for each line (a branch has a few hundred); the sailings' is by kilograms (<see cref="LotSizing"/>).</para>
/// </remarks>
public static class TruckPlans
{
    // Grams and millilitres, and a hundred-thousandth of a yen: a parcel's charge a gram is then a whole number.
    private const int Small = 1_000;
    private const double Yen = 100_000;

    /// <summary>
    /// The work a plan may take: on the mock's branch, some 400 lines, it finds the least cost (proved or not) in some 17 s of
    /// a machine at rest; 30 come within 0.05 %.
    /// </summary>
    public const double Work = 60;

    public const double SafetySeconds = 300;

    /// <param name="work">The most the solver works, in its deterministic seconds (<see cref="TruckPlan.Work"/>).</param>
    /// <param name="seconds">A stop for a machine far slower than meant: where it is reached, the plan depends on the machine after all.</param>
    /// <param name="lanes">What parcels cost from each lane to the warehouse (<see cref="TruckCargo.Source"/>): each sends parcels of its own, and all load the same trucks.</param>
    public static TruckPlan Solve(
        IReadOnlyList<TruckCargo> lines, int horizon, IReadOnlyList<ParcelRate> lanes, IReadOnlyList<TruckType> fleet, Holding holding, double work = Work, int workers = 8, int seed = 0, double seconds = SafetySeconds)
    {
        if (horizon < 1) throw new ArgumentOutOfRangeException(nameof(horizon), "A plan needs a week at least.");
        if (fleet.Count == 0) throw new ArgumentException("No trucks to charter.", nameof(fleet));
        if (lines.Count == 0) return new(true, 0, 0, [], []);

        double[] beds = [.. fleet.Select(t => t.LengthM).Distinct().Order()];
        // The first bed long enough: 0 for goods of no length to mind.
        int Bed(TruckCargo l) => !l.Long ? 0 : l.LengthM is double m && Array.FindIndex(beds, b => b >= m) is >= 0 and int at ? at : beds.Length - 1;
        int[] bed = [.. lines.Select(Bed)];
        long[] grams = [.. lines.Select(l => (long)Math.Round(l.Kg * Small))], millilitres = [.. lines.Select(l => (long)Math.Round(l.Litres * Small))];
        // A week early costs something even of goods worth nothing: without a reason they leave when due.
        long[] hold = [.. lines.Select(l => (long)Math.Round(holding.PerWeek(l.Litres, l.Value) * Yen) + 1)];

        CpModel model = new();
        LinearExprBuilder cost = LinearExpr.NewBuilder();
        var leaves = new Dictionary<int, (BoolVar Truck, BoolVar? Parcel)>[lines.Count];
        for (int i = 0; i < lines.Count; i++)
        {
            int last = Math.Clamp(lines[i].DueWeek, 0, horizon - 1);
            leaves[i] = [];
            for (int s = Math.Max(Math.Max(last - holding.MaxEarlyWeeks, 0), Math.Min(lines[i].EarliestWeek, last)); s <= last; s++)
            {
                leaves[i][s] = (model.NewBoolVar($"t{i}w{s}"), lines[i].Long ? null : model.NewBoolVar($"p{i}w{s}"));
                foreach (BoolVar? way in new BoolVar?[] { leaves[i][s].Truck, leaves[i][s].Parcel })
                    if (way is not null) cost.AddTerm(way, hold[i] * (last - s));
            }
            model.AddExactlyOne(leaves[i].Values.SelectMany(w => w.Parcel is null ? new[] { w.Truck } : [w.Truck, w.Parcel]));
        }

        var trucks = new IntVar[horizon][];
        for (int s = 0; s < horizon; s++)
        {
            int[] here = [.. Enumerable.Range(0, lines.Count).Where(i => leaves[i].ContainsKey(s))];
            trucks[s] = [.. fleet.Select((t, k) => model.NewIntVar(0, 1 + here.Sum(i => grams[i]) / (long)(t.Kg * Small) + here.Sum(i => millilitres[i]) / (long)(t.Litres * Small), $"n{k}w{s}"))];
            for (int k = 0; k < fleet.Count; k++) cost.AddTerm(trucks[s][k], (long)Math.Round(fleet[k].Price * Yen));
            for (int b = 0; b < beds.Length; b++)
            {
                int[] longer = [.. here.Where(i => bed[i] >= b)], able = [.. Enumerable.Range(0, fleet.Count).Where(k => fleet[k].LengthM >= beds[b])];
                if (longer.Length == 0) continue;
                BoolVar[] on = [.. longer.Select(i => leaves[i][s].Truck)];
                model.Add(LinearExpr.WeightedSum(on, longer.Select(i => grams[i])) <= LinearExpr.WeightedSum(able.Select(k => trucks[s][k]), able.Select(k => (long)(fleet[k].Kg * Small))));
                model.Add(LinearExpr.WeightedSum(on, longer.Select(i => millilitres[i])) <= LinearExpr.WeightedSum(able.Select(k => trucks[s][k]), able.Select(k => (long)(fleet[k].Litres * Small))));
                // One whose weight nobody knows needs a truck too.
                BoolVar goes = model.NewBoolVar($"g{b}w{s}");
                model.Add(goes <= LinearExpr.Sum(able.Select(k => trucks[s][k])));
                foreach (BoolVar line in on) model.AddImplication(line, goes);
            }
            for (int from = 0; from < lanes.Count; from++)
            {
                int[] parcels = [.. here.Where(i => lines[i].Source == from && !lines[i].Long)];
                if (parcels.Length == 0) continue;
                BoolVar[] by = [.. parcels.Select(i => leaves[i][s].Parcel!)];
                BoolVar any = model.NewBoolVar($"z{from}w{s}");
                foreach (BoolVar line in by) model.AddImplication(line, any);
                IntVar revenue = model.NewIntVar(0, Math.Max(parcels.Sum(i => grams[i]), parcels.Sum(i => millilitres[i])), $"r{from}w{s}");
                model.Add(revenue >= LinearExpr.WeightedSum(by, parcels.Select(i => grams[i])));
                model.Add(revenue >= LinearExpr.WeightedSum(by, parcels.Select(i => millilitres[i])));
                cost.AddTerm(any, (long)Math.Round(lanes[from].Base * Yen)).AddTerm(revenue, (long)Math.Round(lanes[from].PerTon * Yen / 1_000_000));
            }
        }
        model.Minimize(cost);

        // A limit of work, not of time, and the workers' search interleaved: the same lines give the same plan on any machine, however busy.
        CpSolver solver = new()
        {
            StringParameters = FormattableString.Invariant($"num_workers:{workers},random_seed:{seed},interleave_search:true,max_deterministic_time:{work},max_time_in_seconds:{seconds}"),
        };
        CpSolverStatus status = solver.Solve(model);
        if (status is not (CpSolverStatus.Optimal or CpSolverStatus.Feasible)) throw new InvalidOperationException($"CP-SAT found no plan for the trucks: {status}.");

        (int Week, bool OnTruck)[] sent = [.. leaves.Select(l => l.Where(w => solver.BooleanValue(w.Value.Truck) || w.Value.Parcel is not null && solver.BooleanValue(w.Value.Parcel)).Select(w => (w.Key, solver.BooleanValue(w.Value.Truck))).Single())];
        List<TruckWeek> weeks = [];
        for (int s = 0; s < horizon; s++)
        {
            int[] here = [.. Enumerable.Range(0, lines.Count).Where(i => sent[i].Week == s)];
            if (here.Length == 0) continue;
            TruckType[] going = [.. fleet.SelectMany((t, k) => Enumerable.Repeat(t, (int)solver.Value(trucks[s][k])))];
            double parcels = here.Where(i => !sent[i].OnTruck).GroupBy(i => lines[i].Source)
                .Sum(g => lanes[g.Key].Base + lanes[g.Key].PerTon * Math.Max(g.Sum(i => lines[i].Kg), g.Sum(i => lines[i].Litres)) / 1000);
            weeks.Add(new(s, going, here.Sum(i => lines[i].Kg), here.Sum(i => lines[i].Litres), going.Sum(t => t.Price) + parcels));
        }
        double held = lines.Select((l, i) => holding.PerWeek(l.Litres, l.Value) * (Math.Clamp(l.DueWeek, 0, horizon - 1) - sent[i].Week)).Sum();
        return new(status == CpSolverStatus.Optimal, weeks.Sum(w => w.Freight), held, sent, weeks, solver.Response?.DeterministicTime ?? 0);
    }
}
