using Polars.CSharp.Linq;
using QMS.Core.Fcl;

namespace QMS.Tests;

public sealed class LotSizingTests
{
    // LCL: 12,000 a shipment and 40,000 a revenue ton. A box costs what 7.5 t do by LCL.
    private static readonly Lane Lane = new(12_000, 40_000, 12_000 + 40_000 * 7.5);

    /// <summary>
    /// The least cost of shipping <paramref name="demand"/> (units due each week) in whole units, by dynamic programming over
    /// the units shipped so far: holding is the units shipped and not yet due at the end of each week, at <paramref name="holdCents"/>
    /// a unit-week; a unit due in week t may leave from week t − <paramref name="maxEarly"/>. Yen cents.
    /// </summary>
    private static long Exact(Lane lane, int[] demand, long unitKg, long unitLitres, long holdCents, int maxEarly)
    {
        int weeks = demand.Length, total = demand.Sum();
        int Due(int s) => demand.Take(Math.Min(s + 1, weeks)).Sum();
        long[] best = [.. Enumerable.Range(0, total + 1).Select(c => c == 0 ? 0 : long.MaxValue)];
        for (int s = 0; s < weeks; s++)
        {
            long[] next = [.. Enumerable.Repeat(long.MaxValue, total + 1)];
            int least = Due(s), most = Due(s + maxEarly);
            for (int before = 0; before <= total; before++)
            {
                if (best[before] == long.MaxValue) continue;
                for (int after = Math.Max(before, least); after <= most; after++)
                {
                    long cost = best[before] + LotSizing.WeekCost(lane, (after - before) * unitKg, (after - before) * unitLitres) + holdCents * (after - least);
                    next[after] = Math.Min(next[after], cost);
                }
            }
            best = next;
        }
        return best[total];
    }

    private static List<CargoLine> Units(int[] demand, double kg, double litres, double value) =>
        [.. demand.SelectMany((n, week) => Enumerable.Range(0, n).Select(u => new CargoLine($"{week}.{u}", kg, litres, value, week)))];

    [Theory]
    [InlineData(1, 2, 52, 0)]
    [InlineData(2, 50, 52, 0)]
    [InlineData(3, 2, 2, 0)]
    [InlineData(4, 400, 52, 0)]
    [InlineData(5, 2, 1, 0)]
    [InlineData(6, 50, 52, 35_000)]
    [InlineData(7, 400, 3, 35_000)]
    public void CP_SAT_finds_the_least_cost_the_exact_DP_finds(int seed, double valuePerKg, int maxEarly, double domestic)
    {
        Lane lane = Lane with { Domestic = domestic };
        Random random = new(seed);
        int[] demand = [.. Enumerable.Range(0, 8).Select(_ => random.Next(0, 7))];
        // A unit: a tonne of RDT, 500 litres.
        Holding holding = new(MaxEarlyWeeks: maxEarly);
        List<CargoLine> lines = Units(demand, 1000, 500, 1000 * valuePerKg);
        long holdCents = (long)Math.Round(holding.PerWeek(500, 1000 * valuePerKg) * 100);

        LotPlan plan = LotSizing.Solve(lines, demand.Length, lane, holding, workers: 1, seed: 1);

        Assert.True(plan.Optimal);
        Assert.Equal(Exact(lane, demand, 1000, 500, holdCents, maxEarly), (long)Math.Round(plan.Cost * 100));
        Assert.All(lines.Zip(plan.LineWeeks), x => Assert.InRange(x.Second, Math.Max(x.First.LatestWeek - maxEarly, 0), x.First.LatestWeek));
    }

    private static List<CargoLine> Mixed(int perWeek, int seed)
    {
        Random random = new(seed);
        return
        [
            .. Enumerable.Range(0, 8).SelectMany(w => Enumerable.Range(0, perWeek).Select(i =>
            {
                double kg = Math.Exp(random.NextDouble() * Math.Log(400)) + 5;
                return new CargoLine($"{w}.{i}", kg, kg / 2, kg * (100 + random.Next(2000)), w);
            })),
        ];
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public void By_due_week_the_plan_costs_within_a_percent_of_the_line_by_line_optimum(int seed)
    {
        Lane lane = new(17_201, 37_480, 167_048, Domestic: 35_000);
        List<CargoLine> lines = Mixed(20, seed);

        LotPlan exact = LotSizing.Solve(lines, 8, lane, new(), workers: 1, seed: 1);
        LotPlan byDue = LotSizing.SolveByDue(lines, 8, lane, new(), workers: 1, seed: 1);

        Assert.True(exact.Optimal && byDue.Optimal);
        Assert.InRange(byDue.Cost, exact.Cost - 0.01, exact.Cost * 1.01);
        Assert.All(lines.Zip(byDue.LineWeeks), x => Assert.InRange(x.Second, 0, x.First.LatestWeek));
        // Costed line by line: its weeks' freight and holding are the plan's.
        Assert.Equal(LotSizing.Plan(lines, byDue.LineWeeks, 8, lane, new(), true).Cost, byDue.Cost, 6);
    }

    [Fact]
    public void By_due_week_whole_units_come_to_the_exact_optimum()
    {
        Random random = new(4);
        int[] demand = [.. Enumerable.Range(0, 8).Select(_ => random.Next(0, 7))];
        List<CargoLine> lines = Units(demand, 1000, 500, 1000 * 2);
        long holdCents = (long)Math.Round(new Holding().PerWeek(500, 2000) * 100);

        LotPlan byDue = LotSizing.SolveByDue(lines, 8, Lane, new(), workers: 1, seed: 1);

        Assert.Equal(Exact(Lane, demand, 1000, 500, holdCents, 52), (long)Math.Round(byDue.Cost * 100));
    }

    [Fact]
    public void A_hint_does_not_change_the_optimum()
    {
        Lane lane = new(17_201, 37_480, 167_048, Domestic: 35_000);
        List<CargoLine> lines = Mixed(10, 5);

        LotPlan plain = LotSizing.Solve(lines, 8, lane, new(), workers: 1, seed: 1);
        LotPlan hinted = LotSizing.Solve(lines, 8, lane, new(), workers: 1, seed: 1, hint: [.. lines.Select(l => l.LatestWeek)]);
        LotPlan byDue = LotSizing.SolveByDue(lines, 8, lane, new(), workers: 1, seed: 1, hint: plain.LineWeeks);

        Assert.Equal(plain.Cost, hinted.Cost, 6);
        Assert.True(byDue.Optimal);
    }

    [Fact]
    public void A_week_charges_the_best_number_of_boxes_and_LCL_for_the_rest()
    {
        // 18 t fill a box. 20 t: a box and 2 t LCL (12,000 + 80,000) beat two boxes. 7.5 t: the box ties LCL.
        Assert.Equal(31_200_000, LotSizing.WeekCost(Lane, 18_000, 9_000));
        Assert.Equal(31_200_000 + 9_200_000, LotSizing.WeekCost(Lane, 20_000, 10_000));
        Assert.Equal(31_200_000, LotSizing.WeekCost(Lane, 7_500, 3_000));
        Assert.Equal(1_200_000 + 4_000_000, LotSizing.WeekCost(Lane, 1_000, 500));
        // Bulky: 10 t in 40 m³ go by W/M as 40 revenue tons, or two boxes by volume.
        Assert.Equal(2 * 31_200_000, LotSizing.WeekCost(Lane, 10_000, 40_000));
        Assert.Equal(0, LotSizing.WeekCost(Lane, 0, 0));
        // The domestic charge once a week, however it ships.
        Assert.Equal(31_200_000 + 9_200_000 + 3_500_000, LotSizing.WeekCost(Lane with { Domestic = 35_000 }, 20_000, 10_000));
        Assert.Equal((1, 2_000L), LotSizing.Split(Lane with { Domestic = 35_000 }, 20_000, 10_000));
    }

    [Fact]
    public void Small_weeks_wait_for_each_other_to_fill_a_box_when_holding_is_cheap()
    {
        // 3 t a week for 6 weeks: weekly LCL costs 6 × 132,000; one box carries all 18 t, the early ones held.
        List<CargoLine> lines = [.. Enumerable.Range(0, 6).Select(w => new CargoLine($"w{w}", 3000, 1500, 3000 * 2, w))];

        LotPlan plan = LotSizing.Solve(lines, 8, Lane, new(), workers: 1, seed: 1);

        Assert.True(plan.Optimal);
        ShipWeek week = Assert.Single(plan.Weeks);
        Assert.Equal((0, 1, 18_000L, 0L), (week.Week, week.Boxes, week.Kg, week.LclRevenueKg));
        Assert.True(plan.Freight < 6 * 132_000, $"{plan}");
    }

    [Fact]
    public void Dear_holding_ships_each_week_by_LCL()
    {
        List<CargoLine> lines = [.. Enumerable.Range(0, 6).Select(w => new CargoLine($"w{w}", 3000, 1500, 3000 * 50_000, w))];

        LotPlan plan = LotSizing.Solve(lines, 8, Lane, new(), workers: 1, seed: 1);

        Assert.Equal([0, 1, 2, 3, 4, 5], plan.LineWeeks);
        Assert.All(plan.Weeks, w => Assert.Equal(0, w.Boxes));
        Assert.Equal(0, plan.Holding);
    }

    [Fact]
    public void A_late_line_leaves_at_once()
    {
        LotPlan plan = LotSizing.Solve([new("late", 500, 250, 1000, -3), new("later", 500, 250, 1000, 5)], 8, Lane, new(), workers: 1, seed: 1);

        Assert.Equal(0, plan.LineWeeks[0]);
    }

    [Fact]
    public void Cargo_takes_gross_weight_and_volume_by_business_line_natively()
    {
        IQueryable<ItemGoods> goods = new ItemGoods[]
        {
            new("rod", "RDT", "362", "DRILL ROD T45", 40, 50_000),
            new("bit", "RDT", "371", "BUTTON BIT", 4, 20_000),
            new("bit2", "RDT", "371", "BUTTON BIT", null, 20_000),
            new("filter", "MRS", "500", "OIL FILTER", 1, 3_000),
            new("nothing", "MRS", "999", "BOLT", null, null),
            new("guide", "RGU", "150", "ROD GUIDE", 2, 1_000),
        }.AsPolarsQueryable();

        IQueryable<ItemCargo> query = Cargo.Of(goods);
        Dictionary<string, ItemCargo> cargo = query.ToList().ToDictionary(c => c.ITEMNUM);

        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        Assert.Equal((46.0, Cargo.RodDensity, true, true, Cargo.FromMaster),
            (Math.Round(cargo["rod"].GrossKg, 6), cargo["rod"].Density, cargo["rod"].Consolidated, cargo["rod"].SeaOnly, cargo["rod"].WeightSource));
        // A bit is consolidated but may fly.
        Assert.Equal((true, false), (cargo["bit"].Consolidated, cargo["bit"].SeaOnly));
        Assert.Equal(46.0 / 1.4, cargo["rod"].Litres, 9);
        // No weight: the group's median, 4 kg.
        Assert.Equal((4.6, Cargo.RdtDensity, Cargo.FromGroup), (Math.Round(cargo["bit2"].GrossKg, 6), cargo["bit2"].Density, cargo["bit2"].WeightSource));
        Assert.Equal((Cargo.MrsDensity, false, false), (cargo["filter"].Density, cargo["filter"].Consolidated, cargo["filter"].SeaOnly));
        Assert.Equal((0.0, 0.0, Cargo.Unknown), (cargo["nothing"].GrossKg, cargo["nothing"].Litres, cargo["nothing"].WeightSource));
        // RGU counts as RDT, but a rod only in groups 36 and 38.
        Assert.Equal((Cargo.RdtDensity, true, false), (cargo["guide"].Density, cargo["guide"].Consolidated, cargo["guide"].SeaOnly));
    }
}
