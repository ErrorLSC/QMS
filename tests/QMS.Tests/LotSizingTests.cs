using Polars.CSharp.Linq;
using QMS.Core.Fcl;
using QMS.Core.Route;

namespace QMS.Tests;

public sealed class LotSizingTests
{
    // LCL: 12,000 a shipment and 40,000 a revenue ton. A container costs what 7.5 t do by LCL.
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
        // A unit: a tonne of heavy goods, 500 litres.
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
    public void A_week_charges_the_best_number_of_containers_and_LCL_for_the_rest()
    {
        // 18 t fill a container. 20 t: a container and 2 t LCL (12,000 + 80,000) beat two containers. 7.5 t: the container ties LCL.
        Assert.Equal(31_200_000, LotSizing.WeekCost(Lane, 18_000, 9_000));
        Assert.Equal(31_200_000 + 9_200_000, LotSizing.WeekCost(Lane, 20_000, 10_000));
        Assert.Equal(31_200_000, LotSizing.WeekCost(Lane, 7_500, 3_000));
        Assert.Equal(1_200_000 + 4_000_000, LotSizing.WeekCost(Lane, 1_000, 500));
        // Bulky: 10 t in 40 m³ go by W/M as 40 revenue tons, or two containers by volume.
        Assert.Equal(2 * 31_200_000, LotSizing.WeekCost(Lane, 10_000, 40_000));
        Assert.Equal(0, LotSizing.WeekCost(Lane, 0, 0));
        // The domestic charge once a week, however it ships.
        Assert.Equal(31_200_000 + 9_200_000 + 3_500_000, LotSizing.WeekCost(Lane with { Domestic = 35_000 }, 20_000, 10_000));
        ContainerSplit split = LotSizing.Split(Lane with { Domestic = 35_000 }, 20_000, 10_000);
        Assert.Equal((1, 2_000L, "1 x 20GP", 18_000L), (split.Containers, split.Revenue, split.Mix, split.Kg));
    }

    /// <summary>A lane of two containers: a 20GP as <see cref="Lane"/>'s, and a 40HQ that carries more for less a tonne.</summary>
    private static readonly Lane Two = new(12_000, 40_000, [new ContainerType("20GP", 312_000), new ContainerType("40HQ", 450_000, 26_000, 76_000)]);

    [Fact]
    public void A_week_mixes_the_container_types_that_cost_least()
    {
        string Mix(long kg, long litres) => LotSizing.Split(Two, kg, litres).Mix;
        // 26 t: a 40HQ (450,000) beats two 20GP (624,000). 36 t: two 20GP beat a 40HQ and a 20GP (762,000).
        Assert.Equal(("1 x 40HQ", 45_000_000L), (Mix(26_000, 13_000), LotSizing.WeekCost(Two, 26_000, 13_000)));
        Assert.Equal(("2 x 20GP", 62_400_000L), (Mix(36_000, 18_000), LotSizing.WeekCost(Two, 36_000, 18_000)));
        // 44 t: one of each (762,000) beats two 40HQ (900,000) and three 20GP (936,000).
        Assert.Equal(("1 x 20GP, 1 x 40HQ", 76_200_000L), (Mix(44_000, 22_000), LotSizing.WeekCost(Two, 44_000, 22_000)));
        // Bulky: 10 t in 70 m³ fit a 40HQ by volume; a 20GP holds 28 m³.
        Assert.Equal("1 x 40HQ", Mix(10_000, 70_000));
        ContainerSplit both = LotSizing.Split(Two, 44_000, 22_000);
        Assert.Equal((2, 44_000L, 104_000L, 0L), (both.Containers, both.Kg, both.Litres, both.Revenue));
        Assert.Equal([1, 1], Two.Counts(both.Mix, null));
        Assert.Equal([3, 0], Two.Counts(null, 3));
        Assert.Equal(Two, new LaneRow("v", 12_000, 40_000, 312_000, 18_000, 28_000, 0, default, ContainerTypes: Two.ContainerText()).ToLane());
        Assert.Equal(new Lane(12_000, 40_000, 312_000), new LaneRow("v", 12_000, 40_000, 312_000, 18_000, 28_000, 0, default).ToLane());
    }

    [Theory]
    [InlineData(11, 2, 52, 0)]
    [InlineData(12, 50, 3, 35_000)]
    [InlineData(13, 400, 52, 0)]
    public void With_two_container_types_CP_SAT_finds_the_least_cost_the_exact_DP_finds(int seed, double valuePerKg, int maxEarly, double domestic)
    {
        Lane lane = Two with { Domestic = domestic };
        Random random = new(seed);
        int[] demand = [.. Enumerable.Range(0, 8).Select(_ => random.Next(0, 12))];
        Holding holding = new(MaxEarlyWeeks: maxEarly);
        List<CargoLine> lines = Units(demand, 2000, 1000, 2000 * valuePerKg);
        long holdCents = (long)Math.Round(holding.PerWeek(1000, 2000 * valuePerKg) * 100);

        LotPlan plan = LotSizing.Solve(lines, demand.Length, lane, holding, workers: 1, seed: 1);
        LotPlan byDue = LotSizing.SolveByDue(lines, demand.Length, lane, holding, workers: 1, seed: 1);

        Assert.True(plan.Optimal);
        long exact = Exact(lane, demand, 2000, 1000, holdCents, maxEarly);
        Assert.Equal(exact, (long)Math.Round(plan.Cost * 100));
        // By due week, its lines dealt out of kilograms, costs within a percent of it.
        Assert.InRange(Math.Round(byDue.Cost * 100), exact, exact * 1.01);
        Assert.All(plan.Weeks.Where(w => w.Containers > 0), w => Assert.Equal(w.Containers, lane.Counts(w.Mix, null).Sum()));
    }

    [Fact]
    public void Small_weeks_wait_for_each_other_to_fill_a_container_when_holding_is_cheap()
    {
        // 3 t a week for 6 weeks: weekly LCL costs 6 × 132,000; one container carries all 18 t, the early ones held.
        List<CargoLine> lines = [.. Enumerable.Range(0, 6).Select(w => new CargoLine($"w{w}", 3000, 1500, 3000 * 2, w))];

        LotPlan plan = LotSizing.Solve(lines, 8, Lane, new(), workers: 1, seed: 1);

        Assert.True(plan.Optimal);
        ShipWeek week = Assert.Single(plan.Weeks);
        Assert.Equal((0, 1, 18_000L, 0L), (week.Week, week.Containers, week.Kg, week.LclRevenueKg));
        Assert.True(plan.Freight < 6 * 132_000, $"{plan}");
    }

    [Fact]
    public void Dear_holding_ships_each_week_by_LCL()
    {
        List<CargoLine> lines = [.. Enumerable.Range(0, 6).Select(w => new CargoLine($"w{w}", 3000, 1500, 3000 * 50_000, w))];

        LotPlan plan = LotSizing.Solve(lines, 8, Lane, new(), workers: 1, seed: 1);

        Assert.Equal([0, 1, 2, 3, 4, 5], plan.LineWeeks);
        Assert.All(plan.Weeks, w => Assert.Equal(0, w.Containers));
        Assert.Equal(0, plan.Holding);
    }

    [Fact]
    public void A_late_line_leaves_at_once()
    {
        LotPlan plan = LotSizing.Solve([new("late", 500, 250, 1000, -3), new("later", 500, 250, 1000, 5)], 8, Lane, new(), workers: 1, seed: 1);

        Assert.Equal(0, plan.LineWeeks[0]);
    }

    /// <summary>Neutral rules: lines HEAVY and DENSE consolidated; a BAR of groups A1 and B2 never flies.</summary>
    internal static readonly CargoRules Rules = new(["HEAVY", "DENSE"], ["A1", "B2"], "bar");

    [Fact]
    public void Freight_is_counted_on_the_gross_weight_and_none_where_no_weight_is_known_natively()
    {
        IQueryable<ItemGoods> goods = new ItemGoods[]
        {
            new("own", "LIGHT", "500", "FILTER", 2, 1), new("blank", "LIGHT", "500", "FILTER", null, 1), new("zero", "LIGHT", "500", "FILTER", 0, 1), new("lost", "LIGHT", "999", "?", 0, 1),
        }.AsPolarsQueryable();
        IQueryable<ItemVendor> vendors = new ItemVendor[] { new("own", "v"), new("blank", null), new("zero", "v"), new("lost", "v") }.AsPolarsQueryable();

        IQueryable<ItemWeight> query = Cargo.Weights(vendors, Cargo.Of(goods, Rules));

        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        Assert.Equal(
            [("blank", null, 2.3), ("lost", "v", null), ("own", "v", 2.3), ("zero", "v", 2.3)],
            query.ToList().OrderBy(w => w.ITEMNUM).Select(w => (w.ITEMNUM, w.IVEND, w.GrossKg == null ? (double?)null : Math.Round(w.GrossKg.Value, 9))));
    }

    [Fact]
    public void Cargo_takes_gross_weight_and_volume_by_its_rules_natively()
    {
        IQueryable<ItemGoods> goods = new ItemGoods[]
        {
            new("bar", "HEAVY", "A13", "LONG BAR 4M", 40, 50_000),
            new("block", "HEAVY", "C21", "BLOCK", 4, 20_000),
            new("block2", "HEAVY", "C21", "BLOCK", null, 20_000),
            new("filter", "LIGHT", "500", "FILTER", 1, 3_000),
            new("nothing", "LIGHT", "999", "BOLT", null, null),
            new("guide", "DENSE", "D15", "BAR GUIDE", 2, 1_000),
            new("lightbar", "LIGHT", "A13", "LONG BAR", 2, 1_000),
        }.AsPolarsQueryable();

        IQueryable<ItemCargo> query = Cargo.Of(goods, Rules);
        Dictionary<string, ItemCargo> cargo = query.ToList().ToDictionary(c => c.ITEMNUM);

        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        Assert.Equal((46.0, Rules.NeverFlyDensity, true, true, Cargo.FromMaster),
            (Math.Round(cargo["bar"].GrossKg, 6), cargo["bar"].Density, cargo["bar"].Consolidated, cargo["bar"].SeaOnly, cargo["bar"].WeightSource));
        // A block is consolidated but may fly.
        Assert.Equal((true, false), (cargo["block"].Consolidated, cargo["block"].SeaOnly));
        Assert.Equal(46.0 / 1.4, cargo["bar"].Litres, 9);
        // No weight: the group's median, 4 kg.
        Assert.Equal((4.6, Rules.ConsolidatedDensity, Cargo.FromGroup), (Math.Round(cargo["block2"].GrossKg, 6), cargo["block2"].Density, cargo["block2"].WeightSource));
        Assert.Equal((Rules.OtherDensity, false, false), (cargo["filter"].Density, cargo["filter"].Consolidated, cargo["filter"].SeaOnly));
        Assert.Equal((0.0, 0.0, Cargo.Unknown), (cargo["nothing"].GrossKg, cargo["nothing"].Litres, cargo["nothing"].WeightSource));
        // The word alone does not bar flying: only in the groups given, and only of a consolidated line.
        Assert.Equal((Rules.ConsolidatedDensity, true, false), (cargo["guide"].Density, cargo["guide"].Consolidated, cargo["guide"].SeaOnly));
        Assert.Equal((false, false), (cargo["lightbar"].Consolidated, cargo["lightbar"].SeaOnly));
    }

    [Fact]
    public void An_item_number_of_so_many_digits_never_flies_by_the_word_alone_also_typed_with_a_zero()
    {
        CargoRules rules = new(["HEAVY"], ["A1"], "Rod", NeverFlyDigits: 8);
        (string Item, string Group, string Text, bool Grounded)[] cases =
        [
            ("94800000", "806", "COPROD BIT TUBE", true), ("94800001", "806", "TAPERED R0D", true), ("94800002", "806", "BUTTON BIT", false),
            ("9480000000", "806", "COPROD TUBE", false), ("9480000A", "806", "ROD", false), ("5697000000", "A12", "EX.ROD 4M", true),
        ];
        IQueryable<ItemCargo> query = Cargo.Of(cases.Select(c => new ItemGoods(c.Item, "HEAVY", c.Group, c.Text, 18, 1)).Append(new("94800003", "LIGHT", "806", "ROD", 18, 1)).AsPolarsQueryable(), rules);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        Dictionary<string, bool> grounded = query.ToList().ToDictionary(c => c.ITEMNUM, c => c.SeaOnly);
        Assert.All(cases, c => Assert.Equal((c.Item, c.Grounded), (c.Item, grounded[c.Item])));
        Assert.False(grounded["94800003"]); // not of a consolidated line
        Assert.All(Cargo.Of(cases.Select(c => new ItemGoods(c.Item, "HEAVY", "806", c.Text, 18, 1)).AsPolarsQueryable(), rules with { NeverFlyDigits = null }).ToList(), c => Assert.False(c.SeaOnly));
    }

    [Fact]
    public void Without_rules_nothing_is_consolidated_nor_barred_from_flying()
    {
        IQueryable<ItemGoods> goods = new ItemGoods[] { new("bar", "HEAVY", "A13", "LONG BAR", 40, 50_000) }.AsPolarsQueryable();

        ItemCargo cargo = Assert.Single(Cargo.Of(goods, CargoRules.None).ToList());

        Assert.Equal((false, false, CargoRules.None.OtherDensity), (cargo.Consolidated, cargo.SeaOnly, cargo.Density));
    }

    [Fact]
    public void Lines_ready_later_and_goods_ordered_already_leave_in_their_weeks_and_by_due_week_costs_about_the_exact_plan()
    {
        Random random = new(11);
        for (int run = 0; run < 12; run++)
        {
            List<CargoLine> lines = [.. Enumerable.Range(0, 14).Select(i =>
            {
                int ready = random.Next(0, 4), kg = 200 + random.Next(1500);
                return new CargoLine($"{i}", kg, kg / 2, kg * (100 + random.Next(2000)), ready + random.Next(0, 4), ready, Ordered: i % 2 == 0);
            })];
            LotPlan exact = LotSizing.Solve(lines, 8, Lane, new(), workers: 1, seed: 1), byDue = LotSizing.SolveByDue(lines, 8, Lane, new(), workers: 1, seed: 1);
            foreach (LotPlan plan in new[] { exact, byDue })
                Assert.All(lines.Zip(plan.LineWeeks), l => Assert.InRange(l.Second, l.First.EarliestWeek, l.First.LatestWeek));
            Assert.True(exact.Optimal && byDue.Cost >= exact.Cost - 1 && byDue.Cost <= exact.Cost * 1.1, $"{run}: {exact.Cost} {byDue.Cost}");
            Assert.Equal(LotSizing.Plan(lines, exact.LineWeeks, 8, Lane, new(), true).Cost, exact.Cost, 6);
        }
    }

    [Fact]
    public void Goods_ordered_already_leave_at_once_where_waiting_saves_nothing_and_new_ones_come_no_sooner_than_they_must()
    {
        LotPlan plan = LotSizing.Solve(
            [new("ordered", 15_000, 7_500, 1_000_000, 5, 1, Ordered: true), new("new", 15_000, 7_500, 1_000_000, 5, 1)], 8, Lane, new(), workers: 1, seed: 1);
        Assert.Equal([1, 5], plan.LineWeeks);
    }
}
