using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Runs;

namespace QMS.Tests;

public sealed class ServiceMatrixTests
{
    private static readonly DateOnly AsOf = new(2025, 7, 18);

    private static readonly ServiceMatrix Matrix = new(1.0 / 3, 2.0 / 3, 0.8, 0.95, [0.90, 0.87, 0.85], [0.92, 0.90, 0.88], [0.95, 0.93, 0.97]);

    private static DemandClass Kind(string item, double? cv, string type = "Steady Demand", string warehouse = "1", string activity = "Active") =>
        new(item, warehouse, type, 10, 0, cv, null, null, activity, AsOf);

    /// <summary>One line a week for the last ten weeks of <paramref name="pieces"/> each.</summary>
    private static IEnumerable<DemandLine> Weeks(string item, double pieces, string warehouse = "1") =>
        Enumerable.Range(0, 10).Select(w => new DemandLine(item, warehouse, AsOf.AddDays(-7 * w), pieces));

    private static IQueryable<ServiceClass> Classes(IEnumerable<DemandLine> lines, IEnumerable<DemandClass> kinds, IEnumerable<ItemCost> costs) =>
        ServiceClasses.Of(lines.AsPolarsQueryable(), Array.Empty<Replacement>().AsPolarsQueryable(), kinds.AsPolarsQueryable(), costs.AsPolarsQueryable(), AsOf, Matrix);

    [Fact]
    public void Value_classes_are_a_pareto_within_the_warehouse_ties_by_item()
    {
        // Values 700, 200, 50, 50, 0 of 1,000; the one crossing 80 % is A. At the branch alone, its one item is A.
        DemandLine[] lines = [.. Weeks("a", 7), .. Weeks("b", 2), .. Weeks("d", 0.5), .. Weeks("c", 0.5), .. Weeks("e", 0), .. Weeks("a", 1, "2")];
        DemandClass[] kinds = [Kind("a", 1), Kind("b", 1), Kind("c", 1), Kind("d", 1), Kind("e", 1), Kind("f", 1), Kind("a", 1, warehouse: "2")];
        ItemCost[] costs = [.. "abcde".Select(c => new ItemCost(c.ToString(), 10)), new("f", null)];
        IQueryable<ServiceClass> query = Classes(lines, kinds, costs);

        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        Dictionary<string, ServiceClass> by = query.ToList().ToDictionary(c => c.ITEMNUM + c.Warehouse);
        Assert.Equal((700, 0, "A"), (by["a1"].AnnualValue, by["a1"].ShareBefore, by["a1"].ValueClass));
        Assert.Equal((0.7, "A"), (by["b1"].ShareBefore, by["b1"].ValueClass));
        Assert.Equal((0.9, "B"), (by["c1"].ShareBefore, by["c1"].ValueClass));
        Assert.Equal((0.95, "C"), (by["d1"].ShareBefore, by["d1"].ValueClass)); // c before d at the same value
        Assert.Equal(("C", "C"), (by["e1"].ValueClass, by["f1"].ValueClass)); // no demand, no cost
        Assert.Equal("A", by["a2"].ValueClass);
    }

    [Fact]
    public void Variability_is_cut_at_quantiles_of_the_stocked_items_cv()
    {
        // The stocked CVs 1, 2, 3, 4: limits 2 and 3. Single demand, dormant items and infinite CVs do not move them.
        DemandClass[] kinds =
        [
            Kind("a", 1), Kind("b", 2), Kind("c", 3), Kind("d", 4, "Intermittent Demand"), Kind("e", 0.1, "Single Demand"),
            Kind("f", 0.2, activity: "Dormant"), Kind("g", double.PositiveInfinity), Kind("h", null, "Replaced"),
        ];
        Dictionary<string, ServiceClass> by = Classes([], kinds, []).ToList().ToDictionary(c => c.ITEMNUM);

        Assert.Equal((2, 3), (by["a"].XLimit, by["a"].YLimit));
        Assert.Equal(["X", "X", "Y", "Z", "X", "X", "Z", "Z"], kinds.Select(k => by[k.ITEMNUM].Variability));
        Assert.Equal("CX", by["a"].Cell);
    }

    [Fact]
    public void The_matrix_sets_the_service_level_and_keeps_every_item_even_above_the_most()
    {
        // a is dear and steady (AX), b cheap and erratic (CZ, 0.97, above the score's most of 0.95).
        double[] weeks = [5, 1, 8, 2, 4, 6, 3, 5, 7, 2];
        DemandLine[] lines = [.. weeks.Index().Select(w => new DemandLine("a", "1", AsOf.AddDays(-7 * w.Index), w.Item)), .. weeks.Index().Select(w => new DemandLine("b", "1", AsOf.AddDays(-7 * w.Index), w.Item))];
        DemandClass[] kinds = [Kind("a", 0.5), Kind("b", 2)];
        WarehouseItem[] items = [new("a", "1", 14, 0), new("b", "1", 14, 0)];
        ItemCost[] costs = [new("a", 1000), new("b", 1)];
        List<ItemSafety> Of(SafetyParams p) => [.. SafetyStock.Of(
            lines.AsPolarsQueryable(), Array.Empty<Replacement>().AsPolarsQueryable(), kinds.AsPolarsQueryable(), costs.AsPolarsQueryable(), items.AsPolarsQueryable(), AsOf, p)];

        List<ItemSafety> score = Of(new()), matrix = Of(new() { Matrix = Matrix });
        Assert.Equal([0.90, 0.97], matrix.Select(s => s.RecommendedServiceLevel));
        Assert.Equal(score.Count, matrix.Count);
        Assert.True(matrix[0].DynamicSafetyStock / score[0].DynamicSafetyStock - Normal.Quantile(0.90) / Normal.Quantile(score[0].RecommendedServiceLevel!.Value) is > -0.01 and < 0.01);
    }

    [Fact]
    public void The_settings_take_the_matrix_whole_and_check_it()
    {
        const string Whole = "[safety.service_levels]\nx_quantile = 0.3\ny_quantile = 0.7\na_share = 0.8\nb_share = 0.95\na = [0.9, 0.87, 0.85]\nb = [0.92, 0.9, 0.88]\nc = [0.95, 0.93, 0.9]\n";
        ServiceMatrix m = QmsConfig.Parse(Whole).SafetyParams.Matrix!;

        Assert.Equal((0.3, 0.7, 0.87, 0.93), (m.XQuantile, m.YQuantile, m.Level("AY"), m.Level("CY")));
        Assert.Null(QmsConfig.Parse("[safety]\nscale = 1\n").SafetyParams.Matrix);
        Assert.Contains("b_share", Assert.Throws<InvalidDataException>(() => QmsConfig.Parse(Whole.Replace("b_share = 0.95\n", ""))).Message);
        Assert.Contains("three", Assert.Throws<InvalidDataException>(() => QmsConfig.Parse(Whole.Replace("[0.9, 0.87, 0.85]", "[0.9, 0.87]"))).Message);
        Assert.Contains("0.5 to 0.999", Assert.Throws<InvalidDataException>(() => QmsConfig.Parse(Whole.Replace("0.85]", "1]"))).Message);
        Assert.Contains("x_quantile < y_quantile", Assert.Throws<InvalidDataException>(() => QmsConfig.Parse(Whole.Replace("0.7\n", "0.2\n"))).Message);
        Assert.Contains("safety.service_levels.z", Assert.Throws<InvalidDataException>(() => QmsConfig.Parse(Whole + "z = 1\n")).Message);
        Assert.Equal(
            "A 90/87/85%; B 92/90/88%; C 95/93/90% (X/Y/Z); X to the 30% quantile of CV, Y to 70%; A 80%, B 95% of annual usage value",
            PlanParameters.Find("safety.service_levels")!.Of(QmsConfig.Parse(Whole)));
    }
}
