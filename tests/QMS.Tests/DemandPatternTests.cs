using Polars.CSharp.Linq;
using QMS.Core.Demand;

namespace QMS.Tests;

public sealed class DemandPatternTests
{
    private static readonly DateOnly Last = new(2025, 7, 14);

    private static IEnumerable<DemandWeek> Weeks(string item, params double[] quantities) =>
        quantities.Select((q, i) => (Quantity: q, Ago: quantities.Length - 1 - i)).Select(w => new DemandWeek(item, "1", Last.AddDays(-7 * w.Ago), w.Ago, w.Quantity));

    private static List<DemandPattern> Patterns(IEnumerable<DemandWeek> weeks)
    {
        IQueryable<DemandPattern> query = DemandPatterns.Of(weeks.AsPolarsQueryable());
        Assert.True(query.Explain().StartsWith("[Query Plan - 100% Native Pushdown]"), query.Explain());
        return query.ToList();
    }

    /// <summary>What seasonal_decompose(additive, period=4) of statsmodels 0.15 gives; the lengths cover each remainder by four.</summary>
    [Theory]
    [InlineData(8, 0.7916666666666666, 1.96875)]
    [InlineData(9, 0.75, 1.8923611111111112)]
    [InlineData(10, 0.45, 1.725)]
    [InlineData(11, 0.3125, 1.7144886363636365)]
    public void The_decomposition_is_that_of_statsmodels(int weeks, double slope, double strength)
    {
        double[] all = [3, 1, 4, 1, 5, 9, 2, 6, 5, 3, 5];

        DemandPattern found = Assert.Single(Patterns(Weeks("a", all[..weeks])));

        Assert.Equal(slope, found.TrendSlope, 1e-12);
        Assert.Equal(strength, found.SeasonalStrength, 1e-12);
    }

    [Fact]
    public void Items_are_decomposed_each_by_itself_whatever_the_order_of_rows()
    {
        DemandWeek[] weeks = [.. Weeks("rising", [.. Enumerable.Range(0, 12).Select(i => 2.0 * i)]), .. Weeks("cycle", 8, 0, 0, 0, 8, 0, 0, 0, 8, 0, 0, 0), .. Weeks("short", 1, 2, 3, 4, 5, 6, 7)];
        new Random(1).Shuffle(weeks);

        List<DemandPattern> found = Patterns(weeks);

        Assert.Equal(["cycle", "rising"], found.Select(p => p.ITEMNUM));
        Assert.Equal((0, 3), (found[0].TrendSlope, found[0].SeasonalStrength)); // 6 above the mean of 2 once, 2 below it three times
        Assert.Equal((2, 0), (found[1].TrendSlope, found[1].SeasonalStrength));
    }
}
