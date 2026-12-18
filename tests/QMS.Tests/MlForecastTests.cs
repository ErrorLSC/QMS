using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;

namespace QMS.Tests;

public sealed class MlForecastTests
{
    private static readonly DateOnly Cut = new(2025, 6, 29); // a Sunday
    private static readonly DateOnly Monday = new(2025, 6, 23); // the cut's week

    private static IQueryable<Replacement> NoReplacements => Array.Empty<Replacement>().AsPolarsQueryable();

    [Fact]
    public void A_sample_sees_the_weeks_up_to_its_origin_and_learns_from_those_after_it()
    {
        // Weeks 9 to 0 before the cut's: 1, 2, …, 10; and an order after the cut, not to be seen.
        DemandLine[] lines =
        [
            .. Enumerable.Range(0, 10).Select(ago => new DemandLine("a", "1", Monday.AddDays(-7 * ago + 1), 10 - ago)),
            new("a", "1", Monday.AddDays(8), 1000),
        ];
        IQueryable<MlSample> query = MlForecast.Samples(lines.AsPolarsQueryable(), NoReplacements, new[] { new ItemCost("a", 2.5) }.AsPolarsQueryable(), Cut, new() { LabelWeeks = 2 });
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        List<MlSample> samples = query.ToList();

        Assert.Equal(Enumerable.Range(0, 10), samples.Select(s => s.Back)); // from its first order on
        MlSample cut = samples[0], early = samples.Single(s => s.Back == 5);
        Assert.Null(cut.Label);
        Assert.Null(samples.Single(s => s.Back == 1).Label); // its second week after would be after the cut
        Assert.Equal((5.0, 14.0, 5L, 5L, 6.5), (early.Sum1, early.Sum4, early.Busy13, early.Age, early.Label)); // 5+4+3+2; the next two weeks (6+7)/2
        Assert.Equal((10.0, 34.0, 55.0, 10L, 0L, 2.5), (cut.Sum1, cut.Sum4, cut.Sum13, cut.Age, cut.Idle, cut.Cost));
        Assert.All(samples.Where(s => s.Label != null), s => Assert.True(s.Back >= 2));
    }

    [Fact]
    public void The_model_learns_that_busy_items_go_on_and_quiet_ones_stay_quiet()
    {
        // Forty items: half ordered 4 to 8 a week (6 on average) for a year up to the cut, half only in their first weeks, long ago.
        // Uniform weeks would leave the trees nothing to split after a few: the varying ones let them learn on.
        DemandLine[] lines =
        [
            .. Enumerable.Range(0, 40).SelectMany(i => Enumerable.Range(0, 52)
                .Where(ago => i % 2 == 0 || ago > 46)
                .Select(ago => new DemandLine($"i{i}", "1", Monday.AddDays(-7 * ago), 4 + (i + ago) % 5))),
        ];
        DemandKind[] kinds = [new("i0", "1", "Steady Demand", "Active"), new("i1", "1", "Single Demand", "Dormant"), new("x", "1", "New Item", "Active")];

        List<ForecastWeek> Forecast()
        {
            using DataFrame weeks = MlForecast.Weeks(
                lines.AsPolarsQueryable(), NoReplacements, Array.Empty<ItemCost>().AsPolarsQueryable(), kinds.AsPolarsQueryable(), Cut, new() { HorizonWeeks = 2 });
            return weeks.AsQueryable<ForecastWeek>().ToList();
        }
        List<ForecastWeek> forecast = Forecast();

        Assert.Equal(["i0", "i0", "i1", "i1", "x", "x"], forecast.Select(f => f.ITEMNUM));
        Assert.Equal([MlForecast.Method, MlForecast.Method, DemandForecast.Empty], forecast.Where(f => f.Step == 1).Select(f => f.ForecastModel));
        Assert.InRange(forecast[0].Quantity!.Value, 5, 7);
        Assert.InRange(forecast[2].Quantity!.Value, 0, 0.5);
        Assert.Equal(forecast[0].Quantity, forecast[1].Quantity); // a level
        Assert.Null(forecast[4].Quantity);
        Assert.Equal(forecast, Forecast()); // the same trees every run
    }

    [Fact]
    public void Without_weeks_after_any_origin_there_is_nothing_to_learn_and_no_forecast()
    {
        DemandLine[] lines = [new("a", "1", Monday, 3)];
        using DataFrame weeks = MlForecast.Weeks(
            lines.AsPolarsQueryable(), NoReplacements, Array.Empty<ItemCost>().AsPolarsQueryable(),
            new[] { new DemandKind("a", "1", "New Item", "Active") }.AsPolarsQueryable(), Cut, new() { HorizonWeeks = 1 });

        ForecastWeek week = Assert.Single(weeks.AsQueryable<ForecastWeek>().ToList());
        Assert.Equal((DemandForecast.Empty, (double?)null), (week.ForecastModel, week.Quantity));
    }

    [Fact]
    public void A_score_is_a_level_no_lower_than_zero()
    {
        DemandKind[] kinds = [new("a", "1", "Steady Demand", "Active"), new("b", "1", "Single Demand", "Dormant"), new("c", "1", "New Item", "Active")];
        MlScore[] scores = [new("a", "1", 2.5f), new("b", "1", -0.25f)];
        IQueryable<ForecastWeek> query = MlForecast.Levels(kinds.AsPolarsQueryable(), scores.AsPolarsQueryable(), 2);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());

        Assert.Equal(
            [("a", 1, 2.5), ("a", 2, 2.5), ("b", 1, 0), ("b", 2, 0), ("c", 1, (double?)null), ("c", 2, null)],
            query.ToList().Select(f => (f.ITEMNUM, f.Step, f.Quantity)));
    }

    [Fact]
    public void The_features_are_judged_on_the_weeks_after_the_cut()
    {
        // As above, forty items, busy or long quiet; the data go on 8 weeks after the cut (to a Friday: 7 whole weeks).
        DemandLine[] lines =
        [
            .. Enumerable.Range(0, 40).SelectMany(i => Enumerable.Range(-8, 60)
                .Where(ago => i % 2 == 0 || ago > 46)
                .Select(ago => new DemandLine($"i{i}", "1", Monday.AddDays(-7 * ago), 4 + (i + ago) % 5))),
        ];
        IQueryable<ItemCost> costs = Enumerable.Range(0, 40).Select(i => new ItemCost($"i{i}", i)).AsPolarsQueryable();

        MlExplanation explained = MlForecast.Explain(lines.AsPolarsQueryable(), NoReplacements, costs, Cut, Cut.AddDays(54));

        Assert.Equal(Cut.AddDays(49), explained.Until);
        Assert.Equal(40 * 4, explained.TestRows); // origins 7 to 4 weeks before the last whole week: from the cut's own on
        Assert.Equal(12, explained.Features.Count); // 11 and one warehouse
        Assert.Contains(explained.Features.Take(5), f => f.Feature == "Sum26" || f.Feature == "Idle" || f.Feature == "Busy13");
        Assert.True(explained.Rmse < explained.ZeroRmse);
        Assert.InRange(explained.Features.Sum(f => f.GainShare), 0.999, 1.001);
        Assert.Throws<ArgumentException>(() => MlForecast.Explain(lines.AsPolarsQueryable(), NoReplacements, costs, Cut, Cut.AddDays(27)));
    }
}
