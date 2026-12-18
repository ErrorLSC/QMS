using Microsoft.ML;
using Microsoft.ML.Data;
using Polars.CSharp;
using Polars.CSharp.Linq;
using Polars.NET.ML.CSharpExtensions;
using Polars.NET.ML.DataView;

namespace QMS.Core.Demand;

/// <summary>The settings of <see cref="MlForecast"/>; fixed in advance, not tuned on the backtest's cuts.</summary>
public sealed record MlParams
{
    /// <summary>The weeks whose mean demand the model learns to forecast.</summary>
    public int LabelWeeks { get; init; } = 4;

    /// <summary>The most origins (weeks before the cut, one apart) to learn from.</summary>
    public int MaxOrigins { get; init; } = 52;

    /// <summary>The weight of a week in <see cref="MlSample.Weighted"/>, to the power of the weeks since, as in the forecast.</summary>
    public double DecayFactor { get; init; } = 0.9;

    public int Trees { get; init; } = 200;
    public int Leaves { get; init; } = 16;
    public int MinimumLeafRows { get; init; } = 20;
    public double LearningRate { get; init; } = 0.05;

    /// <summary>
    /// The most a tree's leaf may add to the log of the forecast. Weeks of 0 pull the log towards minus infinity: unbounded
    /// (FastTree's 100), a few trees take those leaves to -100 and the training stops after them. LightGBM bounds the
    /// Poisson loss's steps at 0.7 by default for the same reason (poisson_max_delta_step).
    /// </summary>
    public double MaximumTreeOutput { get; init; } = 0.7;

    /// <summary>The weeks forecast, as in <see cref="ForecastParams.HorizonWeeks"/>.</summary>
    public int HorizonWeeks { get; init; } = 12;
}

/// <summary>
/// An item's history at an origin <paramref name="Back"/> weeks before the cut's week, seen from the end of the origin's
/// week, and the mean weekly demand of the <see cref="MlParams.LabelWeeks"/> after it (<paramref name="Label"/>, null
/// where those weeks are not all within the history).
/// </summary>
/// <param name="Sum1">The demand of the origin's week; Sum4, Sum13, Sum26 of the last 4, 13, 26 weeks.</param>
/// <param name="Busy13">The weeks with demand of the last 13; Busy52 of the last 52.</param>
/// <param name="Age">The weeks from the item's first order to the origin, both counted.</param>
/// <param name="Idle">The weeks since the last with demand (0: the origin's own); <paramref name="Age"/> if none.</param>
/// <param name="Size">The mean demand of the weeks with demand; 0 if none.</param>
/// <param name="Weighted">The weighted mean of the weeks, as the "Weighted Mean" forecast but uncapped.</param>
public sealed record MlSample(
    string ITEMNUM, string Warehouse, int Back, double Sum1, double Sum4, double Sum13, double Sum26, long Busy13, long Busy52, long Age,
    long Idle, double Size, double Weighted, double Cost, double? Label);

/// <summary>A model's forecast of an item's mean weekly demand.</summary>
public sealed record MlScore(string ITEMNUM, string Warehouse, float Score);

/// <summary>
/// A forecast learnt by ML.NET: one gradient-boosted tree model (FastTree, Tweedie loss: many weeks are 0) for all items
/// at once, from their history at the origins before the cut, set against what came after each.
/// </summary>
/// <remarks>
/// <para>
/// The model learns at each origin whose following <see cref="MlParams.LabelWeeks"/> weeks end in the cut's week at the
/// latest: nothing after the cut is seen. It then forecasts from the cut itself (origin 0) a level for every week ahead.
/// </para>
/// <para>
/// Demand is weekly as for the forecast, moved to replacements as at the cut, but uncapped: the labels are what the
/// backtest measures against, uncapped too, and the trees do not mind outliers among the features. Returns can make a
/// label below 0: it counts as 0, as the loss allows none.
/// </para>
/// </remarks>
public static class MlForecast
{
    /// <summary>The forecast model's name, and the method to give <see cref="BacktestSettings.ForecastMethod"/>.</summary>
    public const string Method = "ML";

    private sealed record Origin(int Back);

    private static readonly string[] Features =
        [nameof(MlSample.Sum1), nameof(MlSample.Sum4), nameof(MlSample.Sum13), nameof(MlSample.Sum26), nameof(MlSample.Busy13),
         nameof(MlSample.Busy52), nameof(MlSample.Age), nameof(MlSample.Idle), nameof(MlSample.Size), nameof(MlSample.Weighted), nameof(MlSample.Cost)];

    /// <summary>
    /// Each item's history at origin 0 (the cut) and at each origin back to <see cref="MlParams.MaxOrigins"/> weeks, where
    /// the item had its first order by then, with the label wherever the weeks after the origin are known.
    /// </summary>
    public static IQueryable<MlSample> Samples(
        IQueryable<DemandLine> lines, IQueryable<Replacement> replacements, IQueryable<ItemCost> costs, DateOnly cut, MlParams? settings = null)
    {
        MlParams p = settings ?? new();
        int h = p.LabelWeeks;
        double decay = p.DecayFactor;
        IQueryable<Origin> origins = Enumerable.Range(0, p.MaxOrigins + 1).Select(b => new Origin(b)).AsPolarsQueryable();

        var seen =
            from w in WeeklyDemand.Of(lines, replacements, cut)
            from o in origins
            where w.WeeksAgo >= o.Back - h
            // Weeks before the origin's week: 0 its own; below 0 those after it.
            select new { w.ITEMNUM, w.Warehouse, o.Back, Ago = w.WeeksAgo - o.Back, w.Quantity };

        var samples =
            from s in seen
            group s by new { s.ITEMNUM, s.Warehouse, s.Back } into g
            let age = g.Max(s => s.Ago) + 1
            let after = g.Where(s => s.Ago < 0)
            select new
            {
                g.Key.ITEMNUM,
                g.Key.Warehouse,
                g.Key.Back,
                Sum1 = g.Where(s => s.Ago == 0).Sum(s => s.Quantity),
                Sum4 = g.Where(s => s.Ago >= 0 && s.Ago < 4).Sum(s => s.Quantity),
                Sum13 = g.Where(s => s.Ago >= 0 && s.Ago < 13).Sum(s => s.Quantity),
                Sum26 = g.Where(s => s.Ago >= 0 && s.Ago < 26).Sum(s => s.Quantity),
                Busy13 = (long)g.Count(s => s.Ago >= 0 && s.Ago < 13 && s.Quantity > 0),
                Busy52 = (long)g.Count(s => s.Ago >= 0 && s.Ago < 52 && s.Quantity > 0),
                Age = (long)age,
                Idle = (long)(g.Where(s => s.Ago >= 0 && s.Quantity > 0).Min(s => (int?)s.Ago) ?? age),
                Size = g.Where(s => s.Ago >= 0 && s.Quantity > 0).Average(s => (double?)s.Quantity) ?? 0,
                Weighted = g.Where(s => s.Ago >= 0).Sum(s => s.Quantity * Math.Pow(decay, s.Ago)) / g.Where(s => s.Ago >= 0).Sum(s => Math.Pow(decay, s.Ago)),
                Known = g.Count(s => s.Ago < 0),
                After = after.Sum(s => s.Quantity),
            };

        return
            from s in samples
            where s.Age > 0
            join c in costs on s.ITEMNUM equals c.ITEMNUM into found
            from c in found.DefaultIfEmpty()
            orderby s.Back, s.ITEMNUM, s.Warehouse
            select new MlSample(
                s.ITEMNUM, s.Warehouse, s.Back, s.Sum1, s.Sum4, s.Sum13, s.Sum26, s.Busy13, s.Busy52, s.Age, s.Idle, s.Size, s.Weighted,
                c == null ? 0 : c.ISCST ?? 0,
                s.Back >= h && s.Known == h ? Math.Max(s.After, 0) / h : null);
    }

    /// <summary>
    /// The forecast of each of <paramref name="kinds"/> with weeks at the cut, model <see cref="Method"/>, a level the same
    /// every week; "empty" for those without, as in <see cref="DemandForecast.Weeks"/>. The kinds' types and activity are
    /// not used: the model forecasts every item.
    /// </summary>
    /// <returns>Rows of <see cref="ForecastWeek"/>, to dispose.</returns>
    public static DataFrame Weeks(
        IQueryable<DemandLine> lines, IQueryable<Replacement> replacements, IQueryable<ItemCost> costs, IQueryable<DemandKind> kinds, DateOnly cut,
        MlParams? settings = null)
    {
        MlParams p = settings ?? new();
        using DataFrame samples = Samples(lines, replacements, costs, cut, p).ToDataFrame();
        using DataFrame training = samples.AsQueryable<MlSample>().Where(s => s.Label != null).ToDataFrame();
        using DataFrame current = samples.AsQueryable<MlSample>().Where(s => s.Back == 0).ToDataFrame();

        // Nothing to learn from (no item has weeks after an origin): no item has a forecast.
        using DataFrame? scored = training.Height == 0 ? null : Score(training, current, p);
        IQueryable<MlScore> scores = scored?.AsQueryable<MlScore>() ?? Array.Empty<MlScore>().AsPolarsQueryable();

        return Levels(kinds, scores, p.HorizonWeeks).ToDataFrame();
    }

    /// <summary>Each kind's score as its forecast, no lower than 0, for weeks 1 to <paramref name="horizon"/>; "empty" without one.</summary>
    public static IQueryable<ForecastWeek> Levels(IQueryable<DemandKind> kinds, IQueryable<MlScore> scores, int horizon)
    {
        IQueryable<int> steps = Enumerable.Range(1, horizon).AsPolarsQueryable();
        return
            from k in kinds
            join s in scores on new { k.ITEMNUM, k.Warehouse } equals new { s.ITEMNUM, s.Warehouse } into found
            from s in found.DefaultIfEmpty()
            from step in steps
            orderby k.ITEMNUM, k.Warehouse, step
            select new ForecastWeek(k.ITEMNUM, k.Warehouse, s == null ? DemandForecast.Empty : Method, step, s == null ? null : Math.Max(0, (double)s.Score));
    }

    private static DataFrame Score(DataFrame training, DataFrame current, MlParams p)
    {
        MLContext ml = new(seed: 0);
        string label = nameof(MlSample.Label);
        var pipeline = ml.Transforms.Conversion.ConvertType([.. Features.Append(label).Select(f => new InputOutputColumnPair(f))], DataKind.Single)
            .Append(ml.Transforms.Categorical.OneHotEncoding("Place", nameof(MlSample.Warehouse)))
            .Append(ml.Transforms.Concatenate("Features", [.. Features, "Place"]))
            .Append(ml.Regression.Trainers.FastTreeTweedie(new Microsoft.ML.Trainers.FastTree.FastTreeTweedieTrainer.Options
            {
                LabelColumnName = label,
                FeatureColumnName = "Features",
                NumberOfTrees = p.Trees,
                NumberOfLeaves = p.Leaves,
                MinimumExampleCountPerLeaf = p.MinimumLeafRows,
                LearningRate = p.LearningRate,
                MaximumTreeOutput = p.MaximumTreeOutput,
                NumberOfThreads = 1, // the same trees every run
            }));
        var model = pipeline.Fit(training.AsDataView());
        IDataView scored = model.Transform(current.AsDataView());
        return ml.Transforms.SelectColumns(nameof(MlScore.ITEMNUM), nameof(MlScore.Warehouse), nameof(MlScore.Score)).Fit(scored).Transform(scored).ToDataFrame();
    }
}
