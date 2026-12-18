using Microsoft.ML;
using Microsoft.ML.Data;
using Microsoft.ML.Trainers.FastTree;
using Polars.CSharp;
using Polars.CSharp.Linq;
using Polars.NET.ML.DataView;

namespace QMS.Core.Demand;

/// <summary>The settings of <see cref="MlSafety"/>; fixed in advance, not tuned on the backtest's cuts.</summary>
public sealed record MlSafetyParams
{
    /// <summary>The most origins (weeks before the cut, one apart) to learn from.</summary>
    public int MaxOrigins { get; init; } = 52;

    public int Trees { get; init; } = 100;
    public int Leaves { get; init; } = 32;
    public int MinimumLeafRows { get; init; } = 20;

    /// <summary>The labels each leaf keeps, to read the quantiles from.</summary>
    public int LeafSamples { get; init; } = 100;
}

/// <summary>The demand over an item's lead time that its service level of the time is not exceeded by, as learnt.</summary>
public sealed record LeadQuantile(string ITEMNUM, string Warehouse, int LeadWeeks, double ServiceLevel, double Quantity);

/// <summary>
/// The safety stock learnt from what demand did over the lead time: a quantile regression forest (ML.NET's FastForest)
/// for all items at once, whose quantile at an item's service level, less its forecast over the lead time, is the stock.
/// </summary>
/// <remarks>
/// <para>
/// The forest learns from each item's history at the origins before the cut (the features of <see cref="MlForecast"/>, and
/// the lead time in weeks), labelled with the mean weekly demand over its lead time after the origin, uncapped, where
/// all those weeks end in the cut's week at the latest. Each leaf keeps some of its labels: an item's quantile is read
/// from the labels of the leaves it falls in, each tree's weighing one in all, and times the lead weeks is the quantile
/// of the demand over the lead time.
/// </para>
/// <para>
/// ML.NET's boosted trees (FastTree, LightGBM) have no quantile loss, and the forest's quantiles are not public: the
/// trees are, and are walked here. Items whose lead time is longer than any learnt from are told by the longest.
/// </para>
/// </remarks>
public static class MlSafety
{
    /// <summary>The features the forest learns from, besides the warehouse.</summary>
    public static readonly IReadOnlyList<string> Features = [.. MlForecast.Features, nameof(MlSample.Horizon)];

    private sealed record Target(string ITEMNUM, string Warehouse, double ServiceLevel);

    /// <summary>The lead weeks of each item and warehouse: weeks begun of IWI's lead days, one at least.</summary>
    public static IQueryable<SampleHorizon> Horizons(IQueryable<WarehouseItem> warehouseItems) =>
        warehouseItems.Select(w => new SampleHorizon(w.ITEMNUM, w.Warehouse, (int)Math.Max(Math.Ceiling((w.WLEAD ?? 0) / 7.0), 1)));

    /// <summary>
    /// The learnt quantile of the demand over the lead time of each item of <paramref name="safeties"/> with a service
    /// level, at that level.
    /// </summary>
    /// <returns>Rows of <see cref="LeadQuantile"/>, to dispose.</returns>
    public static DataFrame Quantiles(
        IQueryable<DemandLine> lines, IQueryable<Replacement> replacements, IQueryable<ItemCost> costs, IQueryable<WarehouseItem> warehouseItems,
        IQueryable<ItemSafety> safeties, DateOnly cut, MlSafetyParams? settings = null)
    {
        MlSafetyParams p = settings ?? new();
        // An item without a lead time (not in IWI) has one week, as in the backtest and the safety stock.
        MlParams sampling = new() { MaxOrigins = p.MaxOrigins, LabelWeeks = 1 };
        using DataFrame horizons = Horizons(warehouseItems).ToDataFrame();
        using DataFrame samples = MlForecast.Samples(lines, replacements, costs, horizons.AsQueryable<SampleHorizon>(), cut, sampling).ToDataFrame();
        using DataFrame training = samples.AsQueryable<MlSample>().Where(s => s.Label != null).ToDataFrame();
        using DataFrame current = (
            from s in samples.AsQueryable<MlSample>()
            where s.Back == 0
            join t in safeties on new { s.ITEMNUM, s.Warehouse } equals new { t.ITEMNUM, t.Warehouse }
            where t.RecommendedServiceLevel != null
            select new { s.ITEMNUM, s.Warehouse, s.Sum1, s.Sum4, s.Sum13, s.Sum26, s.Busy13, s.Busy52, s.Age, s.Idle, s.Size, s.Weighted, s.Cost, s.Horizon, s.Label,
                ServiceLevel = t.RecommendedServiceLevel!.Value }).ToDataFrame();
        if (training.Height == 0 || current.Height == 0) return Array.Empty<LeadQuantile>().AsPolarsQueryable().ToDataFrame();

        MLContext ml = new(seed: 0);
        string label = nameof(MlSample.Label);
        var prepare = ml.Transforms.Conversion.ConvertType([.. Features.Append(label).Select(f => new InputOutputColumnPair(f))], DataKind.Single)
            .Append(ml.Transforms.Categorical.OneHotEncoding("Place", nameof(MlSample.Warehouse)))
            .Append(ml.Transforms.Concatenate("Features", [.. Features, "Place"]))
            .Fit(training.AsDataView());
        var forest = ml.Regression.Trainers.FastForest(new FastForestRegressionTrainer.Options
        {
            LabelColumnName = label,
            FeatureColumnName = "Features",
            NumberOfTrees = p.Trees,
            NumberOfLeaves = p.Leaves,
            MinimumExampleCountPerLeaf = p.MinimumLeafRows,
            NumberOfQuantileSamples = p.LeafSamples,
            NumberOfThreads = 1, // the same forest every run
        }).Fit(prepare.Transform(training.AsDataView()));

        IReadOnlyList<QuantileRegressionTree> trees = forest.Model.TrainedTreeEnsemble.Trees;
        List<LeadQuantile> quantiles = [];
        foreach (Row row in ml.Data.CreateEnumerable<Row>(prepare.Transform(current.AsDataView()), reuseRowObject: false))
        {
            double level = Quantile(trees, row.Features, row.ServiceLevel);
            quantiles.Add(new LeadQuantile(row.ITEMNUM, row.Warehouse, (int)row.Horizon, row.ServiceLevel, level * row.Horizon));
        }
        return quantiles.AsPolarsQueryable().ToDataFrame();
    }

    /// <summary>The leaf of <paramref name="tree"/> that <paramref name="features"/> fall in: a value no more than a split's threshold goes left.</summary>
    internal static int Leaf(QuantileRegressionTree tree, float[] features)
    {
        if (tree.NumberOfLeaves == 1) return 0;
        int node = 0;
        while (node >= 0)
            node = features[tree.NumericalSplitFeatureIndexes[node]] <= tree.NumericalSplitThresholds[node] ? tree.LeftChild[node] : tree.RightChild[node];
        return ~node;
    }

    /// <summary>The <paramref name="p"/> quantile of the labels kept by the leaves <paramref name="features"/> fall in, each tree's weighing one in all.</summary>
    internal static double Quantile(IReadOnlyList<QuantileRegressionTree> trees, float[] features, double p)
    {
        List<(double Value, double Weight)> labels = [];
        foreach (QuantileRegressionTree tree in trees)
        {
            int leaf = Leaf(tree, features);
            IReadOnlyList<double> values = tree.GetLeafSamplesAt(leaf), weights = tree.GetLeafSampleWeightsAt(leaf);
            double total = weights.Sum();
            if (total <= 0) continue;
            for (int i = 0; i < values.Count; i++) labels.Add((values[i], weights[i] / total));
        }
        if (labels.Count == 0) return 0;
        labels.Sort((a, b) => a.Value.CompareTo(b.Value));
        double goal = p * labels.Sum(l => l.Weight), sum = 0;
        foreach (var (value, weight) in labels)
            if ((sum += weight) >= goal) return value;
        return labels[^1].Value;
    }

    private sealed class Row
    {
        public string ITEMNUM { get; set; } = "";
        public string Warehouse { get; set; } = "";
        public double ServiceLevel { get; set; }
        public float Horizon { get; set; } // a feature, as a single by then
        [VectorType] public float[] Features { get; set; } = [];
    }
}
