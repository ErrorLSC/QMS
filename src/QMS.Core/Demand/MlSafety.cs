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
/// trees are. Which leaf each item falls in is found by walking them; the quantile itself is a query over the labels
/// the leaves keep (<see cref="Quantiles(IQueryable{LeafLabel}, IQueryable{LeafVisit}, IQueryable{Target})"/>), as
/// Polars weighs no rows in its own. An item without labels has no row, and keeps the formula's stock in the backtest.
/// Items whose lead time is longer than any learnt from are told by the longest.
/// </para>
/// </remarks>
public static class MlSafety
{
    /// <summary>The features the forest learns from, besides the warehouse.</summary>
    public static readonly IReadOnlyList<string> Features = [.. MlForecast.Features, nameof(MlSample.Horizon)];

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
        // The trees are ML.NET's objects: what they keep, and where each item falls, are read here; the rest is a query.
        List<LeafLabel> labels = [];
        foreach (var (tree, t) in trees.Select((tree, t) => (tree, t)))
            for (int leaf = 0; leaf < tree.NumberOfLeaves; leaf++)
            {
                IReadOnlyList<double> values = tree.GetLeafSamplesAt(leaf), weights = tree.GetLeafSampleWeightsAt(leaf);
                labels.AddRange(values.Select((v, i) => new LeafLabel(t, leaf, v, weights[i])));
            }
        List<LeafVisit> visits = [];
        List<Target> targets = [];
        foreach (Row row in ml.Data.CreateEnumerable<Row>(prepare.Transform(current.AsDataView()), reuseRowObject: false))
        {
            targets.Add(new Target(row.ITEMNUM, row.Warehouse, (int)row.Horizon, row.ServiceLevel));
            visits.AddRange(trees.Select((tree, t) => new LeafVisit(row.ITEMNUM, row.Warehouse, t, Leaf(tree, row.Features))));
        }
        return Quantiles(labels.AsPolarsQueryable(), visits.AsPolarsQueryable(), targets.AsPolarsQueryable()).ToDataFrame();
    }

    /// <summary>A label a tree's leaf keeps, with its weight there.</summary>
    internal sealed record LeafLabel(int Tree, int Leaf, double Value, double Weight);

    /// <summary>The leaf of a tree an item falls in.</summary>
    internal sealed record LeafVisit(string ITEMNUM, string Warehouse, int Tree, int Leaf);

    /// <summary>An item to read the quantile of: its lead weeks, and its service level, the quantile.</summary>
    internal sealed record Target(string ITEMNUM, string Warehouse, int LeadWeeks, double ServiceLevel);

    /// <summary>
    /// The quantile of each target at its service level, times its lead weeks: of the labels the leaves it falls in keep,
    /// each leaf's weighing one in all (as each tree weighs alike), the least whose share of the weight, the labels up to
    /// it, reaches the service level. With equal weights, Polars' Equiprobable quantile (inverted CDF); Polars weighs no rows.
    /// </summary>
    internal static IQueryable<LeadQuantile> Quantiles(IQueryable<LeafLabel> labels, IQueryable<LeafVisit> visits, IQueryable<Target> targets)
    {
        var weighed =
            from l in labels
            let total = l.Weight.Sum().Over(new { l.Tree, l.Leaf })
            where total > 0
            select new { l.Tree, l.Leaf, l.Value, Weight = l.Weight / total };

        var seen =
            from v in visits
            join l in weighed on new { v.Tree, v.Leaf } equals new { l.Tree, l.Leaf }
            let key = new { v.ITEMNUM, v.Warehouse }
            select new { v.ITEMNUM, v.Warehouse, l.Value, Share = l.Weight.CumSum().Over(key, l.Value) / l.Weight.Sum().Over(key) };

        return
            from t in targets
            join s in seen on new { t.ITEMNUM, t.Warehouse } equals new { s.ITEMNUM, s.Warehouse }
            // Service levels have four places and the labels often equal weights: the share can meet the level exactly, and
            // rounding (the order of a sum) would decide. A tie belongs to the value that meets it, as the definition says.
            where s.Share >= t.ServiceLevel - 1e-9
            group s.Value by new { t.ITEMNUM, t.Warehouse, t.LeadWeeks, t.ServiceLevel } into g
            orderby g.Key.ITEMNUM, g.Key.Warehouse
            select new LeadQuantile(g.Key.ITEMNUM, g.Key.Warehouse, g.Key.LeadWeeks, g.Key.ServiceLevel, g.Min() * g.Key.LeadWeeks);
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

    private sealed class Row
    {
        public string ITEMNUM { get; set; } = "";
        public string Warehouse { get; set; } = "";
        public double ServiceLevel { get; set; }
        public float Horizon { get; set; } // a feature, as a single by then
        [VectorType] public float[] Features { get; set; } = [];
    }
}
