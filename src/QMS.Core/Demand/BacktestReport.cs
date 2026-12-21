using Polars.CSharp;
using Polars.CSharp.Linq;

namespace QMS.Core.Demand;

/// <summary>
/// One way of planning, measured: by demand type (and in all), by the service level aimed at, and by cut; of the plan's
/// own, each item with a safety stock as well (<see cref="ItemCover"/>), null for the others and for backtests before.
/// </summary>
public sealed record BacktestPart(string Name, List<BacktestSummary> Types, List<BacktestSummary> Levels, List<BacktestCut> Cuts, List<ItemCover>? Items = null);

/// <summary>
/// An item's safety stock at the cuts that measured it: at how many its demand over the lead time went beyond the forecast
/// and the stock (<paramref name="Missed"/>), the service level aimed at on average, and <paramref name="Needed"/>, the least
/// stock that would have covered it as often as aimed at: of what each cut's demand went beyond the forecast (0 at least),
/// the one at the aim's rank. Pieces.
/// </summary>
public sealed record ItemCover(string ITEMNUM, string Warehouse, int Cuts, int Missed, double Aim, double Needed, double SafetyStock);

/// <summary>How often the demand was covered, and what that took: forecast and safety stock relative to the demand. Null where nothing was measured.</summary>
public sealed record Cover(double? Covered, double? Supply);

/// <summary>
/// A safety-stock policy on the late cuts, for a demand type or all: as the formula has it, with one factor for every
/// type, and with a factor for each, both fitted on the early cuts.
/// </summary>
public sealed record PolicyCover(string Group, long Rows, double? Target, Cover AsIs, Cover OneFactor, Cover TypeFactors);

/// <summary>What a coverage would have taken on the late cuts, the stock scaled until it is reached: described, not fitted. Null where no factor reaches it.</summary>
public sealed record CoverPrice(string Group, double Coverage, double? Supply);

/// <summary>A forecast mix with its safety stock: the factors the early cuts ask for, and how it did on the late ones.</summary>
/// <param name="Factor">The least factor for every type that meets the aim on the early cuts.</param>
/// <param name="AllCutsFactor">The same, fitted on all the cuts.</param>
/// <param name="TypeFactors">The least factor of each demand type on the early cuts.</param>
public sealed record SafetyPolicy(
    string Name, string Note, double Factor, double? AllCutsFactor, Dictionary<string, double> TypeFactors, List<PolicyCover> Late, List<CoverPrice> Prices);

/// <summary>
/// The policies, fitted on the cuts before <paramref name="Split"/> and judged on those from it; and the calibration by group
/// of the policy in force (<see cref="SafetyCalibration"/>), null for backtests made before it.
/// </summary>
public sealed record SafetyComparison(DateOnly Split, List<SafetyPolicy> Policies, List<CalibrationGroup>? Calibration = null);

/// <summary>What a backtest found: the parts measured, or the safety-stock policies compared.</summary>
public sealed record BacktestReport(List<BacktestPart> Parts, SafetyComparison? Safety = null);

/// <summary>
/// The questions put to the backtest whose answers are kept and shown, by the pages, the API and the command line alike:
/// how good the plan's own forecast and safety stock are, what forecast consumption adds, and which safety-stock policy
/// covers most for its stock. They read and calculate only.
/// </summary>
public static class BacktestStudy
{
    public const string Plan = "plan", Consumption = "consumption", Safety = "safety";

    public static readonly IReadOnlyList<string> Kinds = [Plan, Consumption, Safety];

    /// <summary>The policy of the settings in force.</summary>
    public const string InForce = "Current settings";

    /// <summary>The demand types the policies are judged by, besides all together.</summary>
    public static readonly IReadOnlyList<string> Types = ["Intermittent Demand", "Steady Demand", "Seasonal Demand", "Trended Demand"];

    private static readonly double[] Coverages = [0.80, 0.85, 0.90];

    /// <summary>How many times a study runs the chain over all its cuts.</summary>
    public static int Runs(string kind) => kind switch { Plan => 1, Consumption => 2, Safety => Policies(new(), new()).Length, _ => throw Unknown(kind) };

    /// <summary>The least cuts a study can be made of: the policies are fitted on one half and judged on the other.</summary>
    public static int LeastCuts(string kind) => kind == Safety ? 2 : 1;

    /// <summary>Makes a study.</summary>
    /// <param name="forecast">The forecast's settings the plan is made with.</param>
    /// <param name="safety">The safety stock's.</param>
    /// <param name="beginning">Told of each cut as it begins: what is run, and at which cut.</param>
    /// <exception cref="ArgumentException">There is no such study, or too few cuts for it.</exception>
    public static BacktestReport Of(
        string kind, BacktestData data, IReadOnlyList<DateOnly> cuts, DateOnly dataEnd, ForecastParams forecast, SafetyParams safety, Action<string, DateOnly>? beginning = null)
    {
        if (!Kinds.Contains(kind)) throw Unknown(kind);
        if (cuts.Count < LeastCuts(kind)) throw new ArgumentException($"At least {LeastCuts(kind)} cutoff dates are required.", nameof(cuts));
        BacktestPart Part(string name, bool consume)
        {
            using DataFrame rows = Backtest.Run(data, cuts, dataEnd, new(null, forecast, safety) { ConsumeForecast = consume }, cut => beginning?.Invoke(name, cut));
            IQueryable<BacktestRow> measured = rows.AsQueryable<BacktestRow>();
            return new(name, Backtest.Summary(measured), Backtest.ByServiceLevel(measured), Backtest.ByCut(measured).ToList(), kind == Plan ? Items(measured) : null);
        }
        return kind switch
        {
            Plan => new([Part("Forecast and safety stock", false)]),
            Consumption => new([Part("Before consumption", false), Part("After consumption", true)]),
            _ => new([], Compare(data, cuts, dataEnd, Policies(forecast, safety), beginning)),
        };
    }

    /// <summary>
    /// Each item with a safety stock, over its cuts (<see cref="ItemCover"/>). In C#: the stock needed is an order statistic at
    /// each item's own rank, which no aggregate takes; the rows are those of the stocked items alone, some thousands.
    /// </summary>
    public static List<ItemCover> Items(IQueryable<BacktestRow> rows) =>
        [.. rows.Where(r => r.ServiceLevel != null).Select(r => new { r.ITEMNUM, r.Warehouse, r.Cut, r.Covered, r.ServiceLevel, Short = r.Actual - r.Forecast, r.SafetyStock })
            .ToList()
            .GroupBy(r => (r.ITEMNUM, r.Warehouse))
            .Select(g =>
            {
                double aim = g.Average(r => r.ServiceLevel!.Value);
                double[] beyond = [.. g.Select(r => Math.Max(0, r.Short)).Order()];
                int rank = Math.Clamp((int)Math.Ceiling(aim * beyond.Length - 1e-9), 1, beyond.Length);
                return new ItemCover(g.Key.ITEMNUM, g.Key.Warehouse, g.Count(), g.Count(r => !r.Covered), Math.Round(aim, 4), Math.Round(beyond[rank - 1], 3),
                    Math.Round(g.OrderBy(r => r.Cut).Last().SafetyStock, 3));
            })
            .OrderBy(c => c.ITEMNUM, StringComparer.Ordinal).ThenBy(c => c.Warehouse, StringComparer.Ordinal)];

    private static ArgumentException Unknown(string kind) => new($"The analysis '{kind}' does not exist. Available: {string.Join(", ", Kinds)}.", nameof(kind));

    /// <summary>The forecast mixes compared, each with its safety stock by the formula unscaled, whatever factor the settings have and whatever the groups' factors adopted.</summary>
    private static (string Name, string Note, BacktestSettings Settings)[] Policies(ForecastParams forecast, SafetyParams safety)
    {
        const string steady = "Steady Demand", intermittent = "Intermittent Demand", trended = "Trended Demand", mean = DemandForecast.WeightedMean;
        Dictionary<string, string> none = [];
        SafetyParams formula = safety with { Scale = 1, Calibration = [] }, own = formula with { MethodsByType = none };
        Dictionary<string, string> tsb = new() { [intermittent] = DemandForecast.Tsb };
        return
        [
            ("Own methods", "Each demand type uses its own forecast method and safety stock formula.",
                new() { Forecast = forecast with { MethodsByType = none }, Safety = own }),
            ("Weighted mean", "All active demand types are forecast by the weighted mean; each uses its own safety stock formula.",
                new() { MethodsByType = new[] { steady, intermittent, "Seasonal Demand", trended, "Burst Demand" }.ToDictionary(t => t, _ => mean), Forecast = forecast with { MethodsByType = none }, Safety = own }),
            ("Order sizes", "Current forecast methods; the safety stock of intermittent demand is based on the variation of order sizes instead of weekly demand.",
                new() { Forecast = forecast, Safety = formula with { MethodsByType = new Dictionary<string, string> { [trended] = steady } } }),
            (InForce, "The forecast methods and safety stock formulas the plan is calculated with.",
                new() { Forecast = forecast, Safety = formula }),
            ("TSB 0.1", "Current settings, with intermittent demand forecast by the TSB method (beta 0.1).",
                new() { MethodsByType = tsb, Forecast = forecast with { TsbBeta = 0.1 }, Safety = formula }),
            ("TSB 0.2", "Current settings, with intermittent demand forecast by the TSB method (beta 0.2).",
                new() { MethodsByType = tsb, Forecast = forecast with { TsbBeta = 0.2 }, Safety = formula }),
        ];
    }

    private static SafetyComparison Compare(
        BacktestData data, IReadOnlyList<DateOnly> cuts, DateOnly dataEnd, (string Name, string Note, BacktestSettings Settings)[] policies, Action<string, DateOnly>? beginning)
    {
        DateOnly split = cuts[cuts.Count / 2];
        List<SafetyPolicy> found = [];
        List<CalibrationGroup>? calibration = null;
        foreach (var (name, note, settings) in policies)
        {
            using DataFrame run = Backtest.Run(data, cuts, dataEnd, settings, cut => beginning?.Invoke(name, cut));
            IQueryable<BacktestRow> rows = run.AsQueryable<BacktestRow>(), early = rows.Where(r => r.Cut < split), late = rows.Where(r => r.Cut >= split);
            if (name == InForce) calibration = SafetyCalibration.Of(rows, split);
            double factor = Backtest.ScaleFor(early) ?? 1;
            Dictionary<string, double> byType = Backtest.ScalesByType(early);
            using DataFrame asIs = late.ToDataFrame(), one = Backtest.Scaled(late, factor).ToDataFrame(), each = Backtest.ScaledByType(late, byType).ToDataFrame();

            List<PolicyCover> covers = [];
            foreach (string? type in (string?[])[null, .. Types])
            {
                CoverRow? Row(DataFrame measured) => Covers(Of(measured.AsQueryable<BacktestRow>(), type)).ToList().FirstOrDefault();
                static Cover Said(CoverRow? r) => new(r?.Covered, r?.Supply);
                CoverRow? plain = Row(asIs);
                covers.Add(new(type ?? "All", plain?.Rows ?? 0, plain?.Target, Said(plain), Said(Row(one)), Said(Row(each))));
            }

            List<CoverPrice> prices = [];
            foreach (string? type in new string?[] { null, "Intermittent Demand", "Steady Demand" })
                foreach (double coverage in Coverages)
                {
                    IQueryable<BacktestRow> mine = Of(asIs.AsQueryable<BacktestRow>(), type);
                    double? supply = Backtest.ScaleFor(mine, coverage) is double scale ? Covers(Backtest.Scaled(mine, scale)).ToList().FirstOrDefault()?.Supply : null;
                    prices.Add(new(type ?? "All", coverage, supply));
                }
            found.Add(new(name, note, factor, Backtest.ScaleFor(rows), byType, covers, prices));
        }
        return new(split, found, calibration);
    }

    private static IQueryable<BacktestRow> Of(IQueryable<BacktestRow> rows, string? type) => type == null ? rows : rows.Where(r => r.DemandType == type);

    public sealed record CoverRow(long Rows, double Covered, double Target, double? Supply);

    /// <summary>The cover of the items with a safety stock: one row, none where there are no such items.</summary>
    public static IQueryable<CoverRow> Covers(IQueryable<BacktestRow> rows) =>
        from r in rows
        where r.ServiceLevel != null
        group r by 1 into g
        let actual = g.Sum(r => r.Actual)
        select new CoverRow(
            g.Count(),
            g.Average(r => r.Covered ? 1.0 : 0.0),
            g.Average(r => r.ServiceLevel!.Value),
            actual > 0 ? (g.Sum(r => r.Forecast) + g.Sum(r => r.SafetyStock)) / actual : null);
}
