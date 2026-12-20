using System.Globalization;
using System.Text.Json;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Fcl;
using QMS.Core.Network;
using QMS.Core.Route;
using QMS.Core.Storage;

namespace QMS.Core.Demand;

/// <summary>A month's pieces.</summary>
public sealed record MonthPieces(DateOnly Month, double Quantity);

/// <summary>
/// Where a planner's forecast comes from, kept with its numbers so that they can be explained and worked out again:
/// like another item (<see cref="Like"/>: its forecast times <paramref name="Ratio"/>), a total spread over the months
/// (<see cref="Total"/>: <paramref name="Pieces"/> in all, <paramref name="Shape"/>), or the item's own history by a method the planner
/// chose (<see cref="ByMethod"/>: <paramref name="Statistic"/>, of <see cref="DemandForecast.Methods"/>). Written by hand, it has none.
/// </summary>
/// <remarks>The numbers are kept as worked out: what happens to the other item later does not move them.</remarks>
public sealed record ForecastBasis(string Method, string? ITEMNUM = null, string? Warehouse = null, double? Ratio = null, double? Pieces = null, string? Shape = null, string? Statistic = null)
{
    public const string Like = "like", Total = "total", ByMethod = "method";

    /// <summary>How a total is spread: the same each month, or each month more, or less, than the one before by the same step.</summary>
    public const string Even = "even", Rising = "rising", Falling = "falling";

    public static readonly IReadOnlyList<string> Shapes = [Even, Rising, Falling];

    /// <summary>What a method does, in a planner's words.</summary>
    public static string Named(string? method) => method switch
    {
        DemandForecast.WeightedMean => "the mean, recent weeks first",
        "Steady Demand" => "the level most weeks stay under",
        "Seasonal Demand" => "the season of the year",
        "Trended Demand" => "the trend carried on",
        "Intermittent Demand" => "seldom orders (Croston)",
        DemandForecast.Tsb => "seldom orders that may be dying out (TSB)",
        "Burst Demand" => "the high weeks",
        _ => method ?? "",
    };

    /// <summary>"like item X at warehouse 1, × 1.5"; "300 in all, rising"; "by its history: the trend carried on".</summary>
    public string Said => Method == ByMethod ? $"by its history: {Named(Statistic)}" : Method == Like
        ? FormattableString.Invariant($"like item {ITEMNUM} at warehouse {Warehouse}, × {Ratio:0.###}")
        : FormattableString.Invariant($"{Pieces:#,0.##} in all, {(Shape is null or Even ? "the same each month" : Shape)}");

    public string ToJson() => JsonSerializer.Serialize(this, Options);

    public static ForecastBasis? Parse(string? json) => json == null ? null : JsonSerializer.Deserialize<ForecastBasis>(json, Options);

    private static readonly JsonSerializerOptions Options = new() { IgnoreReadOnlyProperties = true, DefaultIgnoreCondition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull };
}

/// <summary>A forecast worked out for a planner to look at, change and take.</summary>
/// <param name="Safety">The safety stock that goes with it, for an item that has none of its own (<see cref="ForecastBases.NeedsSafety"/>); null where nothing tells.</param>
/// <param name="SafetyWhy">Where that comes from, or why there is none.</param>
public sealed record ForecastDraft(IReadOnlyList<MonthPieces> Months, double? Safety = null, string? SafetyWhy = null);

/// <summary>Works a forecast out of its basis, on the plan published.</summary>
public static class ForecastBases
{
    /// <summary>The most months at once.</summary>
    public const int MostMonths = 36;

    private sealed record Kept(string ITEMNUM, string Warehouse, string ForecastModel, string ForecastSeriesJSON, string? StatisticSeriesJSON);

    /// <summary>Whether the item has no safety stock by its own demand at the warehouse yet, and takes the planner's: never ordered there, or only lately.</summary>
    public static bool NeedsSafety(DemandClass? known) => known == null || known.DemandType is NewProducts.Type or "New Item";

    /// <summary>The class of an item at a warehouse; null where it was never planned there.</summary>
    public static DemandClass? ClassOf(Sources source, string item, string warehouse) =>
        source.Table(DemandTypeTable.Name).AsQueryable<DemandClass>().Where(c => c.ITEMNUM == item && c.Warehouse == warehouse).ToList().FirstOrDefault();

    /// <summary>The months from that of <paramref name="from"/> to that of <paramref name="to"/>.</summary>
    /// <exception cref="ArgumentException">There are none, or too many.</exception>
    public static IReadOnlyList<DateOnly> MonthsOf(DateOnly from, DateOnly to)
    {
        int count = (to.Year - from.Year) * 12 + to.Month - from.Month + 1;
        if (count < 1) throw new ArgumentException($"The forecast ends in {to:yyyy-MM}, before it begins in {from:yyyy-MM}.");
        if (count > MostMonths) throw new ArgumentException($"A forecast is of {MostMonths} months at the most, not {count}.");
        DateOnly first = new(from.Year, from.Month, 1);
        return [.. Enumerable.Range(0, count).Select(first.AddMonths)];
    }

    /// <summary>A total over the months, to hundredths of a piece; the last takes what rounding leaves.</summary>
    public static IReadOnlyList<MonthPieces> Spread(double total, IReadOnlyList<DateOnly> months, string shape)
    {
        if (!double.IsFinite(total) || total < 0) throw new ArgumentException($"A total is 0 pieces or more, not {total}.");
        if (!ForecastBasis.Shapes.Contains(shape)) throw new ArgumentException($"A total is spread {string.Join(", ", ForecastBasis.Shapes)}, not {shape}.");
        int n = months.Count;
        double[] weights = [.. Enumerable.Range(1, n).Select(k => shape == ForecastBasis.Even ? 1.0 : shape == ForecastBasis.Rising ? k : n + 1 - k)];
        double all = weights.Sum(), given = 0;
        List<MonthPieces> spread = [];
        for (int i = 0; i < n; i++)
        {
            double pieces = Math.Round(i == n - 1 ? total - given : total * weights[i] / all, 2);
            given += pieces;
            spread.Add(new(months[i], pieces));
        }
        return spread;
    }

    /// <summary>
    /// A weekly forecast, the first week from <paramref name="monday"/>, times <paramref name="ratio"/>, as months: a day takes a seventh of its week.
    /// Days before it begins take its first week, days after it ends its last, so that a month is whole.
    /// </summary>
    public static IReadOnlyList<MonthPieces> Scaled(IReadOnlyList<double> weeks, DateOnly monday, IReadOnlyList<DateOnly> months, double ratio) =>
        [.. months.Select(m => new MonthPieces(m, Math.Round(ratio * Enumerable.Range(0, DateTime.DaysInMonth(m.Year, m.Month))
            .Sum(d => weeks[Math.Clamp((int)Math.Floor((m.DayNumber + d - monday.DayNumber) / 7.0), 0, weeks.Count - 1)] / 7), 2)))];

    /// <summary>
    /// Works out the months of <paramref name="basis"/> for an item at a warehouse, on the plan <paramref name="source"/> reads, of
    /// <paramref name="day"/>; with the safety stock where the item needs one and it is like another.
    /// </summary>
    /// <exception cref="ArgumentException">The basis is not whole, or the other item has no forecast of its own.</exception>
    public static ForecastDraft Of(
        Sources source, DateOnly day, string item, string warehouse, DateOnly from, DateOnly to, ForecastBasis basis, SafetyParams safety, ForecastParams forecast, CargoRules cargo)
    {
        IReadOnlyList<DateOnly> months = MonthsOf(from, to);
        if (basis.Method == ForecastBasis.Total)
            return new(Spread(basis.Pieces ?? throw new ArgumentException("Say how many pieces in all."), months, basis.Shape ?? ForecastBasis.Even));
        DateOnly begins = WeeklyDemand.MondayOf(day).AddDays(7);
        if (basis.Method == ForecastBasis.ByMethod) return new(Scaled(ForecastTrials.By(source, day, item, warehouse, basis.Statistic, forecast), begins, months, 1));
        if (basis.Method != ForecastBasis.Like) throw new ArgumentException($"A forecast is worked out {ForecastBasis.Like} another item, from a {ForecastBasis.Total} or by a {ForecastBasis.ByMethod}, not by {basis.Method}.");
        (string like, string at) = (basis.ITEMNUM?.Trim() ?? "", basis.Warehouse?.Trim() ?? "");
        if (like == "" || at == "") throw new ArgumentException("Say which item it is like, and at which warehouse.");
        if (basis.Ratio is not double ratio || !double.IsFinite(ratio) || ratio <= 0) throw new ArgumentException("Say how much of the other item's: 1 is as much, 0.5 half.");
        if (source.Table(ForecastTable.Name, "ITEMNUM", "Warehouse", "ForecastModel", "ForecastSeriesJSON", "StatisticSeriesJSON").AsQueryable<Kept>()
                .Where(f => f.ITEMNUM == like && f.Warehouse == at).ToList().FirstOrDefault() is not Kept kept)
            throw new ArgumentException($"Item {like} has no forecast at warehouse {at}: it was never ordered there. Choose one that sells.");
        // By its history: what a planner made of it is for its own reasons.
        double[] weeks = JsonSerializer.Deserialize<double[]>(kept.StatisticSeriesJSON ?? kept.ForecastSeriesJSON)!;
        if (kept.ForecastModel == DemandForecast.Empty || weeks.Sum() <= 0)
            throw new ArgumentException($"Item {like} sells too seldom at warehouse {at} to have a forecast of its own: choose one that sells.");
        IReadOnlyList<MonthPieces> scaled = Scaled(weeks, begins, months, ratio);
        if (!NeedsSafety(ClassOf(source, item, warehouse))) return new(scaled);
        (double? stock, string why) = Safety(source, day, item, warehouse, like, at, ratio, safety, forecast, cargo);
        return new(scaled, stock, why);
    }

    /// <summary>
    /// The safety stock of an item that sells as another does, so many times as much: the formula on the other's weeks times
    /// <paramref name="ratio"/>, over the item's own lead time and by its own cost. Where another warehouse supplies it, over
    /// the whole chain: the source keeps none for it.
    /// </summary>
    private static (double?, string) Safety(
        Sources source, DateOnly day, string item, string warehouse, string like, string at, double ratio, SafetyParams settings, ForecastParams forecast, CargoRules cargo)
    {
        if (ClassOf(source, like, at) is not DemandClass other) return (null, $"item {like} is not classified");
        RouteMasters masters = source.Routes(cargo) with { NeverFly = Cargo.NeverFly(source.Goods(), cargo) };
        long lead = 0;
        for (string? here = warehouse; here != null;)
        {
            if (SmartMrp.PlannedLeads(new[] { new ItemPlace(item, here) }.AsPolarsQueryable(), masters).ToList().Single().LeadDays is not long days)
                return (null, $"no route with a lead time brings it to warehouse {here}: there is no time to cover");
            lead += days;
            string to = here;
            string[] from = [.. source.Network.Where(l => l.ToWarehouse == to).Select(l => l.FromWarehouse)];
            here = from.Length == 0 ? null : source.WarehouseItems().Where(w => w.ITEMNUM == item && from.Contains(w.Warehouse)).Select(w => w.Warehouse).ToList().FirstOrDefault();
        }
        // The other's weeks, what it took over from those it replaced among them, as orders of the item's.
        DemandLine[] lines = [.. WeeklyDemand.Of(source.Lines(), source.Replacements(), day).Where(w => w.ITEMNUM == like && w.Warehouse == at).ToList()
            .Select(w => new DemandLine(item, warehouse, w.Week, w.Quantity * ratio))];
        if (lines.Length == 0) return (null, $"item {like} has no weeks of its own");
        ItemSafety found = SafetyStock.Of(
            lines.AsPolarsQueryable(), Array.Empty<Replacement>().AsPolarsQueryable(), new[] { other with { ITEMNUM = item, Warehouse = warehouse } }.AsPolarsQueryable(),
            source.Costs().Where(c => c.ITEMNUM == item), new[] { new WarehouseItem(item, warehouse, lead, null) }.AsPolarsQueryable(), day, settings, forecast).ToList().Single();
        return found.RecommendedServiceLevel is double level
            ? (found.DynamicSafetyStock, string.Create(CultureInfo.InvariantCulture, $"as item {like}'s weeks vary, × {ratio:0.###}, over {lead} days, for {level:P0} of the time"))
            : (null, $"item {like} has no safety stock by its own demand");
    }
}
