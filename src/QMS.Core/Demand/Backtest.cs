using Polars.CSharp;
using Polars.CSharp.Linq;

namespace QMS.Core.Demand;

/// <summary>A change of an item's lead time in IWI (CHANGELOG_IWI): <paramref name="WLEAD"/> what it was until then (null: not set).</summary>
public sealed record LeadTimeChange(string ITEMNUM, string Warehouse, DateTime CHANGE_DATE, long? WLEAD);

/// <summary>
/// What the backtest reads: the orders and the master data, today's; with <paramref name="LeadsAt"/>, the lead time each
/// item is planned by at a cut (its route's, from the deliveries up to it: <see cref="WarehouseItemsAt"/>); without it,
/// IWI's, as they were at each cut where <paramref name="LeadTimeChanges"/> are given.
/// </summary>
/// <param name="Lines">The history the chain is made of at each cut, on the day the run counts demand on (<see cref="DemandDate"/>).</param>
/// <param name="Orders">
/// The order lines with both dates, the demand that came by the day wanted: what every forecast is measured against,
/// whatever day its history counts on; without them, <paramref name="Lines"/> as they are dated.
/// </param>
public sealed record BacktestData(
    IQueryable<DemandLine> Lines, IQueryable<Replacement> Replacements, IQueryable<ItemMaster> Items, IQueryable<ItemCost> Costs,
    IQueryable<WarehouseItem> WarehouseItems, IQueryable<LeadTimeChange>? LeadTimeChanges = null, Func<DateOnly, IQueryable<ItemLead>>? LeadsAt = null,
    IQueryable<OrderLine>? Orders = null)
{
    /// <summary>The demand that came: <see cref="Orders"/>, or the <see cref="Lines"/> as ordered and wanted on their day.</summary>
    public IQueryable<OrderLine> Came => Orders ?? Lines.Select(l => new OrderLine(l.ITEMNUM, l.Warehouse, l.Date, l.Date, l.LQORD, "", ""));

    /// <summary>
    /// IWI's items as they were at the end of <paramref name="cut"/>: an item's lead time is what its first change after
    /// the cut changed (a forward as-of join, by item), or today's where it has not changed since. Today's without the
    /// changes; safety stock set by hand is today's always (its changes are not logged).
    /// </summary>
    public IQueryable<WarehouseItem> WarehouseItemsAt(DateOnly cut)
    {
        if (LeadsAt != null)
            return
                from w in WarehouseItems
                join l in LeadsAt(cut) on new { w.ITEMNUM, w.Warehouse } equals new { l.ITEMNUM, l.Warehouse }
                select new WarehouseItem(w.ITEMNUM, w.Warehouse, l.LeadDays, w.WSAFE);
        if (LeadTimeChanges == null) return WarehouseItems;
        DateTime after = cut.AddDays(1).ToDateTime(TimeOnly.MinValue);
        return WarehouseItems.JoinAsOf(
            LeadTimeChanges, w => after, c => c.CHANGE_DATE, w => new { w.ITEMNUM, w.Warehouse }, c => new { c.ITEMNUM, c.Warehouse },
            (w, c) => new WarehouseItem(w.ITEMNUM, w.Warehouse, c == null ? w.WLEAD : c.WLEAD, w.WSAFE), strategy: AsofStrategy.Forward);
    }
}

/// <summary>The settings the chain runs with at each cut; null for the defaults.</summary>
public sealed record BacktestSettings(ClassifierParams? Classifier = null, ForecastParams? Forecast = null, SafetyParams? Safety = null)
{
    /// <summary>The weeks whose mean demand is the naive forecast to compare with.</summary>
    public int NaiveWeeks { get; init; } = 13;

    /// <summary>
    /// A forecast method (a demand type, as <see cref="DemandForecast.Weeks"/> takes it, or <see cref="MlForecast.Method"/>)
    /// to forecast every item by, active, in place of its own; null for its own. The rows keep the item's own type, and its
    /// safety stock is its own.
    /// </summary>
    public string? ForecastMethod { get; init; }

    /// <summary>
    /// Whether the items the forecast starts cold by their own classification (Single Demand, New Item, Dormant, Inactive)
    /// are forecast 0 whatever the <see cref="ForecastMethod"/>, as their own method does: the method then forecasts only
    /// the active types.
    /// </summary>
    public bool ColdStartZero { get; init; }

    /// <summary>
    /// Where set, the safety stock is learnt (<see cref="MlSafety"/>, with these settings) in place of the formula's: the
    /// quantile of the demand over the lead time at the item's service level, less the forecast over it, 0 at least.
    /// </summary>
    public MlSafetyParams? LearntSafety { get; init; }

    /// <summary>
    /// Whether the orders known at the cut consume its forecast (<see cref="ForecastConsumption"/>, by the forecast's
    /// settings): what is planned over the lead time is then the net forecast and the known orders wanted in it, as MRP
    /// plans the net forecast with the orders in the stock.
    /// </summary>
    public bool ConsumeForecast { get; init; }

    /// <summary>The settings of <see cref="MlForecast"/>, where it is the <see cref="ForecastMethod"/>; null for the defaults.</summary>
    public MlParams? Ml { get; init; }

    /// <summary>
    /// Forecast methods in place of the demand types' own, by type (as <see cref="DemandForecast.Weeks"/> takes them),
    /// before the forecast's own <see cref="ForecastParams.MethodsByType"/>; items keep their activity, so Dormant and
    /// Inactive ones still have none. Their safety stock is their own.
    /// </summary>
    public IReadOnlyDictionary<string, string>? MethodsByType { get; init; }
}

/// <summary>
/// An item at a cut: how it was classified, its forecast, the naive forecast and its actual demand over its lead time
/// (wanted in those weeks), of it <paramref name="Known"/> what was on order at the cut already, and whether the forecast
/// and the safety stock covered that demand. <paramref name="ServiceLevel"/> is null where no safety stock is computed
/// (Single, New, Dormant, Inactive), and for an item without a lead time: with no route to take it is not ordered, and
/// has no safety stock to judge (its demand is measured over one week).
/// </summary>
public sealed record BacktestRow(
    DateOnly Cut, string ITEMNUM, string Warehouse, string DemandType, string ActivityLevel, long LeadWeeks, double Forecast, double Naive,
    double Actual, double Known, double? ServiceLevel, double SafetyStock, bool Covered);

/// <summary>An order line as the backtest sets it at a cut: in the history (<paramref name="Came"/> false) or in what came after, <paramref name="Step"/> weeks after the cut's.</summary>
internal sealed record CutLine(string ITEMNUM, string Warehouse, int Step, double LQORD, bool Came, bool Known);

/// <summary>The weeks an item is measured over at a cut; <paramref name="Known"/> is false where it has no lead time, and they are one.</summary>
internal sealed record CutLead(string ITEMNUM, string Warehouse, int Weeks, bool Known);

/// <summary>
/// Measures the forecast and the safety stock against what happened: at each cut, the chain runs on the orders up to it
/// (classification, forecast, safety stock), and its forecast over each item's lead time is set against the demand of
/// those weeks.
/// </summary>
/// <remarks>
/// <para>
/// A cut should be a Sunday, so that its week is whole and the lead time starts on the next Monday. An item is measured
/// at a cut only if its lead time ends within the data, in its last whole week: long lead times are measured at early
/// cuts only. The lead time counts in weeks begun, as in MRP and the safety stock; the forecast over it is MRP's,
/// beyond the forecast's weeks its last again.
/// </para>
/// <para>
/// The actual demand is uncapped, and a replaced item's goes where it went at the cut: to the replacement the forecast
/// was made for. Lead times are IWI's as they were at the cut where their changes are logged
/// (<see cref="BacktestData.WarehouseItemsAt"/>); the other master data are today's: safety stock set by hand (IWI), costs
/// and replacement flags (IIM) and replacements (DPS) were what they were at the cut only as far as they have not
/// changed since.
/// </para>
/// <para>
/// The Python version (ForecastEvaluator) cut once, set the forecast of four weeks against the demand of four weeks that
/// began with the cut's own, counted it once in the history and once in what came after, and weighed errors, trends and
/// coverage into a score.
/// </para>
/// </remarks>
public static class Backtest
{
    /// <summary>The items measured at <paramref name="cut"/>, from the data up to <paramref name="dataEnd"/>.</summary>
    /// <param name="classes">The classification at the cut (<see cref="DemandClassification.Of"/>), computed once by the caller.</param>
    /// <param name="learnt">
    /// Where the <see cref="BacktestSettings.ForecastMethod"/> is <see cref="MlForecast.Method"/>: its forecast at the cut
    /// (<see cref="MlForecast.Weeks"/>), which the caller trains, keeps and disposes; <see cref="Run"/> does.
    /// </param>
    /// <param name="quantiles">
    /// Where <see cref="BacktestSettings.LearntSafety"/> is set: the learnt quantiles at the cut (<see cref="MlSafety.Quantiles"/>),
    /// which the caller trains, keeps and disposes; <see cref="Run"/> does.
    /// </param>
    /// <exception cref="ArgumentException">The cut is not a Sunday, or a learnt forecast or safety stock is missing or not asked for.</exception>
    public static IQueryable<BacktestRow> At(
        BacktestData data, IQueryable<DemandClass> classes, DateOnly cut, DateOnly dataEnd, BacktestSettings? settings = null,
        IQueryable<ForecastWeek>? learnt = null, IQueryable<LeadQuantile>? quantiles = null)
    {
        if (cut.DayOfWeek != DayOfWeek.Sunday) throw new ArgumentException($"A cut ends a week: {cut} is a {cut.DayOfWeek}.", nameof(cut));
        BacktestSettings p = settings ?? new();
        if ((p.ForecastMethod == MlForecast.Method) != (learnt != null))
            throw new ArgumentException($"The learnt forecast goes with the forecast method {MlForecast.Method} and only with it.", nameof(learnt));
        if ((p.LearntSafety != null) != (quantiles != null))
            throw new ArgumentException("The learnt quantiles go with the learnt safety stock and only with it.", nameof(quantiles));
        if (p.MethodsByType?.Values.Contains(MlForecast.Method) == true)
            throw new ArgumentException($"{MlForecast.Method} forecasts every item or none: give it as the forecast method.", nameof(settings));
        DateOnly week = WeeklyDemand.MondayOf(cut), naiveFrom = week.AddDays(-7 * (p.NaiveWeeks - 1));
        // The Monday of the last whole week.
        DateOnly lastWeek = dataEnd.DayOfWeek == DayOfWeek.Sunday ? WeeklyDemand.MondayOf(dataEnd) : WeeklyDemand.MondayOf(dataEnd).AddDays(-7);
        int naiveWeeks = p.NaiveWeeks;
        bool coldZero = p.ColdStartZero;
        IQueryable<LeadQuantile> learntStock = quantiles ?? Array.Empty<LeadQuantile>().AsPolarsQueryable();
        IQueryable<WarehouseItem> warehouseItems = data.WarehouseItemsAt(cut);

        var leads =
            from c in classes
            join w in warehouseItems on new { c.ITEMNUM, c.Warehouse } equals new { w.ITEMNUM, w.Warehouse } into found
            from w in found.DefaultIfEmpty()
            let days = w == null ? 0 : w.WLEAD ?? 0
            let weeks = (int)Math.Max(Math.Ceiling(days / 7.0), 1)
            where week.AddDays(7 * weeks) <= lastWeek
            select new CutLead(c.ITEMNUM, c.Warehouse, weeks, w != null && w.WLEAD != null);

        IQueryable<Succession> successors = WeeklyDemand.Successors(data.Lines, data.Replacements, cut);
        // The history up to the cut on the run's day (the naive forecast's weeks), what came after by the day wanted.
        IQueryable<CutLine> dated =
            (from l in data.Lines
             where l.Date >= naiveFrom && l.Date <= cut
             select new CutLine(l.ITEMNUM, l.Warehouse, 0, l.LQORD, false, false))
            .Concat(
                from o in data.Came
                where o.Requested > cut
                select new CutLine(o.ITEMNUM, o.Warehouse, (o.Requested.DayNumber - week.DayNumber) / 7, o.LQORD, true, o.Ordered <= cut));
        var demand =
            from l in dated
            join s in successors on new { l.ITEMNUM, l.Warehouse } equals new { ITEMNUM = s.ITEMNUM_PARENT, s.Warehouse } into found
            from s in found.DefaultIfEmpty()
            select new { ITEMNUM = s == null ? l.ITEMNUM : s.Successor, l.Warehouse, l.Step, l.LQORD, l.Came, l.Known };

        var measured =
            from d in demand
            join w in leads on new { d.ITEMNUM, d.Warehouse } equals new { w.ITEMNUM, w.Warehouse }
            group new { d.Step, d.LQORD, d.Came, d.Known, w.Weeks } by new { d.ITEMNUM, d.Warehouse } into g
            select new
            {
                g.Key.ITEMNUM,
                g.Key.Warehouse,
                Recent = g.Where(x => !x.Came).Sum(x => x.LQORD),
                Actual = g.Where(x => x.Came && x.Step <= x.Weeks).Sum(x => x.LQORD),
                Known = g.Where(x => x.Came && x.Known && x.Step <= x.Weeks).Sum(x => x.LQORD),
            };

        string? method = p.ForecastMethod;
        IQueryable<TypeMethod> instead = (p.MethodsByType ?? new Dictionary<string, string>()).Select(m => new TypeMethod(m.Key, m.Value)).AsPolarsQueryable();
        IQueryable<DemandKind> kinds = method != null
            ? classes.Select(c => new DemandKind(c.ITEMNUM, c.Warehouse, method, "Active"))
            : from c in classes
              join m in instead on c.DemandType equals m.DemandType into mapped
              from m in mapped.DefaultIfEmpty()
              select new DemandKind(c.ITEMNUM, c.Warehouse, m == null ? c.DemandType : m.Method, c.ActivityLevel);
        // A method forced on every item is that method: the forecast's own methods by type do not apply.
        ForecastParams? forecastSettings = method == null ? p.Forecast : (p.Forecast ?? new()) with { MethodsByType = new Dictionary<string, string>() };
        IQueryable<ForecastWeek> forecastWeeks = learnt ?? DemandForecast.Weeks(data.Lines, data.Replacements, kinds, cut, forecastSettings);
        bool consume = p.ConsumeForecast;
        if (consume) forecastWeeks = ForecastConsumption.Of(data.Came, data.Lines, data.Replacements, forecastWeeks, cut, forecastSettings).Weeks;
        IQueryable<LeadDemand> forecast = Mrp.OverLead(forecastWeeks, leads.Select(l => new LeadWindow(l.ITEMNUM, l.Warehouse, l.Weeks)));
        IQueryable<ItemSafety> safeties = SafetyStock.Of(data.Lines, data.Replacements, classes, data.Costs, warehouseItems, cut, p.Safety, p.Forecast);

        return
            from c in classes
            join w in leads on new { c.ITEMNUM, c.Warehouse } equals new { w.ITEMNUM, w.Warehouse }
            join f in forecast on new { c.ITEMNUM, c.Warehouse } equals new { f.ITEMNUM, f.Warehouse } into forecasts
            from f in forecasts.DefaultIfEmpty()
            join m in measured on new { c.ITEMNUM, c.Warehouse } equals new { m.ITEMNUM, m.Warehouse } into happened
            from m in happened.DefaultIfEmpty()
            join s in safeties on new { c.ITEMNUM, c.Warehouse } equals new { s.ITEMNUM, s.Warehouse } into safe
            from s in safe.DefaultIfEmpty()
            join q in learntStock on new { c.ITEMNUM, c.Warehouse } equals new { q.ITEMNUM, q.Warehouse } into quantile
            from q in quantile.DefaultIfEmpty()
            let cold = coldZero && (c.DemandType == "Single Demand" || c.DemandType == "New Item" || c.ActivityLevel == "Dormant" || c.ActivityLevel == "Inactive")
            let within = (f == null || cold ? 0 : f.Within) + (consume && m != null ? m.Known : 0)
            let actual = m == null ? 0 : m.Actual
            let stock = s == null ? 0
                : s.RecommendedServiceLevel != null && q != null ? Math.Max(0, q.Quantity - within)
                : s.DynamicSafetyStock
            orderby c.ITEMNUM, c.Warehouse
            select new BacktestRow(
                cut,
                c.ITEMNUM,
                c.Warehouse,
                c.DemandType,
                c.ActivityLevel,
                w.Weeks,
                within,
                (m == null ? 0 : m.Recent) / naiveWeeks * w.Weeks,
                actual,
                m == null ? 0 : m.Known,
                s == null || !w.Known ? null : s.RecommendedServiceLevel,
                stock,
                actual <= within + stock);
    }

    /// <summary>The items measured at each of <paramref name="cuts"/>, one cut after another.</summary>
    /// <param name="beginning">Told of each cut as it begins.</param>
    public static DataFrame Run(BacktestData data, IEnumerable<DateOnly> cuts, DateOnly dataEnd, BacktestSettings? settings = null, Action<DateOnly>? beginning = null)
    {
        List<DataFrame> parts = [];
        try
        {
            foreach (DateOnly cut in cuts)
            {
                beginning?.Invoke(cut);
                using DataFrame classes = DemandClassification.Of(data.Lines, data.Replacements, data.Items, cut, settings?.Classifier).ToDataFrame();
                IQueryable<DemandClass> classified = classes.AsQueryable<DemandClass>();
                using DataFrame? learnt = settings?.ForecastMethod != MlForecast.Method ? null
                    : MlForecast.Weeks(data.Lines, data.Replacements, data.Costs,
                        classified.Select(c => new DemandKind(c.ITEMNUM, c.Warehouse, MlForecast.Method, "Active")), cut, settings.Ml);
                using DataFrame? safeties = settings?.LearntSafety == null ? null
                    : SafetyStock.Of(data.Lines, data.Replacements, classified, data.Costs, data.WarehouseItemsAt(cut), cut, settings.Safety, settings.Forecast).ToDataFrame();
                using DataFrame? quantiles = safeties == null ? null
                    : MlSafety.Quantiles(data.Lines, data.Replacements, data.Costs, data.WarehouseItemsAt(cut), safeties.AsQueryable<ItemSafety>(), cut, settings!.LearntSafety);
                parts.Add(At(data, classified, cut, dataEnd, settings, learnt?.AsQueryable<ForecastWeek>(), quantiles?.AsQueryable<LeadQuantile>()).ToDataFrame());
            }
            return DataFrame.Concat(parts);
        }
        finally
        {
            foreach (DataFrame part in parts) part.Dispose();
        }
    }

    /// <summary>
    /// The measures of <paramref name="rows"/> by demand type and in all: the weighted absolute error of the forecast and of
    /// the naive one, and the bias, relative to the actual demand; of the items with a safety stock, the share whose
    /// demand the forecast and the stock covered, against the service level they aimed at, and the stock relative to the
    /// demand.
    /// </summary>
    public static List<BacktestSummary> Summary(IQueryable<BacktestRow> rows)
    {
        List<BacktestSummary> types = [.. Measure(rows.Select(r => new Grouped(r.DemandType, r))).OrderBy(s => s.Group)];
        return [.. types, .. Measure(rows.Select(r => new Grouped("All", r)))];
    }

    /// <summary>Of the items with a safety stock, the share covered by the service level they aimed at, by the hundredth.</summary>
    public static List<BacktestSummary> ByServiceLevel(IQueryable<BacktestRow> rows) =>
        [.. Measure(
            from r in rows
            where r.ServiceLevel != null
            // Service levels have four places: in hundredths, 0.85 is 85 and not 84.999….
            let band = Math.Floor(Math.Round(r.ServiceLevel!.Value * 10_000) / 100) / 100
            select new Grouped(band.ToString("0.00"), r)).OrderBy(s => s.Group)];

    /// <summary>
    /// The least scale of the safety stock (or with <paramref name="forecast"/>, of the forecast), by steps of
    /// <paramref name="step"/> up to <paramref name="most"/>, at which the items with a safety stock are covered at least as
    /// often as <paramref name="aim"/>, by default the service level they aim at on average; null if none is.
    /// </summary>
    /// <remarks>To be fitted on some cuts and judged on others: fitted and judged on the same, it meets the aim by construction.</remarks>
    public static double? ScaleFor(IQueryable<BacktestRow> rows, double? aim = null, double step = 0.05, double most = 5, bool forecast = false)
    {
        IQueryable<BacktestRow> stocked = rows.Where(r => r.ServiceLevel != null);
        double goal = aim ?? stocked.Average(r => r.ServiceLevel) ?? 0;
        for (int i = 0; i * step <= most + 1e-9; i++)
        {
            double k = Math.Round(i * step, 6);
            double covered = (forecast
                ? stocked.Average(r => (double?)(r.Actual <= k * r.Forecast + r.SafetyStock ? 1 : 0))
                : stocked.Average(r => (double?)(r.Actual <= r.Forecast + k * r.SafetyStock ? 1 : 0))) ?? 0;
            if (covered >= goal) return k;
        }
        return null;
    }

    /// <summary>How often the items with a safety stock were covered, and the service level they aimed at on average (0 where there are none).</summary>
    public sealed record Coverage(double Covered, double Aim);

    public static Coverage CoverOf(IQueryable<BacktestRow> rows)
    {
        IQueryable<BacktestRow> stocked = rows.Where(r => r.ServiceLevel != null);
        return new(stocked.Average(r => (double?)(r.Covered ? 1 : 0)) ?? 0, stocked.Average(r => r.ServiceLevel) ?? 0);
    }

    /// <summary>
    /// <paramref name="rows"/> with their safety stock (or with <paramref name="forecast"/>, their forecast) times
    /// <paramref name="scale"/>, and covered or not.
    /// </summary>
    public static IQueryable<BacktestRow> Scaled(IQueryable<BacktestRow> rows, double scale, bool forecast = false) =>
        forecast
            ? rows.Select(r => new BacktestRow(
                r.Cut, r.ITEMNUM, r.Warehouse, r.DemandType, r.ActivityLevel, r.LeadWeeks, r.Forecast * scale, r.Naive, r.Actual, r.Known, r.ServiceLevel,
                r.SafetyStock, r.Actual <= r.Forecast * scale + r.SafetyStock))
            : rows.Select(r => new BacktestRow(
                r.Cut, r.ITEMNUM, r.Warehouse, r.DemandType, r.ActivityLevel, r.LeadWeeks, r.Forecast, r.Naive, r.Actual, r.Known, r.ServiceLevel,
                r.SafetyStock * scale, r.Actual <= r.Forecast + r.SafetyStock * scale));

    /// <summary>The scale of the safety stock of each demand type with one, by <see cref="ScaleFor"/> on its rows (1 where none is enough).</summary>
    public static Dictionary<string, double> ScalesByType(IQueryable<BacktestRow> rows)
    {
        string[] types = [.. rows.Where(r => r.ServiceLevel != null).Select(r => r.DemandType).Distinct().ToList().Order()];
        return types.ToDictionary(t => t, t => ScaleFor(rows.Where(r => r.DemandType == t)) ?? 1);
    }

    /// <summary><paramref name="rows"/> with their safety stock times their demand type's scale (1 for a type not given), and covered or not.</summary>
    public static IQueryable<BacktestRow> ScaledByType(IQueryable<BacktestRow> rows, IReadOnlyDictionary<string, double> scales)
    {
        IQueryable<TypeScale> given = scales.Select(s => new TypeScale(s.Key, s.Value)).AsPolarsQueryable();
        return
            from r in rows
            join s in given on r.DemandType equals s.DemandType into found
            from s in found.DefaultIfEmpty()
            let scale = s == null ? 1 : s.Scale
            select new BacktestRow(
                r.Cut, r.ITEMNUM, r.Warehouse, r.DemandType, r.ActivityLevel, r.LeadWeeks, r.Forecast, r.Naive, r.Actual, r.Known, r.ServiceLevel,
                r.SafetyStock * scale, r.Actual <= r.Forecast + r.SafetyStock * scale);
    }

    private sealed record TypeScale(string DemandType, double Scale);

    /// <summary>The same measures at each cut, and the share of the demand on order by then: whether they hold over time.</summary>
    public static IQueryable<BacktestCut> ByCut(IQueryable<BacktestRow> rows) =>
        from r in rows
        group r by r.Cut into g
        let actual = g.Sum(r => r.Actual)
        let stocked = g.Where(r => r.ServiceLevel != null)
        orderby g.Key
        select new BacktestCut(
            g.Key,
            g.Count(),
            actual,
            actual > 0 ? g.Sum(r => Math.Abs(r.Forecast - r.Actual)) / actual : null,
            actual > 0 ? g.Sum(r => Math.Abs(r.Naive - r.Actual)) / actual : null,
            stocked.Count(),
            stocked.Average(r => (double?)(r.Covered ? 1 : 0)),
            stocked.Average(r => r.ServiceLevel),
            actual > 0 ? g.Sum(r => r.Known) / actual : null);

    /// <summary>
    /// The forecast methods compared on every item, by its own demand type, Dormant and Inactive items apart: the WAPE and
    /// bias of each, from <see cref="Run"/> once per method. Besides <paramref name="methods"/>: "Own" (each item's own),
    /// "Naive" (the mean of the last weeks) and "Zero".
    /// </summary>
    public static List<MethodScore> CompareMethods(
        BacktestData data, IEnumerable<DateOnly> cuts, DateOnly dataEnd, IEnumerable<(string Name, BacktestSettings Settings)> methods)
    {
        DateOnly[] at = [.. cuts];
        List<MethodScore> scores = [];
        using (DataFrame own = Run(data, at, dataEnd))
        {
            IQueryable<BacktestRow> rows = own.AsQueryable<BacktestRow>();
            scores.AddRange(Score("Own", rows));
            scores.AddRange(Score("Naive", rows.Select(r => new BacktestRow(
                r.Cut, r.ITEMNUM, r.Warehouse, r.DemandType, r.ActivityLevel, r.LeadWeeks, r.Naive, r.Naive, r.Actual, r.Known, r.ServiceLevel, r.SafetyStock, r.Covered))));
            scores.AddRange(Score("Zero", rows.Select(r => new BacktestRow(
                r.Cut, r.ITEMNUM, r.Warehouse, r.DemandType, r.ActivityLevel, r.LeadWeeks, 0, r.Naive, r.Actual, r.Known, r.ServiceLevel, r.SafetyStock, r.Covered))));
        }
        foreach (var (name, settings) in methods)
        {
            using DataFrame forced = Run(data, at, dataEnd, settings);
            scores.AddRange(Score(name, forced.AsQueryable<BacktestRow>()));
        }
        return scores;
    }

    /// <summary>The scores by type, idle apart, and over all active items and over all items.</summary>
    private static IEnumerable<MethodScore> Score(string method, IQueryable<BacktestRow> rows)
    {
        var labelled =
            from r in rows
            let idle = r.ActivityLevel == "Dormant" || r.ActivityLevel == "Inactive"
            select new Grouped(idle ? r.DemandType + " (idle)" : r.DemandType, r);
        return [
            .. Scores(method, labelled),
            .. Scores(method, labelled.Where(x => x.Row.ActivityLevel != "Dormant" && x.Row.ActivityLevel != "Inactive").Select(x => new Grouped("All active", x.Row))),
            .. Scores(method, rows.Select(r => new Grouped("All", r))),
        ];
    }

    private static IEnumerable<MethodScore> Scores(string method, IQueryable<Grouped> rows) =>
        from x in rows
        group x.Row by x.Group into g
        let actual = g.Sum(r => r.Actual)
        select new MethodScore(
            method, g.Key, g.Count(), actual, actual > 0 ? g.Sum(r => Math.Abs(r.Forecast - r.Actual)) / actual : null,
            actual > 0 ? g.Sum(r => r.Forecast - r.Actual) / actual : null);

    private sealed record TypeMethod(string DemandType, string Method);

    private sealed record Grouped(string Group, BacktestRow Row);

    private static IEnumerable<BacktestSummary> Measure(IQueryable<Grouped> rows) =>
        from x in rows
        group x.Row by x.Group into g
        let actual = g.Sum(r => r.Actual)
        let stocked = g.Where(r => r.ServiceLevel != null)
        select new BacktestSummary(
            g.Key,
            g.Count(),
            actual,
            actual > 0 ? g.Sum(r => Math.Abs(r.Forecast - r.Actual)) / actual : null,
            actual > 0 ? g.Sum(r => r.Forecast - r.Actual) / actual : null,
            actual > 0 ? g.Sum(r => Math.Abs(r.Naive - r.Actual)) / actual : null,
            stocked.Count(),
            stocked.Average(r => (double?)(r.Covered ? 1 : 0)),
            stocked.Average(r => r.ServiceLevel),
            actual > 0 ? stocked.Sum(r => r.SafetyStock) / actual : null);
}

/// <summary>
/// The measures of a group of backtest rows. Errors and stock are relative to the group's actual demand: WAPE is the sum
/// of absolute errors over it, Bias the sum of errors (above 0: too much forecast).
/// </summary>
public sealed record BacktestSummary(
    string Group, long Rows, double Actual, double? Wape, double? Bias, double? NaiveWape, long Stocked, double? Coverage, double? TargetService,
    double? StockToDemand);

/// <summary>The measures of one cut, as <see cref="BacktestSummary"/> has them; <paramref name="Known"/> is the share of the demand on order at the cut already.</summary>
public sealed record BacktestCut(
    DateOnly Cut, long Rows, double Actual, double? Wape, double? NaiveWape, long Stocked, double? Coverage, double? TargetService, double? Known);

/// <summary>A forecast method's WAPE and bias on the items of a group.</summary>
public sealed record MethodScore(string Method, string Group, long Rows, double Actual, double? Wape, double? Bias);
