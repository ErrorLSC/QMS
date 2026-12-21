using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Accounts;
using QMS.Core.Demand;
using QMS.Core.Storage;

namespace QMS.Core.Runs;

/// <summary>The cuts a backtest may be made of: the first there are orders and deliveries before, the last that has a whole week after it, and how many there are four weeks apart.</summary>
public sealed record BacktestRange(DateOnly DataDay, DateOnly Earliest, DateOnly Latest)
{
    /// <summary>The weeks from one cut to the next.</summary>
    public const int Step = 4;

    /// <summary>The weeks of history the first cut takes: a quarter, which the naive forecast is the mean of.</summary>
    public const int HistoryWeeks = 13;

    /// <summary>How many cuts end with <paramref name="last"/>.</summary>
    public int CutsTo(DateOnly last) => last < Earliest ? 0 : (last.DayNumber - Earliest.DayNumber) / (7 * Step) + 1;

    /// <summary>The range of orders from <paramref name="first"/> to <paramref name="last"/>; its cuts are Sundays.</summary>
    /// <param name="delivered">
    /// The first delivery. Before it no route has a lead time: the items would all be measured over one week, without a safety
    /// stock to judge, and count in the forecast error all the same.
    /// </param>
    public static BacktestRange Of(DateOnly first, DateOnly last, DateOnly delivered)
    {
        DateOnly history = WeeklyDemand.MondayOf(first).AddDays(7 * HistoryWeeks + 6), routes = WeeklyDemand.MondayOf(delivered).AddDays(6);
        // The last whole week's Monday: the week after a cut is to be whole, as Backtest.At measures it.
        DateOnly whole = last.DayOfWeek == DayOfWeek.Sunday ? WeeklyDemand.MondayOf(last) : WeeklyDemand.MondayOf(last).AddDays(-7);
        return new(last, history > routes ? history : routes, whole.AddDays(-1));
    }
}

/// <summary>
/// The backtests: begun by a manager, in the background, and what they found for everyone to see. They write nothing to the
/// lake, yet take its turn (<see cref="LakeJobs"/>): a planning run beside one would have less of the machine, and the
/// loading of its trucks is given a time, not a number of steps.
/// </summary>
public sealed class BacktestDesk(PlanLake lake, RunDesk runs, BacktestStore store, RunSettings settings)
{
    private SafetyCalibrations Calibrations => new(settings.Overrides);

    /// <summary>The calibration factors in force, and whether the settings have changed since the backtest they came from: then they were fitted to another formula.</summary>
    public (CalibrationSet? Set, bool Stale) Calibration()
    {
        CalibrationSet? set = Calibrations.Now();
        if (set?.Backtest is not long id || store.Find(id) is not BacktestResult from) return (set, false);
        return (set, !Same(from.Basis, BacktestBasis.Of(settings.Config())));
    }

    /// <summary>
    /// Puts in force the factors backtest <paramref name="id"/> offers (<see cref="SafetyCalibration.Offered"/>) in place of
    /// any before; the groups it offers none are 1 again. Refused where the settings have changed since it was made.
    /// </summary>
    public string? Adopt(Person by, long id) => by.Lacks(Right.Calibration) ?? RunDesk.Try(() =>
    {
        BacktestResult found = store.Find(id) ?? throw new InvalidOperationException($"Backtest {id} does not exist.");
        if (found.Report.Safety?.Calibration is not List<CalibrationGroup> groups) throw new InvalidOperationException($"Backtest {id} offers no calibration. Run the safety stock policies analysis.");
        if (!Same(found.Basis, BacktestBasis.Of(settings.Config())))
            throw new InvalidOperationException($"The settings have changed since backtest {id} was run. Run the safety stock policies analysis again.");
        List<GroupFactor> offered = SafetyCalibration.Offered(groups);
        if (offered.Count == 0) throw new InvalidOperationException($"Backtest {id} offers no calibration factor.");
        Calibrations.Set(id, offered, by.Login);
    });

    /// <summary>Ends the calibration: every group's factor is 1 again.</summary>
    public string? EndCalibration(Person by) => by.Lacks(Right.Calibration) ?? RunDesk.Try(() =>
    {
        if (Calibrations.Factors().Count == 0) throw new InvalidOperationException("No calibration factors are in force.");
        Calibrations.Set(null, [], by.Login);
    });

    /// <summary>Whether two backtests were made by the same formula: the safety stock factor and the calibration apart, which the fit leaves out.</summary>
    private static bool Same(BacktestBasis a, BacktestBasis b) =>
        System.Text.Json.JsonSerializer.Serialize(a with { SafetyFactor = 0, Calibration = null }) == System.Text.Json.JsonSerializer.Serialize(b with { SafetyFactor = 0, Calibration = null });

    /// <summary>A year of cuts, four weeks apart: one to three minutes by the analysis.</summary>
    public const int UsualCuts = 13;

    public const int MostCuts = 26;

    /// <summary>The backtests, the newest first.</summary>
    public List<BacktestRun> List() => store.List();

    public BacktestResult? Find(long id) => store.Find(id);

    private sealed record Ordered(DateOnly LODTE);

    private sealed record Delivered(DateOnly ActualDeliveryDate);

    /// <summary>The cuts the imported data allow; null where none are imported, or too few weeks.</summary>
    public BacktestRange? Range()
    {
        if (!lake.Has("DEMANDHISTORY_RAW") || !lake.Has("PO_DELIVERY_HISTORY_RAW")) return null;
        LakeWarehouse warehouse = new(lake);
        using DataFrame orders = warehouse.Read("DEMANDHISTORY_RAW", "LODTE"), deliveries = warehouse.Read("PO_DELIVERY_HISTORY_RAW", "ActualDeliveryDate");
        if (orders.IsEmpty || deliveries.IsEmpty) return null;
        IQueryable<Ordered> days = orders.AsQueryable<Ordered>();
        BacktestRange range = BacktestRange.Of(days.Min(o => o.LODTE), days.Max(o => o.LODTE), deliveries.AsQueryable<Delivered>().Min(d => d.ActualDeliveryDate));
        return range.Latest < range.Earliest ? null : range;
    }

    /// <summary>Starts a backtest of the data imported, by the settings the plan is made with.</summary>
    /// <param name="analysis">One of <see cref="BacktestStudy.Kinds"/>.</param>
    /// <param name="cutoffs">How many cuts; null for <see cref="UsualCuts"/>, or as many as there are.</param>
    /// <param name="last">The last cut, a Sunday; null for the latest.</param>
    public (LakeJob? Started, string? Refusal) Run(Person by, string analysis, int? cutoffs = null, DateOnly? last = null)
    {
        if (by.Lacks(Right.Backtest) is string no) return (null, no);
        DateOnly[] cuts = [];
        DateOnly dataDay = default;
        if (RunDesk.Try(() => (cuts, dataDay) = Cuts(analysis, cutoffs, last)) is string refusal) return (null, refusal);
        return runs.Start(LakeJobs.Backtest, Named(analysis), by, null, null, (job, file) =>
        {
            if (Range()?.DataDay != dataDay) throw new InvalidOperationException("The imported data have changed since. Start the backtest again.");
            using PastInputs inputs = new(file);
            int at = 0, of = cuts.Length * BacktestStudy.Runs(analysis);
            BacktestReport report = BacktestStudy.Of(analysis, inputs.Data, cuts, dataDay, file.ForecastParams, file.SafetyParams, (what, cut) => job.Step(++at, of, $"{what}, cutoff {cut:yyyy-MM-dd}"));
            store.Add(job.Job, analysis, cuts, dataDay, BacktestBasis.Of(file), report);
            return $"{cuts.Length} cutoff {(cuts.Length == 1 ? "date" : "dates")} evaluated, {cuts[0]:yyyy-MM-dd} to {cuts[^1]:yyyy-MM-dd}.";
        });
    }

    /// <exception cref="InvalidOperationException">There are no such cuts, or the data are not to be relied on.</exception>
    private (DateOnly[] Cuts, DateOnly DataDay) Cuts(string analysis, int? cutoffs, DateOnly? last)
    {
        int least = BacktestStudy.LeastCuts(analysis), asked = cutoffs ?? UsualCuts;
        if (!BacktestStudy.Kinds.Contains(analysis)) throw new InvalidOperationException($"The analysis '{analysis}' does not exist.");
        if (runs.Last(LakeJobs.Import) is { Interrupted: true }) throw new InvalidOperationException("The last data import was interrupted and the data may be incomplete. Repeat the import before running a backtest.");
        if (Range() is not BacktestRange range) throw new InvalidOperationException("The imported order and delivery history is too short for a backtest.");
        if (asked < least || asked > MostCuts) throw new InvalidOperationException($"The number of cutoff dates must be between {least} and {MostCuts}.");
        DateOnly end = last ?? range.Latest;
        if (end.DayOfWeek != DayOfWeek.Sunday) throw new InvalidOperationException($"A cutoff date must be a Sunday. {end:yyyy-MM-dd} is a {end.DayOfWeek}.");
        if (end > range.Latest) throw new InvalidOperationException($"The last cutoff date cannot be later than {range.Latest:yyyy-MM-dd}: a complete week of demand must follow it.");
        int there = range.CutsTo(end), count = cutoffs ?? Math.Min(asked, there);
        if (count > there || there < least)
            throw new InvalidOperationException($"The order and delivery history allows {there} cutoff {(there == 1 ? "date" : "dates")} up to {end:yyyy-MM-dd}; {Math.Max(count, least)} {(Math.Max(count, least) == 1 ? "is" : "are")} required.");
        return ([.. Enumerable.Range(0, count).Select(i => end.AddDays(-7 * BacktestRange.Step * (count - 1 - i)))], range.DataDay);
    }

    /// <summary>An analysis as the pages name it.</summary>
    public static string Named(string analysis) => analysis switch
    {
        BacktestStudy.Plan => "Forecast and safety stock",
        BacktestStudy.Consumption => "Forecast consumption",
        BacktestStudy.Safety => "Safety stock policies",
        _ => analysis,
    };
}
