using QMS.Core.Accounts;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Decisions;
using QMS.Core.Route;
using QMS.Core.Runs;
using QMS.Core.Scenarios;
using QMS.Core.Storage;

namespace QMS.Web;

/// <summary>The stores the pages work on, and the settings file their runs take: the one the command line reads (Qms:Settings).</summary>
public sealed record RunSettings(string Lake, string Overrides, string? File)
{
    /// <summary>The settings file's, on the pages' own lake and planners' file.</summary>
    /// <exception cref="InvalidOperationException">There is none.</exception>
    public QmsConfig Config()
    {
        if (File is not string file || !System.IO.File.Exists(file))
            throw new InvalidOperationException($"Settings file {File ?? "(Qms:Settings)"} not found. The web application uses the same file as the command line.");
        QmsConfig read = QmsConfig.Load(file);
        return read with { Lake = new(Lake, read.Lake?.Review), Overrides = new(Overrides) };
    }
}

/// <summary>A scenario's run started from a page: how far it is, then when it <paramref name="Ended"/> and why it failed, if it did.</summary>
public sealed record RunState(long Scenario, string Name, int Step, int Of, string Doing, DateTime Since, DateTime? Ended = null, string? Failure = null);

/// <summary>A scenario as its page shows it: its cells, its run, the tables published anew since, and its figures where they are those of its cells and of the plan now published.</summary>
public sealed record ScenarioBook(Scenario Scenario, List<KeptOverlay> Cells, List<RoutePriority> Priorities, List<ForecastAdjustment> Forecasts, ScenarioRun? Run, List<string> Moved, List<KpiComparison>? Figures)
{
    public List<ForecastEntry> Foreseen { get; } = ForecastEntry.Of(Forecasts);

    public int Entries => Cells.Count + Priorities.Count + Foreseen.Count;

    /// <summary>Whether something of it stays in production for as long as the planner says once published; a forecast does until its last month is over.</summary>
    public bool Lasts => Priorities.Count > 0 || Cells.Any(c => Overlays.Overrides(c.Overlay));
}

/// <summary>A forecast to take into a scenario, month by month, with what it was worked out from (null: by hand) and the safety stock of a new product.</summary>
public sealed record NewForecast(string Item, string Warehouse, IReadOnlyList<MonthPieces> Months, ForecastBasis? Basis, double? Safety, string? Reason, string? Note);

/// <summary>A vendor and the modes it ships by.</summary>
public sealed record VendorChoice(string Code, string? Name, IReadOnlyList<string> Modes);

/// <summary>What the entry form offers to choose from.</summary>
public sealed record InputChoices(List<VendorChoice> Vendors, List<(string Code, string? Name)> Warehouses, List<DateOnly> Months);

/// <summary>A month of an item's forecast in the published plan: by its history, and as planned; not <paramref name="Whole"/> where the plan has only some of its days.</summary>
public sealed record MonthOutlook(DateOnly Month, double Statistic, double Planned, bool Whole);

/// <summary>Something a published scenario left in production (<paramref name="Kind"/>): an override, a route priority or a forecast.</summary>
public sealed record Standing(long Id, string Kind, string What, string Subject, string Value, string? Why, string Scenario, DateOnly From, DateOnly Until, DateOnly? EndedOn, string? EndNote)
{
    /// <summary>The records it is of: a forecast has one for each run of months alike.</summary>
    public IReadOnlyList<long> Ids { get; init; } = [Id];

    /// <summary>How it goes: what a forecast sold of what it said, and what follows it.</summary>
    public string? Progress { get; init; }

    public const string Override = "override", Priority = "priority", Forecast = "forecast";

    public bool ValidOn(DateOnly day) => From <= day && day <= Until && (EndedOn is not DateOnly ended || day < ended);

    /// <summary>Whether a plan of <paramref name="day"/> or later may still take it.</summary>
    public bool Open(DateOnly day) => day <= Until && (EndedOn is not DateOnly ended || day < ended);
}

/// <summary>
/// What the Input pages do: scenarios made, given cells, run in the background, published, and what they left in production
/// ended. One for everyone: a run goes on when its page is left, and there is one at a time, for it takes the whole machine.
/// </summary>
public sealed class ScenarioDesk(PlanLake lake, ScenarioStore scenarios, ProductionOverrides production, ChangeRequests requests, InputReasons reasons, PlannerDesk desk, InactiveItems inactive, RunSettings settings)
{
    private readonly Lock _gate = new();
    private bool _working;

    /// <summary>Scenarios, or what they left in production, changed on this server.</summary>
    public event Action? Changed;

    /// <summary>The run is a step further.</summary>
    public event Action? Progressed;

    /// <summary>The run going on, or the last one; null where none was started since the server was.</summary>
    public RunState? Running { get; private set; }

    public DateOnly? PlanDay() => desk.Days() is [DateOnly day, ..] ? day : null;

    public List<(Scenario Scenario, int Cells, DateOnly? Run)> List() => [.. scenarios.List().Select(s => (s, scenarios.Overlays(s.Id).Count + scenarios.Priorities(s.Id).Count + ForecastEntry.Of(scenarios.Forecasts(s.Id)).Count, scenarios.LastRun(s.Id)?.BaseDay))];

    public List<Reason> Reasons(string use) => reasons.List(use);

    public ScenarioBook? Open(long id)
    {
        if (scenarios.Find($"{id}") is not Scenario scenario) return null;
        ScenarioRun? run = scenarios.LastRun(id);
        bool published = scenario.State == ScenarioStore.PublishedState;
        List<string> moved = run == null || published ? [] : ScenarioLake.Moved(lake, run);
        return new(scenario, scenarios.Overlays(id),
            [.. scenarios.Priorities(id).Select(p => p with { Why = Because(p.Why, $"scenario '{scenario.Name}'") })],
            [.. scenarios.Forecasts(id).Select(f => f with { Why = Because(f.Why, $"scenario '{scenario.Name}'") ?? f.Why })], run, moved,
            run != null && scenario.State == ScenarioStore.Computed && moved.Count == 0 ? ScenarioRuns.Figures(lake, scenario, run.BaseDay) : null);
    }

    private sealed record VendorLine(string VendorCode, string? VendorName, string TransportMode);

    private sealed record Place(string Warehouse);

    public InputChoices Choices()
    {
        LakeWarehouse masters = new(lake);
        using DataFrame vendors = masters.Read("VENDOR_MASTER", "VendorCode", "VendorName", "TransportMode"), places = masters.Read("IWI", "Warehouse");
        Dictionary<string, string> names = lake.WarehouseNames();
        return new(
            [.. vendors.AsQueryable<VendorLine>().ToList().GroupBy(v => v.VendorCode).OrderBy(g => g.Key, StringComparer.Ordinal)
                .Select(g => new VendorChoice(g.Key, g.First().VendorName?.Trim(), [.. g.Select(v => v.TransportMode).Distinct()]))],
            [.. places.AsQueryable<Place>().Distinct().ToList().Select(p => p.Warehouse).Order(StringComparer.Ordinal).Select(w => (w, names.GetValueOrDefault(w)))],
            PlanDay() is DateOnly day ? [.. Enumerable.Range(0, 13).Select(m => First(Ahead(day)).AddMonths(m))] : []);
    }

    /// <summary>The first day the forecast of a plan is of: the Monday after its week.</summary>
    private static DateOnly Ahead(DateOnly day) => WeeklyDemand.MondayOf(day).AddDays(7);

    private static DateOnly First(DateOnly day) => new(day.Year, day.Month, 1);

    private sealed record Series(string ITEMNUM, string Warehouse, string ForecastSeriesJSON);

    private sealed record AdjustedSeries(string ITEMNUM, string Warehouse, string? StatisticSeriesJSON);

    /// <summary>The item's forecast in the published plan, month by month, as it spreads over the days; none where it has none.</summary>
    public List<MonthOutlook> Outlook(string item, string warehouse)
    {
        if (PlanDay() is not DateOnly day || !lake.Has(ForecastTable.Name) || lake.LatestDay(ForecastTable.Name, day, PlanLake.Main) is not DateOnly kept) return [];
        using DataFrame rows = lake.ReadDay(ForecastTable.Name, kept, PlanLake.Main);
        if (rows.AsQueryable<Series>().Where(f => f.ITEMNUM == item && f.Warehouse == warehouse).ToList().FirstOrDefault() is not Series planned) return [];
        // A plan kept before forecasts were adjusted has no statistical one beside it: it is the statistical one.
        string? history = rows.Columns.Contains("StatisticSeriesJSON")
            ? rows.AsQueryable<AdjustedSeries>().Where(f => f.ITEMNUM == item && f.Warehouse == warehouse).ToList().First().StatisticSeriesJSON : null;
        static double[] Weeks(string json) => System.Text.Json.JsonSerializer.Deserialize<double[]>(json)!;
        double[] plan = Weeks(planned.ForecastSeriesJSON), statistic = history == null ? plan : Weeks(history);
        DateOnly first = Ahead(day);
        return [.. Enumerable.Range(0, plan.Length * 7).GroupBy(d => First(first.AddDays(d)))
            .Select(g => new MonthOutlook(g.Key, g.Sum(d => statistic[d / 7] / 7), g.Sum(d => plan[d / 7] / 7), g.Count() == DateTime.DaysInMonth(g.Key.Year, g.Key.Month)))];
    }

    public (Scenario? Made, string? Refusal) Create(Person by, string name, string? note)
    {
        if (by.Lacks(Right.Scenarios) is string no) return (null, no);
        Scenario? made = null;
        string? refusal = Try(() => made = scenarios.Create(name.Trim(), string.IsNullOrWhiteSpace(note) ? null : note.Trim(), by.Login));
        return (made, refusal);
    }

    /// <summary>The store that reads what is published of a day, whatever waits in the draft (a branch no table has), as a run would: the items left out, the overrides in force.</summary>
    private LakeStore Published(DateOnly day) => new(lake, new LakeWarehouse(lake), day, "published-only")
    {
        DemandDate = settings.File is string file && File.Exists(file) ? settings.Config().DemandDate : DemandDate.Requested,
        Inactive = inactive.Now(), Standing = production.ValidOn(day), Manual = production.PrioritiesOn(day),
    };

    /// <summary>What there is to know of an item before its forecast is entered.</summary>
    public ForecastCase Case(string item, string warehouse)
    {
        if (PlanDay() is not DateOnly day) return new([], false, [], "No plan has been published yet. A published plan is required.");
        if (Refused(item, warehouse, DateOnly.MaxValue) is string refusal) return new([], false, [], refusal);
        List<MonthOutlook> outlook = Outlook(item, warehouse);
        using Sources source = new(Published(day));
        if (lake.Has(DemandTypeTable.Name) ? !ForecastBases.NeedsSafety(ForecastBases.ClassOf(source, item, warehouse)) : outlook.Count > 0) return new(outlook, false, [], null);
        return new(outlook, true, Checks(source, day, item, warehouse), null);
    }

    private string? Refused(string item, string warehouse, DateOnly to) =>
        inactive.Now().Any(i => i.ITEMNUM == item && (i.Warehouse == null || i.Warehouse == warehouse)) ? $"Item {item} is excluded from planning. Reinstate it first under Excluded items."
            : ForecastAdjustments.Refusal(lake, item, warehouse, to);

    /// <summary>What to see to of a new product before it can be bought well; nothing where all is there.</summary>
    private List<string> Checks(Sources source, DateOnly day, string item, string warehouse)
    {
        List<string> checks = [];
        if (desk.Quote(day, item, warehouse).Quote is ItemQuote quote)
        {
            if (quote.FromWarehouse is string from) checks.Add($"Supplied by warehouse {from}, where it will also be planned.");
            else if (quote.Routes.Where(r => r.Excluded == null).ToList() is { Count: > 0 } open)
                checks.Add("Available routes: " + string.Join("; ", open.Take(3).Select(r => $"{r.VendorCode} by {r.TransportMode}, {r.LeadDays} days")) + ".");
            else checks.Add("No supply route is available: no vendor is maintained in the ERP, or no lead time is known. The item can be planned but not ordered until a vendor is maintained in the ERP or a lead time is entered here.");
            if (quote.Cargo.GrossKg <= 0) checks.Add("No weight is available. Freight costs are not included.");
            else if (quote.Cargo.WeightSource == Core.Fcl.Cargo.FromGroup) checks.Add("No weight is maintained in the ERP. The median weight of the product group is used.");
        }
        if (!lake.Has("DPS")) return checks;
        string[] before = [.. source.Replacements().Where(r => r.ITEMNUM_CHILD == item && r.TYPE == "1" && r.USING_EXISTING == "Y").Select(r => r.ITEMNUM_PARENT).Distinct().ToList().Order(StringComparer.Ordinal)];
        if (before.Length > 0) checks.Add($"Replaces {string.Join(", ", before)}, which remains planned on its own demand until the first order for the new item. Until then, this forecast is added to that demand; afterwards it replaces it.");
        return checks;
    }

    /// <summary>Works a forecast out of its basis on the plan published, for the planner to look at; or says why it cannot.</summary>
    public (ForecastDraft? Draft, string? Refusal) Draft(string item, string warehouse, DateOnly from, DateOnly to, ForecastBasis basis)
    {
        try
        {
            if (PlanDay() is not DateOnly day) return (null, "No plan has been published yet.");
            QmsConfig file = settings.Config();
            using Sources source = new(Published(day));
            return (ForecastBases.Of(source, day, item, warehouse, from, to, basis, file.SafetyParams, file.ForecastParams, file.CargoRules), null);
        }
        catch (Exception e) when (e is ArgumentException or InvalidOperationException or InvalidDataException) { return (null, Said(e)); }
    }

    /// <summary>The statistical methods on an item, the best first: what each foresees, and how it did of late; or why it cannot be told.</summary>
    public (MethodTrials? Trials, string? Refusal) Trials(string item, string warehouse)
    {
        try
        {
            if (PlanDay() is not DateOnly day) return (null, "No plan has been published yet.");
            using Sources source = new(Published(day));
            return (ForecastTrials.Of(source, day, item, warehouse, settings.Config().ForecastParams), null);
        }
        catch (Exception e) when (e is ArgumentException or InvalidOperationException or InvalidDataException) { return (null, Said(e)); }
    }

    /// <summary>Takes a forecast into the scenario, in place of what it has of those months.</summary>
    public string? Set(Person by, long id, NewForecast f) => by.Lacks(Right.Scenarios) ?? Try(() =>
    {
        if (Refused(f.Item, f.Warehouse, f.Months[^1].Month) is string refusal) throw new ArgumentException(refusal);
        scenarios.SetForecast(id, f.Item, f.Warehouse, f.Months, f.Basis, f.Safety, f.Note, by.Login, f.Reason, lake);
    });

    /// <summary>Works an entry out again from the same basis, on the plan published now: in place of its numbers, and of what was changed in them by hand.</summary>
    public string? Again(Person by, long id, ForecastEntry entry)
    {
        if (entry.Basis is not ForecastBasis basis) return "This forecast was entered manually and cannot be recalculated.";
        (ForecastDraft? draft, string? refusal) = Draft(entry.Item, entry.Warehouse, entry.From, entry.To, basis);
        if (draft == null) return refusal;
        // The reason gives the note its words again: only what was written beside them is the planner's.
        string? words = reasons.List(InputReasons.Forecast, retired: true).FirstOrDefault(r => r.Code == entry.Reason)?.Label;
        string? note = words != null && entry.Why.StartsWith(words + ": ", StringComparison.Ordinal) ? entry.Why[(words.Length + 2)..] : entry.Why;
        return Set(by, id, new NewForecast(entry.Item, entry.Warehouse, draft.Months, basis, draft.Safety ?? entry.Safety, entry.Reason, note));
    }

    public string? Remove(Person by, long id, ForecastEntry entry) => by.Lacks(Right.Scenarios) ?? Try(() => scenarios.UnsetForecasts(id, entry.Item, entry.Warehouse, entry.From, entry.To));

    /// <summary>Sets a cell, or a route priority (<see cref="InputKinds.RoutePriority"/>).</summary>
    public string? Set(Person by, long id, ScenarioOverlay cell) => by.Lacks(Right.Scenarios) ?? Try(() =>
    {
        LakeWarehouse masters = new(lake);
        if (cell.Table != InputKinds.RoutePriority) scenarios.Set(id, [cell], masters, by.Login);
        else if (!long.TryParse(cell.Value, System.Globalization.CultureInfo.InvariantCulture, out long priority)) throw new ArgumentException($"Priority must be a whole number, not '{cell.Value}'.");
        else scenarios.SetPriority(id, cell.ITEMNUM, cell.Warehouse, cell.VendorCode, cell.TransportMode, priority, cell.Note, by.Login, cell.ReasonCode, masters);
    });

    public string? Remove(Person by, long id, ScenarioOverlay cell) => by.Lacks(Right.Scenarios) ?? Try(() => scenarios.Remove(id, [cell]));

    public string? Remove(Person by, long id, RoutePriority p) => by.Lacks(Right.Scenarios) ?? Try(() => scenarios.UnsetPriority(id, p.ITEMNUM, p.Warehouse, p.VendorCode, p.TransportMode));

    /// <summary>The changes published scenarios ask of the ERP, the oldest first: those it has still to take, or the <paramref name="settled"/> too.</summary>
    public List<ChangeRequest> Requests(bool settled) => requests.List(state: settled ? null : ChangeRequests.Pending);

    /// <summary>Asks no longer for a change the ERP has not taken.</summary>
    public string? Withdraw(Person by, long id, string reason, string? note) => by.Lacks(Right.Requests) ?? Try(() => requests.Withdraw(id, by.Login, note, reason));

    /// <summary>The words of a reason, without whose it is, which the pages show apart.</summary>
    private static string? Because(string? why, string whose) => why == null || !why.StartsWith(whose + ": ", StringComparison.Ordinal) ? null : why[(whose.Length + 2)..];

    /// <summary>Starts the scenario's run in the background; what keeps it from starting, else null.</summary>
    public string? Start(Person by, long id)
    {
        if (by.Lacks(Right.Scenarios) is string no) return no;
        if (scenarios.Find($"{id}") is not Scenario scenario) return $"Scenario {id} does not exist.";
        if (!Enter()) return Busy;
        Tell(new(id, scenario.Name, 0, 0, "", DateTime.UtcNow));
        _ = Task.Factory.StartNew(() =>
        {
            string? failure = null;
            try
            {
                ScenarioRuns.Run(settings.Config(), lake, scenarios, id, by.Login, told: p => { if (p.Took == null) Tell(Running! with { Step = p.Number, Of = p.Of, Doing = p.Step }); });
            }
            // Whatever it is, the planner is told: nobody else watches a run in the background.
            catch (Exception e) { failure = Said(e); }
            finally
            {
                // Over and free in one: the next run's state is never taken for this one's.
                lock (_gate) (Running, _working) = (Running! with { Ended = DateTime.UtcNow, Failure = failure }, false);
                Progressed?.Invoke();
                Changed?.Invoke();
            }
        }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
        return null;
    }

    /// <summary>Publishes the scenario's run as the plan of its day; held, or refused, it says why.</summary>
    /// <param name="seen">When the run was made whose figures the planner saw; another since is not published unseen.</param>
    public (ScenarioPublication? Done, string? Refusal) Publish(Person by, long id, int days, DateTime? seen = null)
    {
        if (by.Lacks(Right.Publish) is string no) return (null, no);
        if (!Enter()) return (null, Busy);
        ScenarioPublication? done = null;
        string? refusal;
        try
        {
            if (seen != null && scenarios.LastRun(id)?.RunAt != seen) return (null, "The scenario has been run again since. Review the new results before publishing.");
            refusal = Try(() => done = ScenarioRuns.Publish(settings.Config(), lake, scenarios, id, days, by.Login));
        }
        finally { Leave(); }
        if (done is { Held: false }) desk.Republished(done.Day);
        return (done, refusal);
    }

    /// <summary>Gives the scenario up: kept as a record, its branch dropped.</summary>
    public string? Discard(Person by, long id)
    {
        if (by.Lacks(Right.Scenarios) is string no) return no;
        if (!Enter()) return Busy;
        try
        {
            return Try(() =>
            {
                scenarios.Discard(id);
                ScenarioLake.Drop(lake, scenarios.Find($"{id}")!);
            });
        }
        finally { Leave(); }
    }

    /// <summary>What published scenarios left in production, the newest first.</summary>
    public List<Standing> Production() =>
    [
        .. production.List().Select(o => new Standing(o.Id, Standing.Override, InputKinds.Name(o.Cell), InputKinds.Subject(o.Cell), InputKinds.Value(o.Cell), o.Cell.Note, o.Scenario, o.From, o.Until, o.EndedOn, o.EndNote)),
        .. production.Priorities().Select(p => new Standing(
            p.Id, Standing.Priority, "Route priority", InputKinds.Subject(p.Priority.ITEMNUM, p.Priority.Warehouse, p.Priority.VendorCode, p.Priority.TransportMode), $"{p.Priority.Priority}",
            Because(p.Priority.Why, $"scenario '{p.Scenario}' until {p.Until:yyyy-MM-dd}"), p.Scenario, p.From, p.Until, p.EndedOn, p.EndNote)),
        .. Foreseen(),
    ];

    private List<Standing> Foreseen()
    {
        List<Entered> entries = Entries(production.Forecasts());
        DateOnly? day = PlanDay();
        Dictionary<(string, string), ForecastFollow> follows = day is DateOnly now ? Follows(now, [.. entries.Where(e => e.Any.EndedOn == null && e.Entry.To >= now).Select(e => e.Entry)]) : [];
        return [.. entries.Select(e => new Standing(
            e.Ids[0], Standing.Forecast, "Forecast", e.Entry.Subject, e.Entry.Pieces + (e.Entry.Stock == null ? "" : ", " + e.Entry.Stock), e.Any.Note + (e.Entry.Basis == null ? "" : $" ({e.Entry.Basis.Said})"),
            e.Any.Scenario, e.Any.From, e.Entry.To, e.Any.EndedOn, e.Any.EndNote)
        {
            Ids = e.Ids,
            Progress = e.Any.EndedOn == null && day is DateOnly d && e.Entry.To >= d && follows.TryGetValue((e.Entry.Item, e.Entry.Warehouse), out ForecastFollow? f) ? f.Said(e.Entry, e.Any.From, d) : null,
        })];
    }

    /// <summary>A published forecast as it was entered: its rows put together, and one of them for what they have in common.</summary>
    private sealed record Entered(ForecastEntry Entry, ProductionForecast Any, List<long> Ids);

    /// <summary>As entered: the months of one scenario, ended alike.</summary>
    private static List<Entered> Entries(IEnumerable<ProductionForecast> forecasts) =>
        [.. forecasts.GroupBy(f => (f.ScenarioId, f.From, f.EndedOn, f.EndNote, f.Note))
            .SelectMany(g => ForecastEntry.Of(g.Select(f => f.Forecast with { Why = f.Note })).Select(e => new Entered(e, g.First(),
                [.. g.Where(f => f.Forecast.ITEMNUM == e.Item && f.Forecast.Warehouse == e.Warehouse && f.Forecast.From >= e.From && f.Forecast.To <= e.To).Select(f => f.Id)])))];

    /// <summary>How the planners' forecasts did, those with a month over by the plan published, the newest first; or why it cannot be told.</summary>
    public (ForecastBook? Book, string? Refusal) Scores()
    {
        try
        {
            List<ProductionForecast> all = production.Forecasts();
            if (all.Count == 0 || PlanDay() is not DateOnly day) return (new([], 0), null);
            using Sources source = new(Published(day));
            ILookup<long, ScoredMonth> months = ForecastScores.Of(lake, source, all, day);
            string[] items = [.. all.Select(f => f.Forecast.ITEMNUM).Distinct()];
            Dictionary<string, double?> costs = source.Costs().Where(c => items.Contains(c.ITEMNUM)).ToList().ToDictionary(c => c.ITEMNUM, c => c.ISCST);
            Dictionary<string, string> labels = reasons.List(InputReasons.Forecast, retired: true).ToDictionary(r => r.Code, r => r.Label);
            List<ScoredForecast> scored = [.. Entries(all).Select(e => new ScoredForecast(
                e.Ids[0], e.Entry, e.Any.Scenario, e.Any.Note, labels.GetValueOrDefault(e.Entry.Reason ?? "", "Other"),
                new([.. e.Ids.SelectMany(id => months[id]).OrderBy(m => m.From)]),
                costs.GetValueOrDefault(e.Entry.Item), e.Any.EndedOn == null && e.Entry.To > day))];
            return (new([.. scored.Where(s => s.Score.Months.Count > 0)], scored.Count(s => s.Score.Months.Count == 0 && s.Running)), null);
        }
        catch (Exception e) when (e is ArgumentException or InvalidOperationException or InvalidDataException) { return (null, Said(e)); }
    }

    private sealed record Followed(string ITEMNUM, string Warehouse, string ForecastModel, double Forecast_monthly, double? Statistic_monthly);

    /// <summary>What was ordered of the items since their forecasts, and what their history says of them.</summary>
    private Dictionary<(string, string), ForecastFollow> Follows(DateOnly day, IReadOnlyList<ForecastEntry> entries)
    {
        if (entries.Count == 0 || !lake.Has(ForecastTable.Name) || !lake.Has(DemandTypeTable.Name) || !lake.Has("DEMANDHISTORY_RAW")) return [];
        string[] items = [.. entries.Select(e => e.Item).Distinct()];
        using Sources source = new(Published(day));
        ILookup<(string, string), DemandLine> orders = ForecastScores.Demand(source, items, day);
        using DataFrame forecasts = lake.Published(ForecastTable.Name, day) ?? lake.Shape(ForecastTable.Name);
        Dictionary<(string, string), Followed> said = forecasts.AsQueryable<Followed>().Where(f => items.Contains(f.ITEMNUM)).ToList().ToDictionary(f => (f.ITEMNUM, f.Warehouse));
        return entries.Select(e => (e.Item, e.Warehouse)).Distinct().ToDictionary(k => k, k => new ForecastFollow([.. orders[k]],
            said.GetValueOrDefault(k) is Followed f && f.ForecastModel is not (DemandForecast.ColdStart or DemandForecast.Empty) ? f.Statistic_monthly ?? f.Forecast_monthly : null));
    }

    /// <summary>Ends it early: plans of <paramref name="on"/> and after no longer take it.</summary>
    public string? End(Person by, Standing standing, DateOnly on, string reason, string? note) => by.Lacks(Right.EndInForce) ?? Try(() =>
    {
        if (standing.Kind == Standing.Forecast) production.EndForecasts(standing.Ids, on, by.Login, note, reason);
        else if (standing.Kind == Standing.Priority) production.EndPriority(standing.Id, on, by.Login, reasons.Say(InputReasons.End, reason, note)!);
        else production.End(standing.Id, on, by.Login, note, reason);
    });

    private string Busy => Running is { Ended: null } r ? $"{r.Name} is currently running. Only one run is possible at a time; please wait a few minutes." : "A plan is being published. Please try again shortly.";

    private bool Enter()
    {
        lock (_gate) return !_working && (_working = true);
    }

    private void Leave()
    {
        lock (_gate) _working = false;
    }

    private void Tell(RunState state)
    {
        Running = state;
        Progressed?.Invoke();
    }

    private string? Try(Action work)
    {
        try { work(); }
        catch (Exception e) when (e is ArgumentException or InvalidOperationException or InvalidDataException or NoStoreException) { return Said(e); }
        Changed?.Invoke();
        return null;
    }

    private static string Said(Exception e) => e is ArgumentException { ParamName: string p } ? e.Message.Replace($" (Parameter '{p}')", "") : e.Message;
}
