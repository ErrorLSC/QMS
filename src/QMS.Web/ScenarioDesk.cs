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

/// <summary>A scenario as its page shows it: its cells, its run, the tables published anew since, and its figures where they are those of its cells and of the plan now published.</summary>
public sealed record ScenarioBook(Scenario Scenario, List<KeptOverlay> Cells, List<RoutePriority> Priorities, List<ForecastAdjustment> Forecasts, ScenarioRun? Run, List<string> Moved, List<KpiComparison>? Figures)
{
    public List<ForecastEntry> Foreseen { get; } = ForecastEntry.Of(Forecasts);

    public int Entries => Cells.Count + Priorities.Count + Foreseen.Count;

    /// <summary>Whether something of it stays in production for as long as the planner says once published; a forecast does until its last month is over.</summary>
    public bool Lasts => Priorities.Count > 0 || Cells.Any(c => Overlays.Overrides(c.Overlay));
}

/// <summary>
/// What the Input pages do: scenarios made, given cells, run in the background, published, and what they left in production
/// ended (<see cref="InputDesk"/>, which the API asks too). One for everyone: a run goes on when its page is left (<see cref="RunDesk"/>).
/// </summary>
public sealed class ScenarioDesk(PlanLake lake, ScenarioStore scenarios, ProductionOverrides production, RequestDesk requests, InputReasons reasons, PlannerDesk desk, InputDesk input, RunDesk runs)
{
    /// <summary>Scenarios, or what they left in production, changed on this server.</summary>
    public event Action? Changed;

    /// <summary>Why the scenario's last run failed; null where it did not.</summary>
    public string? Failure(long id) => runs.LastOf(id)?.Failure;

    public DateOnly? PlanDay() => input.PlanDay();

    public List<(Scenario Scenario, int Cells, DateOnly? Run)> List() => [.. scenarios.List().Select(s => (s, scenarios.Overlays(s.Id).Count + scenarios.Priorities(s.Id).Count + ForecastEntry.Of(scenarios.Forecasts(s.Id)).Count, scenarios.LastRun(s.Id)?.BaseDay))];

    public List<Reason> Reasons(string use) => reasons.List(use);

    public ScenarioBook? Open(long id)
    {
        if (scenarios.Find($"{id}") is not Scenario scenario) return null;
        ScenarioRun? run = scenarios.LastRun(id);
        bool published = scenario.State == ScenarioStore.PublishedState;
        List<string> moved = run == null || published ? [] : ScenarioLake.Moved(lake, run);
        return new(scenario, scenarios.Overlays(id),
            [.. scenarios.Priorities(id).Select(p => p with { Why = InputDesk.Because(p.Why, $"scenario '{scenario.Name}'") })],
            [.. scenarios.Forecasts(id).Select(f => f with { Why = InputDesk.Because(f.Why, $"scenario '{scenario.Name}'") ?? f.Why })], run, moved,
            run != null && scenario.State == ScenarioStore.Computed && moved.Count == 0 ? ScenarioRuns.Figures(lake, scenario, run.BaseDay) : null);
    }

    public InputChoices Choices() => input.Choices();

    /// <summary>The item's forecast in the published plan, month by month, as it spreads over the days; none where it has none.</summary>
    public List<MonthOutlook> Outlook(string item, string warehouse) => input.Outlook(item, warehouse);

    public (Scenario? Made, string? Refusal) Create(Person by, string name, string? note)
    {
        (Scenario? made, string? refusal) = input.Create(by, name, note);
        return (made, Told(refusal));
    }

    /// <summary>What there is to know of an item before its forecast is entered.</summary>
    public ForecastCase Case(string item, string warehouse) => input.Case(item, warehouse);

    /// <summary>Works a forecast out of its basis on the plan published, for the planner to look at; or says why it cannot.</summary>
    public (ForecastDraft? Draft, string? Refusal) Draft(string item, string warehouse, DateOnly from, DateOnly to, ForecastBasis basis) => input.Draft(item, warehouse, from, to, basis);

    /// <summary>The statistical methods on an item, the best first: what each foresees, and how it did of late; or why it cannot be told.</summary>
    public (MethodTrials? Trials, string? Refusal) Trials(string item, string warehouse) => input.Trials(item, warehouse);

    /// <summary>Takes a forecast into the scenario, in place of what it has of those months.</summary>
    public string? Set(Person by, long id, NewForecast f) => Told(input.Set(by, id, f));

    /// <summary>Works an entry out again from the same basis, on the plan published now: in place of its numbers, and of what was changed in them by hand.</summary>
    public string? Again(Person by, long id, ForecastEntry entry) => Told(input.Again(by, id, entry));

    public string? Remove(Person by, long id, ForecastEntry entry) => Told(input.Remove(by, id, entry.Item, entry.Warehouse, entry.From, entry.To).Refusal);

    /// <summary>Sets a cell, or a route priority (<see cref="InputKinds.RoutePriority"/>).</summary>
    public string? Set(Person by, long id, ScenarioOverlay cell) => Told(input.Set(by, id, cell));

    public string? Remove(Person by, long id, ScenarioOverlay cell) => Told(input.Remove(by, id, cell).Refusal);

    public string? Remove(Person by, long id, RoutePriority p) => Told(input.Remove(by, id, p.ITEMNUM, p.Warehouse, p.VendorCode, p.TransportMode).Refusal);

    /// <summary>The changes published scenarios ask of the ERP, the oldest first: those it has still to take, or the <paramref name="settled"/> too.</summary>
    public List<ChangeRequest> Requests(bool settled) => requests.List(settled);

    /// <summary>Asks no longer for a change the ERP has not taken.</summary>
    public string? Withdraw(Person by, long id, string reason, string? note) 
    {
        string? refusal = requests.Withdraw(by, id, reason, note);
        if (refusal == null) Changed?.Invoke();
        return refusal;
    }

    /// <summary>Sets the cells of a CSV file (<see cref="OverlayFile"/>), all or none; how many.</summary>
    public (int Set, string? Refusal) Import(Person by, long id, byte[] file, string name)
    {
        (int set, string? refusal) = input.Import(by, id, file, name);
        return (set, Told(refusal));
    }

    /// <summary>Starts the scenario's run in the background; what keeps it from starting, else null.</summary>
    public string? Start(Person by, long id) => runs.RunScenario(by, id).Refusal;

    /// <summary>Publishes the scenario's run as the plan of its day; held, or refused, it says why.</summary>
    /// <param name="seen">When the run was made whose figures the planner saw; another since is not published unseen.</param>
    public (ScenarioPublication? Done, string? Refusal) Publish(Person by, long id, int days, DateTime? seen = null)
    {
        (ScenarioPublication? done, string? refusal) = runs.PublishScenario(by, id, days, seen);
        if (refusal == null) Changed?.Invoke();
        if (done is { Held: false }) desk.Republished(done.Day);
        return (done, refusal);
    }

    /// <summary>Gives the scenario up: kept as a record, its branch dropped.</summary>
    public string? Discard(Person by, long id)
    {
        string? refusal = runs.DiscardScenario(by, id);
        if (refusal == null) Changed?.Invoke();
        return refusal;
    }

    /// <summary>What published scenarios left in production, the newest first.</summary>
    public List<Standing> Production() => input.Production();

    /// <summary>How the planners' forecasts did, those with a month over by the plan published, the newest first; or why it cannot be told.</summary>
    public (ForecastBook? Book, string? Refusal) Scores()
    {
        try
        {
            List<ProductionForecast> all = production.Forecasts();
            if (all.Count == 0 || PlanDay() is not DateOnly day) return (new([], 0), null);
            using Sources source = new(input.Published(day));
            ILookup<long, ScoredMonth> months = ForecastScores.Of(lake, source, all, day);
            string[] items = [.. all.Select(f => f.Forecast.ITEMNUM).Distinct()];
            Dictionary<string, double?> costs = source.Costs().Where(c => items.Contains(c.ITEMNUM)).ToList().ToDictionary(c => c.ITEMNUM, c => c.ISCST);
            Dictionary<string, string> labels = reasons.List(InputReasons.Forecast, retired: true).ToDictionary(r => r.Code, r => r.Label);
            List<ScoredForecast> scored = [.. InputDesk.Entries(all).Select(e => new ScoredForecast(
                e.Ids[0], e.Entry, e.Any.Scenario, e.Any.Note, labels.GetValueOrDefault(e.Entry.Reason ?? "", "Other"),
                new([.. e.Ids.SelectMany(id => months[id]).OrderBy(m => m.From)]),
                costs.GetValueOrDefault(e.Entry.Item), e.Any.EndedOn == null && e.Entry.To > day))];
            return (new([.. scored.Where(s => s.Score.Months.Count > 0)], scored.Count(s => s.Score.Months.Count == 0 && s.Running)), null);
        }
        catch (Exception e) when (e is ArgumentException or InvalidOperationException or InvalidDataException) { return (null, InputDesk.Said(e)); }
    }

    /// <summary>Ends it early: plans of <paramref name="on"/> and after no longer take it.</summary>
    public string? End(Person by, Standing standing, DateOnly on, string reason, string? note) => Told(input.End(by, standing, on, reason, note));

    private string? Told(string? refusal)
    {
        if (refusal == null) Changed?.Invoke();
        return refusal;
    }
}
