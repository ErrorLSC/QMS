using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Accounts;
using QMS.Core.Decisions;
using QMS.Core.Demand;
using QMS.Core.Scenarios;
using QMS.Core.Storage;

namespace QMS.Core.Runs;

/// <summary>The warehouse's database an import reads: its file's name, and when it was last written.</summary>
public sealed record ImportSource(string File, DateTime Written);

/// <summary>What of a table the draft changes against what is published.</summary>
public sealed record TableChange(string Table, long Published, long Draft, long New, long Changed, long Removed);

/// <summary>The draft that waits: its day, and the run that made it (null where it was made before runs were recorded).</summary>
public sealed record DraftPlan(DateOnly Day, LakeJob? Run)
{
    /// <summary>The run that wrote it last did not end well: it is no plan.</summary>
    public bool Broken => Run is { Done: false };
}

/// <summary>The draft beside the plan in force (of <paramref name="Before"/>, null where none is): the figures of both, and what changes table by table.</summary>
public sealed record DraftReview(DraftPlan Draft, DateOnly? Before, ReleaseCase Release, List<KpiComparison> Figures, List<TableChange> Tables);

/// <summary>The plan in force: its day, its figures, and who put it in force and when (null where that is not recorded), from which scenario if it was one.</summary>
public sealed record PublishedPlan(DateOnly Day, string? By, DateTime? At, string? Scenario, List<KpiRow> Figures);

/// <summary>
/// The jobs that write the lake: the import, the planning run, its draft published or discarded, and the same of a scenario.
/// For the pages and the API alike: whoever asks is checked here, and one job runs at a time (<see cref="LakeJobs"/>),
/// whatever process began it. The long ones go on in the background of the process that was asked.
/// </summary>
public sealed class RunDesk(PlanLake lake, LakeJobs jobs, ScenarioStore scenarios, RunSettings settings)
{
    /// <summary>A job of this process began, is a step further, or ended. Those of others are seen by looking (<see cref="Current"/>).</summary>
    public event Action? Progressed;

    /// <summary>The job going on, in whatever process; null where none is.</summary>
    public LakeJob? Current() => jobs.Current();

    public List<LakeJob> Recent(int most = 20) => jobs.List(most);

    public LakeJob? Find(long id) => jobs.Find(id);

    public LakeJob? Last(string kind) => jobs.Last(kind);

    /// <summary>The newest run of a scenario; null where none is recorded.</summary>
    public LakeJob? LastOf(long scenario) => jobs.LastOf(scenario);

    /// <summary>The database an import would read, or why there is none to import.</summary>
    public (ImportSource? Source, string? Refusal) Source()
    {
        try
        {
            return settings.Config().WarehousePath is not string path ? (null, "No source database is configured ([warehouse] path in the settings file).")
                : !File.Exists(path) ? (null, $"The source database {Path.GetFileName(path)} was not found on the server.")
                : (new(Path.GetFileName(path), File.GetLastWriteTimeUtc(path)), null);
        }
        catch (Exception e) when (Expected(e)) { return (null, Said(e)); }
    }

    /// <summary>The newest day with a published plan; null where none is.</summary>
    public DateOnly? PublishedDay() => ScenarioLake.BaseDay(lake);

    /// <summary>The plan in force; null where none is.</summary>
    public PublishedPlan? Published()
    {
        if (PublishedDay() is not DateOnly day) return null;
        LakeJob? by = PublishedBy(day);
        return new(day, by?.By, by?.EndedAt, by?.Kind == LakeJobs.PublishScenario ? by.Subject : null, ScenarioKpis.Of(lake, day, PlanLake.Main, new LakeWarehouse(lake)));
    }

    /// <summary>
    /// The job that put the plan of <paramref name="day"/> in force: the newest publication, or a run of the command line
    /// after it, which publishes its plan itself where plans are not reviewed: one that left no draft, and none was discarded.
    /// Null where the newest is of another day: it was published by something not recorded.
    /// </summary>
    private LakeJob? PublishedBy(DateOnly day)
    {
        bool draft = Waiting().Any();
        foreach (LakeJob job in jobs.List(200).Where(j => j.Done))
        {
            DateOnly? its = job.Kind switch
            {
                LakeJobs.Publish => job.Day ?? (DateOnly.TryParseExact(job.Subject, "yyyy-MM-dd", out DateOnly said) ? said : null),
                // Held, it was published no more than one that failed.
                LakeJobs.PublishScenario when job.Scenario is long id && scenarios.Find($"{id}")?.State == ScenarioStore.PublishedState => scenarios.LastRun(id)?.BaseDay,
                LakeJobs.Plan when !draft => job.Day,
                _ => null,
            };
            if (job.Kind == LakeJobs.Discard) draft = true; // what was run before it was a draft
            else if (its != null) return its == day ? job : null;
        }
        return null;
    }

    private sealed record Ordered(DateOnly LODTE);

    /// <summary>The last day the imported data have orders of: the day a run is usually made as of; null where none are imported.</summary>
    public DateOnly? DataDay()
    {
        if (!lake.Has("DEMANDHISTORY_RAW")) return null;
        using DataFrame orders = new LakeWarehouse(lake).Read("DEMANDHISTORY_RAW", "LODTE");
        return orders.IsEmpty ? null : orders.AsQueryable<Ordered>().Max(o => o.LODTE);
    }

    /// <summary>Starts importing the warehouse's database named by the settings, which is the only one it takes.</summary>
    public (LakeJob? Started, string? Refusal) Import(Person by)
    {
        if (by.Lacks(Right.Import) is string no) return (null, no);
        if (Source() is not (ImportSource source, null)) return (null, Source().Refusal);
        return Start(LakeJobs.Import, source.File, by, null, null, (job, file) =>
            WarehouseImport.Run(lake, file.WarehousePath!, file.OverridesPath, by.Login, job.Step).Said);
    }

    /// <summary>
    /// Starts the whole chain as of <paramref name="asOf"/>, from what is published: an earlier draft is replaced. The plan
    /// waits in the draft, whatever the settings say of a run's from the command line.
    /// </summary>
    public (LakeJob? Started, string? Refusal) Run(Person by, DateOnly asOf)
    {
        if (by.Lacks(Right.Run) is string no) return (null, no);
        if (Try(() => Runnable(asOf)) is string refusal) return (null, refusal);
        return Start(LakeJobs.Plan, $"{asOf:yyyy-MM-dd}", by, asOf, null, (job, file) =>
        {
            Runnable(asOf); // another job may have ended since
            Discard();
            try
            {
                List<Written> written = Chain.Run(Chain.Of(file), Stores.Open(file, asOf), file, job.Step);
                return $"{written.Select(w => w.Table).Distinct().Count()} tables calculated.{Notes(asOf)}";
            }
            catch
            {
                Discard(); // half a plan is none
                throw;
            }
        });
    }

    /// <exception cref="InvalidOperationException">No plan can be made as of that day, or not now.</exception>
    private void Runnable(DateOnly asOf)
    {
        if (jobs.Last(LakeJobs.Import) is { Interrupted: true }) throw new InvalidOperationException("The last data import was interrupted and the data may be incomplete. Repeat the import before running a plan.");
        if (HalfPublished()) throw new InvalidOperationException("The publication of the draft was interrupted. Publish the draft again to complete it.");
        if (DataDay() is not DateOnly data) throw new InvalidOperationException("No order data has been imported yet. Import the data first.");
        if (PublishedDay() is DateOnly newest && asOf < newest) throw new InvalidOperationException($"A plan of {newest:yyyy-MM-dd} is already published. The planning date cannot be earlier.");
        // A plan of a day ahead of time would be the newest until that day comes.
        DateOnly today = DateOnly.FromDateTime(DateTime.Today), latest = data > today ? data : today;
        if (asOf > latest) throw new InvalidOperationException($"The planning date cannot be later than {latest:yyyy-MM-dd}.");
    }

    /// <summary>The tables whose draft is not what is published.</summary>
    private IEnumerable<string> Waiting() =>
        ScenarioLake.Tables.Where(t => lake.SnapshotOf(t, PlanLake.Draft) is long draft && draft != lake.SnapshotOf(t, PlanLake.Main));

    private bool HalfPublished() => jobs.Last(LakeJobs.Publish) is { Interrupted: true } && Waiting().Any();

    private void Discard()
    {
        foreach (string table in ScenarioLake.Tables) lake.Discard(table);
    }

    /// <summary>The draft that waits; null where there is none.</summary>
    public DraftPlan? Draft()
    {
        HashSet<string> waiting = [.. Waiting()];
        if (waiting.Count == 0) return null;
        LakeJob? run = jobs.Last(LakeJobs.Plan);
        if (run?.Day is DateOnly day) return new(day, run);
        // The alerts are written last: a draft of them is of a whole run. Else the orders', of a step run alone.
        return new[] { DemandAlerts.Name, MrpTable.Name }.FirstOrDefault(waiting.Contains) is string table && lake.LatestDay(table, DateOnly.MaxValue, PlanLake.Draft) is DateOnly latest ? new(latest, null) : null;
    }

    /// <summary>The draft that waits, if it is a whole plan: not while its run goes on, nor where that failed.</summary>
    public DraftPlan? Ready() => jobs.Current() is { Kind: LakeJobs.Plan } || Draft() is not { Broken: false } draft ? null : draft;

    /// <summary>The draft that waits, and whether it may be published; null where none waits, or its run is not over.</summary>
    public ReleaseCase? Pending() => Ready() is DraftPlan draft ? Release(draft.Day) : null;

    /// <summary>The draft against the plan in force; null where none waits, or its run is not over.</summary>
    public DraftReview? Review()
    {
        if (Ready() is not DraftPlan draft) return null;
        LakeWarehouse warehouse = new(lake);
        DateOnly? before = PublishedDay();
        List<KpiRow> now = before is DateOnly b ? ScenarioKpis.Of(lake, b, PlanLake.Main, warehouse) : [];
        List<TableChange> tables = [];
        foreach (PlanTable table in PlanTables.All.Where(t => lake.Has(t.Name)))
        {
            using LakeDiff diff = lake.Diff(table.Name, draft.Day, table.Key);
            tables.Add(new(table.Name, diff.Published, diff.Drafted, diff.New.Height, diff.Changed.Height, diff.Removed.Height));
        }
        return new(draft, before, Release(draft.Day), ScenarioKpis.Compare(now, ScenarioKpis.Of(lake, draft.Day, PlanLake.Draft, warehouse)), tables);
    }

    /// <summary>Whether the draft may be published, as the Flagged plans page sees it: without the settings, which its doubts do not depend on.</summary>
    private ReleaseCase Release(DateOnly day) =>
        new PlanReleases(settings.Overrides).Of(new LakeStore(lake, new LakeWarehouse(lake), day) { Inactive = new InactiveItems(settings.Overrides).Now() });

    /// <summary>What the planners should know of a run: changes the ERP has not taken, which it therefore plans without, and overrides about to end.</summary>
    private string Notes(DateOnly asOf)
    {
        int pending = new ChangeRequests(settings.Overrides).PendingByScenario().Sum(p => p.Count);
        ProductionOverrides kept = new(settings.Overrides);
        int ending = kept.Ending(asOf).Count() + kept.Priorities().Count(p => p.ValidOn(asOf) && p.EndedOn == null && p.Until <= asOf.AddDays(ProductionOverrides.WarnDays));
        return (pending > 0 ? $" {pending} ERP change {(pending == 1 ? "request is" : "requests are")} pending and not included." : "")
            + (ending > 0 ? $" {ending} active {(ending == 1 ? "override ends" : "overrides end")} within {ProductionOverrides.WarnDays} days." : "");
    }

    /// <summary>Publishes the draft as the plan of its day; held, or refused, it says why.</summary>
    /// <param name="seen">The run whose draft was looked at (<see cref="LakeJob.Id"/>); another since is not published unseen.</param>
    public (DateOnly? Done, string? Refusal) PublishDraft(Person by, long? seen)
    {
        if (by.Lacks(Right.Publish) is string no) return (null, no);
        DateOnly? done = null;
        string? refusal = Try(() =>
        {
            DraftPlan draft = Draft() ?? throw new InvalidOperationException("No draft is awaiting publication.");
            done = jobs.Do(LakeJobs.Publish, $"{draft.Day:yyyy-MM-dd}", by.Login, job =>
            {
                // As it is now that nobody else writes.
                if (Draft() is not DraftPlan now || now.Day != draft.Day || now.Run?.Id != seen) throw new InvalidOperationException("The draft has changed since. Review the new results before publishing.");
                if (now.Broken) throw new InvalidOperationException("The last planning run did not complete. Run the plan again before publishing.");
                if (Release(now.Day).Held) throw new InvalidOperationException($"The plan of {now.Day:yyyy-MM-dd} is on hold because its order history may be incomplete. Approval is required under Flagged plans.");
                string[] waiting = [.. Waiting()];
                foreach (var (table, i) in waiting.Select((t, i) => (t, i + 1)))
                {
                    job.Step(i, waiting.Length, table);
                    lake.Publish(table, now.Day);
                }
                // The safety stock floors over by the day planned: the ERP is asked to clear them.
                new ChangeRequests(settings.Overrides).ClearEndedFloors(now.Day, by.Login);
                job.End(null, $"{waiting.Length} tables published.");
                return now.Day;
            }, draft.Day);
        });
        Progressed?.Invoke();
        return (refusal == null ? done : null, refusal);
    }

    /// <summary>Discards the draft: the plan in force stays as it is.</summary>
    public string? DiscardDraft(Person by) => by.Lacks(Right.Run) ?? Told(Try(() =>
    {
        DraftPlan draft = Draft() ?? throw new InvalidOperationException("No draft is available to discard.");
        jobs.Do(LakeJobs.Discard, $"{draft.Day:yyyy-MM-dd}", by.Login, job =>
        {
            if (HalfPublished()) throw new InvalidOperationException("The publication of the draft was interrupted. Publish the draft again to complete it.");
            Discard();
            return true;
        }, draft.Day);
    }));

    /// <summary>Starts a scenario's run against the plan in force.</summary>
    public (LakeJob? Started, string? Refusal) RunScenario(Person by, long id)
    {
        if (by.Lacks(Right.Scenarios) is string no) return (null, no);
        if (scenarios.Find($"{id}") is not Scenario scenario) return (null, $"Scenario {id} does not exist.");
        if (scenario.State is ScenarioStore.Discarded or ScenarioStore.PublishedState) return (null, $"Scenario {scenario.Name} is {(scenario.State == ScenarioStore.Discarded ? "discarded" : "published")} and can no longer be run.");
        return Start(LakeJobs.Scenario, scenario.Name, by, null, id, (job, file) =>
        {
            ScenarioRuns.Run(file, lake, scenarios, id, by.Login, told: job.Step);
            return null;
        });
    }

    /// <summary>Publishes a scenario's run as the plan of its day; held, or refused, it says why.</summary>
    /// <param name="seen">When the run was made whose figures were looked at; another since is not published unseen.</param>
    public (ScenarioPublication? Done, string? Refusal) PublishScenario(Person by, long id, int days, DateTime? seen = null)
    {
        if (by.Lacks(Right.Publish) is string no) return (null, no);
        if (scenarios.Find($"{id}") is not Scenario scenario) return (null, $"Scenario {id} does not exist.");
        ScenarioPublication? done = null;
        string? refusal = Try(() => done = jobs.Do(LakeJobs.PublishScenario, scenario.Name, by.Login, job =>
        {
            if (seen != null && scenarios.LastRun(id)?.RunAt != seen) throw new InvalidOperationException("The scenario has been run again since. Review the new results before publishing.");
            ScenarioPublication published = ScenarioRuns.Publish(settings.Config(), lake, scenarios, id, days, by.Login);
            job.End(published.Held ? "On hold: the order history may be incomplete." : null, published.Held ? null : $"{published.Moved.Count} tables published.");
            return published;
        }, scenario: id));
        Progressed?.Invoke();
        return (done, refusal);
    }

    /// <summary>Gives the scenario up: kept as a record, its branch dropped.</summary>
    public string? DiscardScenario(Person by, long id)
    {
        if (by.Lacks(Right.Scenarios) is string no) return no;
        if (scenarios.Find($"{id}") is not Scenario scenario) return $"Scenario {id} does not exist.";
        return Told(Try(() => jobs.Do(LakeJobs.DiscardScenario, scenario.Name, by.Login, _ =>
        {
            scenarios.Discard(id);
            return ScenarioLake.Drop(lake, scenario);
        }, scenario: id)));
    }

    /// <summary>Takes the turn, and does the work in the background: what it returns is its result in words.</summary>
    internal (LakeJob? Started, string? Refusal) Start(string kind, string subject, Person by, DateOnly? day, long? scenario, Func<LakeWork, QmsConfig, string?> work)
    {
        LakeWork? begun = null;
        QmsConfig? file = null;
        if (Try(() => (file, begun) = (settings.Config(), jobs.Begin(kind, subject, by.Login, day, scenario))) is string refusal) return (null, refusal);
        LakeJob started = begun!.Job;
        begun.Stepped += () => Progressed?.Invoke();
        _ = Task.Factory.StartNew(() =>
        {
            using (LakeWork job = begun)
            {
                string? failure = null, result = null;
                // Whatever it is, it is recorded: nobody watches a job in the background.
                try { result = work(job, file!); }
                catch (Exception e) { failure = Said(e); }
                try { job.End(failure, result); }
                catch (Microsoft.Data.Sqlite.SqliteException) { } // recorded as interrupted then, by whoever looks next
            }
            Progressed?.Invoke();
        }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
        Progressed?.Invoke();
        return (started, null);
    }

    private string? Told(string? refusal)
    {
        Progressed?.Invoke();
        return refusal;
    }

    private static bool Expected(Exception e) => e is ArgumentException or InvalidOperationException or InvalidDataException or NoStoreException;

    internal static string? Try(Action work)
    {
        try { work(); return null; }
        catch (Exception e) when (Expected(e)) { return Said(e); }
    }

    private static string Said(Exception e) => e is ArgumentException { ParamName: string p } ? e.Message.Replace($" (Parameter '{p}')", "") : e.Message;
}
