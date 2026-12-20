using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Accounts;
using QMS.Core.Decisions;
using QMS.Core.Demand;
using QMS.Core.Route;
using QMS.Core.Runs;
using QMS.Core.Storage;

namespace QMS.Core.Scenarios;

/// <summary>A forecast to take into a scenario, month by month, with what it was worked out from (null: by hand) and the safety stock of a new product.</summary>
public sealed record NewForecast(string Item, string Warehouse, IReadOnlyList<MonthPieces> Months, ForecastBasis? Basis, double? Safety, string? Reason, string? Note);

/// <summary>A vendor and the modes it ships by.</summary>
public sealed record VendorChoice(string Code, string? Name, IReadOnlyList<string> Modes);

/// <summary>What the entry form offers to choose from.</summary>
public sealed record InputChoices(List<VendorChoice> Vendors, List<WarehouseChoice> Warehouses, List<DateOnly> Months);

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
/// What a scenario is given, cells, forecasts and route priorities, what is to be known before, and what published ones
/// left in production. For the pages and the API alike; whoever asks is checked here.
/// </summary>
public sealed class InputDesk(PlanLake lake, ScenarioStore scenarios, ProductionOverrides production, InputReasons reasons, OrdersDesk orders, InactiveItems inactive, RunSettings settings)
{
    /// <summary>The newest day published, which everything here is worked out on; null where none is.</summary>
    public DateOnly? PlanDay() => lake.PublishedDays(MrpTable.Name) is [DateOnly day, ..] ? day : null;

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
            [.. places.AsQueryable<Place>().Distinct().ToList().Select(p => p.Warehouse).Order(StringComparer.Ordinal).Select(w => new WarehouseChoice(w, names.GetValueOrDefault(w)))],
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
    public LakeStore Published(DateOnly day) => new(lake, new LakeWarehouse(lake), day, "published-only")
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
        if (orders.Quote(day, item, warehouse).Quote is ItemQuote quote)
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

    /// <summary>The scenario's forecast of exactly these months, as it was entered; null where it has none.</summary>
    public ForecastEntry? Entry(long id, string item, string warehouse, DateOnly from, DateOnly to) =>
        ForecastEntry.Of(scenarios.Forecasts(id).Select(f => f with { Why = Because(f.Why, $"scenario '{scenarios.Find($"{id}")!.Name}'") ?? f.Why }))
            .FirstOrDefault(e => e.Item == item && e.Warehouse == warehouse && ScenarioStore.Month(e.From) == ScenarioStore.Month(from) && ScenarioStore.Month(e.To) == ScenarioStore.Month(to));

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

    /// <summary>Takes the item's forecasts of these months out of the scenario.</summary>
    public (bool Removed, string? Refusal) Remove(Person by, long id, string item, string warehouse, DateOnly from, DateOnly to) => Take(by, () => scenarios.UnsetForecasts(id, item, warehouse, from, to));

    /// <summary>Sets a cell, or a route priority (<see cref="InputKinds.RoutePriority"/>).</summary>
    public string? Set(Person by, long id, ScenarioOverlay cell) => by.Lacks(Right.Scenarios) ?? Try(() =>
    {
        LakeWarehouse masters = new(lake);
        if (cell.Table != InputKinds.RoutePriority) scenarios.Set(id, [cell], masters, by.Login);
        else if (!long.TryParse(cell.Value, System.Globalization.CultureInfo.InvariantCulture, out long priority)) throw new ArgumentException($"Priority must be a whole number, not '{cell.Value}'.");
        else scenarios.SetPriority(id, cell.ITEMNUM, cell.Warehouse, cell.VendorCode, cell.TransportMode, priority, cell.Note, by.Login, cell.ReasonCode, masters);
    });

    /// <summary>Takes a cell out of the scenario: by its table, key and column.</summary>
    public (bool Removed, string? Refusal) Remove(Person by, long id, ScenarioOverlay cell) => Take(by, () => scenarios.Remove(id, [cell]) > 0);

    /// <summary>Takes the route priority of this match out of the scenario.</summary>
    public (bool Removed, string? Refusal) Remove(Person by, long id, string? item, string? warehouse, string? vendor, string? mode) => Take(by, () => scenarios.UnsetPriority(id, item, warehouse, vendor, mode));

    /// <summary>Takes something out of a scenario; whether it was there, or why not.</summary>
    private static (bool Removed, string? Refusal) Take(Person by, Func<bool> work)
    {
        bool removed = false;
        string? refusal = by.Lacks(Right.Scenarios) ?? Try(() => removed = work());
        return (removed, refusal);
    }

    /// <summary>Sets the cells of a CSV file (<see cref="OverlayFile"/>), all or none; how many.</summary>
    public (int Set, string? Refusal) Import(Person by, long id, byte[] file, string name)
    {
        if (by.Lacks(Right.Scenarios) is string no) return (0, no);
        int set = 0;
        string? refusal = Try(() => set = OverlayFile.Import(scenarios, id, file, name, new LakeWarehouse(lake), by.Login).Set);
        return (set, refusal);
    }

    /// <summary>The words of a reason, without whose it is, which the pages show apart.</summary>
    public static string? Because(string? why, string whose) => why == null || !why.StartsWith(whose + ": ", StringComparison.Ordinal) ? null : why[(whose.Length + 2)..];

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
    public sealed record Entered(ForecastEntry Entry, ProductionForecast Any, List<long> Ids);

    /// <summary>As entered: the months of one scenario, ended alike.</summary>
    public static List<Entered> Entries(IEnumerable<ProductionForecast> forecasts) =>
        [.. forecasts.GroupBy(f => (f.ScenarioId, f.From, f.EndedOn, f.EndNote, f.Note))
            .SelectMany(g => ForecastEntry.Of(g.Select(f => f.Forecast with { Why = f.Note })).Select(e => new Entered(e, g.First(),
                [.. g.Where(f => f.Forecast.ITEMNUM == e.Item && f.Forecast.Warehouse == e.Warehouse && f.Forecast.From >= e.From && f.Forecast.To <= e.To).Select(f => f.Id)])))];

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

    /// <summary>
    /// The same by its kind and number (<see cref="Standing.Id"/>), for who names it and did not just read it: one ended or
    /// over already is refused.
    /// </summary>
    public string? End(Person by, string kind, long id, DateOnly? on, string? reason, string? note)
    {
        if (by.Lacks(Right.EndInForce) is string no) return no;
        string[] kinds = [Standing.Override, Standing.Priority, Standing.Forecast];
        if (!kinds.Contains(kind)) return $"Unknown kind of active change. Allowed: {string.Join(", ", kinds)}.";
        DateOnly day = PlanDay() ?? DateOnly.FromDateTime(DateTime.Today);
        if (Production().FirstOrDefault(s => s.Kind == kind && s.Ids.Contains(id)) is not Standing found || !found.Open(day)) return $"Active {kind} {id} does not exist.";
        // From the next plan on, where no day is named: the one published has taken it.
        DateOnly from = on ?? (found.From > day ? found.From : day.AddDays(1));
        return from < found.From ? $"The effective date must be {found.From:yyyy-MM-dd} or later, not {from:yyyy-MM-dd}." : End(by, found, from, reason, note);
    }

    /// <summary>Ends it early: plans of <paramref name="on"/> and after no longer take it.</summary>
    public string? End(Person by, Standing standing, DateOnly on, string? reason, string? note) => by.Lacks(Right.EndInForce) ?? Try(() =>
    {
        if (standing.Kind == Standing.Forecast) production.EndForecasts(standing.Ids, on, by.Login, note, reason);
        else if (standing.Kind == Standing.Priority) production.EndPriority(standing.Id, on, by.Login, reasons.Say(InputReasons.End, reason, note)!);
        else production.End(standing.Id, on, by.Login, note, reason);
    });

    private static string? Try(Action work)
    {
        try { work(); }
        catch (Exception e) when (e is ArgumentException or InvalidOperationException or InvalidDataException or NoStoreException) { return Said(e); }
        return null;
    }

    /// <summary>The message, without the name of the parameter, which says nothing to a planner.</summary>
    public static string Said(Exception e) => Asked.Said(e);
}
