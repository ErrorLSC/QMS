using System.Globalization;
using System.Text.Json;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Accounts;
using QMS.Core.Demand;
using QMS.Core.Scenarios;
using QMS.Core.Storage;

namespace QMS.Core.Runs;

/// <summary>
/// A suggestion of the evidence that an item's safety stock is too low or too high, for a planner to decide on. To raise:
/// a planner's floor of <paramref name="Floor"/> pieces (<see cref="Overlays.SafetyFloor"/>). To lower: a target service level of
/// <paramref name="Level"/> per cent for the item (<see cref="Overlays.ItemService"/>), not a floor. <paramref name="Value"/> is
/// the yen the stock would rise or fall by, at standard cost (to lower, the share of the stock the lower Z takes off).
/// </summary>
/// <param name="Cuts">The backtest's cuts that measured the item, <paramref name="Missed"/> of them not covered.</param>
/// <param name="Needed">The least stock that would have covered it as often as aimed at (<see cref="ItemCover.Needed"/>).</param>
/// <param name="SafetyShort">Whether the plan finds its safety stock short at the end of its lead time (<see cref="PlanExceptions.SafetyShort"/>).</param>
/// <param name="OverStock">The over stock by the measured cycle (STOCK_HEALTH), pieces.</param>
public sealed record SafetySuggestion(
    string ITEMNUM, string Warehouse, string Kind, double SafetyStock, double? ServiceLevel, int Cuts, int Missed, double Needed, bool SafetyShort, double OverStock,
    double Cost, long? Floor, int? Level, double Value)
{
    public const string Raise = "raise", Lower = "lower";

    /// <summary>The evidence in words, the note of the cell a planner accepts it as.</summary>
    public string Evidence => Kind == Raise
        ? $"Backtest: demand not covered at {Missed} of {Cuts} cutoff dates; {Needed:0.##} pieces would have met the target of {ServiceLevel:0%}, against {SafetyStock:0.##} now."
            + (SafetyShort ? " The plan finds the safety stock short at the end of the lead time." : "")
        : $"Backtest: the safety stock was not needed at any of {Cuts} cutoff dates; over stock {OverStock:0.##} pieces by the measured cycle. Target {ServiceLevel:0%} lowered to {Level}%.";

    /// <summary>The scenario cell it is accepted as.</summary>
    public ScenarioOverlay Cell() => Kind == Raise
        ? new(Overlays.ItemWarehouse, ITEMNUM, Warehouse, null, null, Overlays.SafetyFloor, Floor!.Value.ToString(CultureInfo.InvariantCulture), Evidence, SafetySuggestions.Reason)
        : new(Overlays.ItemService, ITEMNUM, Warehouse, null, null, Overlays.ServiceLevel, Level!.Value.ToString(CultureInfo.InvariantCulture), Evidence, SafetySuggestions.Reason);
}

/// <summary>
/// The suggestions of a published plan, and the backtest they rest on: null and why where none fits the settings now.
/// </summary>
public sealed record SuggestionBook(DateOnly Day, long? Backtest, string? NoEvidence, List<SafetySuggestion> Items);

/// <summary>
/// Per-item suggestions on the safety stock, from the latest backtest of the plan's own settings (its item evidence,
/// <see cref="ItemCover"/>) and the published plan (the safety stock, its shortfalls, the over stock). Worked out when read,
/// kept nowhere: a planner accepts one into a scenario of theirs, which publishing makes a floor or a target with a
/// reason and an end, as any other.
/// </summary>
/// <remarks>
/// The cuts are few and their lead times overlap, so the rule asks for clear evidence. At a target of 90 %, one miss in ten
/// cuts is what the target allows, three of nine come by chance to one item in twenty, and ten covered of ten to one in three.
/// <list type="bullet">
/// <item>Raise: at least <see cref="LeastCuts"/> cuts, more not covered than its target would give by chance once in a hundred
/// (<see cref="ByChance"/>: at 90 %, 4 of 6 to 9 cuts, 5 of 10), and more stock needed than the item has now.</item>
/// <item>Lower: at least <see cref="LeastCuts"/> cuts, the safety stock never needed (the forecast alone covered each), over stock by the
/// measured cycle, and a target above the settings' lowest; lowered to that lowest.</item>
/// </list>
/// Left out: items with a planner's floor or target in force, or one in a scenario not yet published.
/// </remarks>
public sealed class SafetySuggestions(PlanLake lake, BacktestStore backtests, ScenarioStore scenarios, ProductionOverrides production, InputDesk input, RunSettings settings)
{
    public const int LeastCuts = 5;

    /// <summary>A raise asks for misses the item's target would give by chance less often than this.</summary>
    public const double Chance = 0.01;

    /// <summary>
    /// How often an item that meets its target <paramref name="aim"/> misses at <paramref name="missed"/> or more of
    /// <paramref name="cuts"/> cuts by chance alone, the cuts taken as independent: the binomial tail. Their lead times
    /// overlap, so misses come together more often than this: it errs on the side of suggesting too often.
    /// </summary>
    public static double ByChance(int cuts, int missed, double aim)
    {
        double p = Math.Clamp(1 - aim, 0, 1), tail = 0;
        for (int k = Math.Max(missed, 0); k <= cuts; k++)
        {
            double ways = 1;
            for (int i = 0; i < k; i++) ways = ways * (cuts - i) / (i + 1);
            tail += ways * Math.Pow(p, k) * Math.Pow(1 - p, cuts - k);
        }
        return Math.Min(tail, 1);
    }

    /// <summary>The reason an accepted suggestion is given (the master data's list): a planner may change it in the scenario.</summary>
    public const string Reason = "stock_policy";

    private sealed record Named(string ITEMNUM, string Warehouse);

    private sealed record Costed(string ITEMNUM, double? ISCST);

    private sealed record Level(string ITEMNUM, string Warehouse, double? MeasuredOverStock);

    /// <summary>The suggestions of the plan published for <paramref name="day"/>; null where it kept no safety stock.</summary>
    public SuggestionBook? Of(DateOnly day)
    {
        using DataFrame? safeties = lake.Published(SafetyTable.Name, day);
        if (safeties == null) return null;
        (BacktestResult? evidence, string? none) = Evidence();
        if (evidence?.Report.Parts.FirstOrDefault()?.Items is not List<ItemCover> items) return new(day, null, none, []);

        using DataFrame? levels = lake.Published(StockHealth.Name, day), exceptions = lake.Published(PlanExceptions.Name, day);
        using DataFrame costs = new LakeWarehouse(lake).Read("IIM", "ITEMNUM", "ISCST");
        Dictionary<string, double> cost = costs.AsQueryable<Costed>().ToList().GroupBy(c => c.ITEMNUM).ToDictionary(g => g.Key, g => g.First().ISCST ?? 0);
        Dictionary<(string, string), double> over = levels?.AsQueryable<Level>().ToList().ToDictionary(l => (l.ITEMNUM, l.Warehouse), l => l.MeasuredOverStock ?? 0) ?? [];
        HashSet<(string, string)> shortOf = [.. exceptions?.AsQueryable<PlanException>().Where(e => e.Symptom == PlanExceptions.SafetyShort).ToList().Select(e => (e.ITEMNUM, e.Warehouse)) ?? []];
        HashSet<(string, string)> held = [.. Held(day)];
        Dictionary<(string, string), ItemSafety> now = safeties.AsQueryable<ItemSafety>().ToList().ToDictionary(s => (s.ITEMNUM, s.Warehouse));
        SafetyParams p = settings.Config().SafetyParams;
        int lowest = (int)Math.Floor(100 * (p.Matrix?.Cells().Min(c => c.Level) ?? p.MinServiceLevel) + 1e-9);

        List<SafetySuggestion> found = [];
        foreach (ItemCover c in items.Where(c => c.Cuts >= LeastCuts))
        {
            (string, string) key = (c.ITEMNUM, c.Warehouse);
            if (held.Contains(key) || !now.TryGetValue(key, out ItemSafety? s) || s.RecommendedServiceLevel == null || s.FloorSource == SafetyFloor.Planner) continue;
            if (Suggest(c, s, cost.GetValueOrDefault(c.ITEMNUM), over.GetValueOrDefault(key), shortOf.Contains(key), lowest) is SafetySuggestion g) found.Add(g);
        }
        return new(day, evidence.Run.Id, null, [.. found.OrderBy(f => f.Kind, StringComparer.Ordinal).ThenByDescending(f => Math.Abs(f.Value))]);
    }

    /// <summary>
    /// The suggestion for an item by its backtest evidence <paramref name="c"/> and its safety stock now <paramref name="s"/>
    /// (<see cref="SafetySuggestions"/>' rule); null where the evidence asks for no change. <paramref name="over"/> is its over
    /// stock by the measured cycle, <paramref name="lowest"/> the settings' lowest target in whole per cent.
    /// </summary>
    public static SafetySuggestion? Suggest(ItemCover c, ItemSafety s, double price, double over, bool safetyShort, int lowest)
    {
        if (c.Cuts < LeastCuts || s.RecommendedServiceLevel is not double level) return null;
        if (c.Missed > 0 && ByChance(c.Cuts, c.Missed, c.Aim) < Chance && c.Needed > s.FinalSafetyStock)
        {
            long floor = (long)Math.Ceiling(c.Needed - 1e-9);
            return new(c.ITEMNUM, c.Warehouse, SafetySuggestion.Raise, s.FinalSafetyStock, level, c.Cuts, c.Missed, c.Needed, safetyShort, over, price, floor, null,
                (floor - s.FinalSafetyStock) * price);
        }
        if (c.Missed == 0 && c.Needed <= 0 && over > 0 && level * 100 > lowest + 1e-9 && s.DynamicSafetyStock > 0)
        {
            double saved = s.DynamicSafetyStock * (1 - Normal.Quantile(lowest / 100.0) / Normal.Quantile(level));
            return new(c.ITEMNUM, c.Warehouse, SafetySuggestion.Lower, s.FinalSafetyStock, level, c.Cuts, 0, 0, safetyShort, over, price, null, lowest, -saved * price);
        }
        return null;
    }

    /// <summary>
    /// Puts the suggestion of an item in the plan of <paramref name="day"/> into a scenario of the planner's, with its
    /// evidence as the note; worked out anew, so that only what the evidence suggests now is taken.
    /// </summary>
    public string? Accept(Person by, long scenario, DateOnly day, string item, string warehouse)
    {
        if (by.Lacks(Right.Scenarios) is string no) return no;
        SafetySuggestion? found = Of(day)?.Items.FirstOrDefault(i => i.ITEMNUM == item && i.Warehouse == warehouse);
        return found == null ? $"No safety stock suggestion exists for item {item} in warehouse {warehouse}." : input.Set(by, scenario, found.Cell());
    }

    /// <summary>The latest backtest of the plan's own analysis made by the settings now; else why there is none.</summary>
    private (BacktestResult?, string?) Evidence()
    {
        string now = JsonSerializer.Serialize(BacktestBasis.Of(settings.Config()));
        bool any = false;
        foreach (BacktestRun run in backtests.List().Where(r => r.Analysis == BacktestStudy.Plan))
        {
            any = true;
            if (backtests.Find(run.Id) is BacktestResult found && found.Report.Parts.FirstOrDefault()?.Items != null && JsonSerializer.Serialize(found.Basis) == now) return (found, null);
        }
        return (null, any
            ? "No forecast and safety stock backtest has been run with the current settings. Run one on the Backtest page."
            : "No forecast and safety stock backtest has been run yet. Run one on the Backtest page.");
    }

    /// <summary>The items with a planner's floor or target in force on <paramref name="day"/>, or one in a scenario not yet published.</summary>
    private IEnumerable<(string, string)> Held(DateOnly day)
    {
        foreach (ScenarioOverlay o in production.ValidOn(day).Where(o => Overlays.IsFloor(o) || Overlays.IsService(o)))
            yield return (o.ITEMNUM!, o.Warehouse!);
        foreach (Scenario s in scenarios.List().Where(s => s.State != ScenarioStore.PublishedState))
            foreach (KeptOverlay k in scenarios.Overlays(s.Id).Where(k => Overlays.IsFloor(k.Overlay) || Overlays.IsService(k.Overlay)))
                yield return (k.Overlay.ITEMNUM!, k.Overlay.Warehouse!);
    }
}
