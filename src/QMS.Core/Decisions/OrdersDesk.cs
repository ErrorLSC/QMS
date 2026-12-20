using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Accounts;
using QMS.Core.Fcl;
using QMS.Core.Runs;
using QMS.Core.Scenarios;
using QMS.Core.Storage;

namespace QMS.Core.Decisions;

/// <summary>A warehouse an item may be ordered for.</summary>
public sealed record WarehouseChoice(string Code, string? Name);

/// <summary>An item to order by hand, and the warehouses it may be for: those that keep it, or any where none does yet.</summary>
public sealed record ItemChoice(string ITEMNUM, string? IDESC, IReadOnlyList<WarehouseChoice> Warehouses);

/// <summary>
/// The orders of a published plan: decided on, and placed by hand. For the pages and the API alike; whoever asks is
/// checked here.
/// </summary>
public sealed class OrdersDesk(PlanLake lake, Worklist worklist, ProductionOverrides production, RunSettings settings)
{
    private sealed record Name(string ITEMNUM, string? IDESC);

    private sealed record KeptAt(string ITEMNUM, string Warehouse);

    /// <summary>An item of the item master, to order by hand; null where there is none of that number.</summary>
    public ItemChoice? Find(string item)
    {
        LakeWarehouse masters = new(lake);
        using DataFrame items = masters.Read("IIM", "ITEMNUM", "IDESC"), kept = masters.Read("IWI", "ITEMNUM", "Warehouse");
        if (items.AsQueryable<Name>().Where(i => i.ITEMNUM == item).ToList().FirstOrDefault() is not Name found) return null;
        List<string> at = kept.AsQueryable<KeptAt>().Where(k => k.ITEMNUM == item).Select(k => k.Warehouse).Distinct().ToList();
        if (at.Count == 0) at = kept.AsQueryable<KeptAt>().Select(k => k.Warehouse).Distinct().ToList();
        Dictionary<string, string> names = lake.WarehouseNames();
        return new(item, found.IDESC?.Trim(), [.. at.Order(StringComparer.Ordinal).Select(w => new WarehouseChoice(w, names.GetValueOrDefault(w)))]);
    }

    /// <summary>The item's figures and routes as the plan of <paramref name="day"/> has them, or why they cannot be told.</summary>
    public (ItemQuote? Quote, string? Refusal) Quote(DateOnly day, string item, string warehouse)
    {
        try
        {
            CargoRules cargo = settings.Config().CargoRules;
            // A branch no table has: what is published is read, whatever waits in the draft.
            LakeStore published = new(lake, new LakeWarehouse(lake), day, "published-only") { Standing = production.ValidOn(day), Manual = production.PrioritiesOn(day) };
            return (ManualOrders.Quote(published, day, item, warehouse, cargo), null);
        }
        catch (Exception e) when (e is InvalidOperationException or InvalidDataException) { return (null, e.Message); }
    }

    /// <summary>Places an order by hand on the plan version <paramref name="seen"/>.</summary>
    public DecisionOutcome Order(Person by, ManualOrder order, long? seen) =>
        by.Lacks(Right.Orders) is string no ? new(null, DecisionRefusal.Invalid, no) : worklist.Order(order, seen, by.Login);

    /// <summary>
    /// The same by its route alone: the item's figures are the plan's, not the asker's, and a route planning may not take
    /// is refused.
    /// </summary>
    public DecisionOutcome Order(Person by, PlanLineKey line, long quantity, string reason, string? note, long? seen)
    {
        DecisionOutcome No(DecisionRefusal refusal, string why) => new(null, refusal, why);
        if (by.Lacks(Right.Orders) is string no) return No(DecisionRefusal.Invalid, no);
        if (worklist.Version(line.PlanDate) is not long version) return No(DecisionRefusal.NotPublished, $"No published plan exists for {line.PlanDate:yyyy-MM-dd}.");
        if (seen is long s && s != version) return No(DecisionRefusal.Republished, $"The plan of {line.PlanDate:yyyy-MM-dd} has been republished. Reload it and try again.");
        if (Find(line.ITEMNUM) is not ItemChoice item) return No(DecisionRefusal.NoSuchLine, $"Item {line.ITEMNUM} does not exist in the item master.");
        if (item.Warehouses.All(w => w.Code != line.Warehouse)) return No(DecisionRefusal.Invalid, $"Item {line.ITEMNUM} cannot be ordered for warehouse {line.Warehouse}.");
        (ItemQuote? quote, string? refusal) = Quote(line.PlanDate, line.ITEMNUM, line.Warehouse);
        if (quote is not ItemQuote q) return No(DecisionRefusal.Invalid, refusal ?? $"No figures are available for item {line.ITEMNUM} at warehouse {line.Warehouse}.");
        if (q.Routes.FirstOrDefault(r => r.VendorCode == line.VendorCode && r.TransportMode == line.TransportMode) is not ManualRoute r)
            return No(DecisionRefusal.NoSuchLine, $"Item {line.ITEMNUM} has no route from {line.VendorCode} by {line.TransportMode} to warehouse {line.Warehouse}.");
        if (r.Barred is string why) return No(DecisionRefusal.Invalid, $"The route from {line.VendorCode} by {line.TransportMode} is not available: {why}.");
        return Order(by, new(line, quantity, q.ITEMDESC, q.CXPPLC, r.LeadDays, r.ArrivalDate, q.MOQ, q.AvailableStock, q.OnOrder, q.SafetyStock, r.Forecast, q.DemandType, q.ActivityLevel,
            r.LeadTimeSource, reason, note), version);
    }

    /// <summary>Records the decisions, all or none, on the plan version <paramref name="seen"/>.</summary>
    public DecisionsOutcome Decide(Person by, DateOnly day, IReadOnlyList<DecisionRequest> requests, long? seen) =>
        by.Lacks(Right.Orders) is string no ? new([], DecisionRefusal.Invalid, no) : worklist.DecideAll(day, requests, seen, by.Login);
}
