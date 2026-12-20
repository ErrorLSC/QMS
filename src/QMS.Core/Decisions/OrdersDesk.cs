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

    /// <summary>Records the decisions, all or none, on the plan version <paramref name="seen"/>.</summary>
    public DecisionsOutcome Decide(Person by, DateOnly day, IReadOnlyList<DecisionRequest> requests, long? seen) =>
        by.Lacks(Right.Orders) is string no ? new([], DecisionRefusal.Invalid, no) : worklist.DecideAll(day, requests, seen, by.Login);
}
