using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Accounts;
using QMS.Core.Scenarios;
using QMS.Core.Storage;

namespace QMS.Core.Decisions;

/// <summary>An item as one looks at it before it is left out: what would be planned no more.</summary>
/// <param name="OnHand">The stock, in the warehouse asked of or all; null where there is none.</param>
/// <param name="Already">It is left out there already.</param>
public sealed record ItemGlance(string ITEMNUM, string? IDESC, double? OnHand, double? OnOrder, bool Already);

/// <summary>Items to leave out of planning, in a warehouse or all (null), and why: a reason of the list (<see cref="InputReasons.Inactive"/>), a note, or both.</summary>
public sealed record LeftOut(IReadOnlyList<string> Items, string? Warehouse = null, string? Reason = null, string? Note = null);

/// <summary>The items planning leaves out, kept by the planners: for the pages and the API alike, whoever asks is checked here.</summary>
public sealed class InactiveDesk(PlanLake lake, InactiveItems inactive, InputReasons reasons)
{
    private sealed record Master(string ITEMNUM, string? IDESC);

    private sealed record Place(string Warehouse);

    private sealed record Stock(string ITEMNUM, string Warehouse, double? QTYOH, double? IONOD);

    private sealed record Held(string ITEMNUM, double OnHand, double OnOrder);

    /// <summary>The items left out now, and what they are called.</summary>
    public List<(InactiveItem Item, string? IDESC)> Now()
    {
        List<InactiveItem> now = inactive.Now();
        Dictionary<string, string?> names = Names([.. now.Select(i => i.ITEMNUM).Distinct()]);
        return [.. now.Select(i => (i, names.GetValueOrDefault(i.ITEMNUM)))];
    }

    /// <summary>Those taken back, the last first.</summary>
    public List<InactiveItem> Past() => inactive.Past();

    public List<(string Code, string? Name)> Warehouses()
    {
        if (!lake.Has("IWI")) return [];
        using DataFrame places = new LakeWarehouse(lake).Read("IWI", "Warehouse");
        Dictionary<string, string> names = lake.WarehouseNames();
        return [.. places.AsQueryable<Place>().Distinct().ToList().Select(p => p.Warehouse).Order(StringComparer.Ordinal).Select(w => (w, names.GetValueOrDefault(w)))];
    }

    /// <summary>The items, with the stock and the orders that would no longer be planned; or which of them there are none of.</summary>
    public (List<ItemGlance> Found, string? Refusal) Look(IReadOnlyList<string> items, string? warehouse)
    {
        string[] chosen = Chosen(items);
        if (chosen.Length == 0) return ([], "Enter at least one item number.");
        if (warehouse != null && Warehouses().All(w => w.Code != warehouse)) return ([], $"Warehouse {warehouse} does not exist.");
        Dictionary<string, string?> names = Names(chosen);
        string[] unknown = [.. chosen.Where(i => !names.ContainsKey(i))];
        if (unknown.Length > 0) return ([], $"The following items do not exist in the item master: {string.Join(", ", unknown)}.");
        Dictionary<string, Held> held = [];
        if (lake.Has("STKOH_IWI_AVAIL"))
        {
            using DataFrame stock = new LakeWarehouse(lake).Read("STKOH_IWI_AVAIL", "ITEMNUM", "Warehouse", "QTYOH", "IONOD");
            held = Totals(stock.AsQueryable<Stock>(), chosen, warehouse).ToList().ToDictionary(h => h.ITEMNUM);
        }
        HashSet<string> already = [.. inactive.Now().Where(i => i.Warehouse == null || i.Warehouse == warehouse).Select(i => i.ITEMNUM)];
        return ([.. chosen.Select(i => new ItemGlance(i, names[i], held.GetValueOrDefault(i)?.OnHand, held.GetValueOrDefault(i)?.OnOrder, already.Contains(i)))], null);

        static IQueryable<Held> Totals(IQueryable<Stock> stock, string[] chosen, string? warehouse)
        {
            stock = stock.Where(s => chosen.Contains(s.ITEMNUM));
            if (warehouse != null) stock = stock.Where(s => s.Warehouse == warehouse);
            return from s in stock
                   group s by s.ITEMNUM into g
                   select new Held(g.Key, g.Sum(s => s.QTYOH ?? 0), g.Sum(s => s.IONOD ?? 0));
        }
    }

    /// <summary>Leaves the items out of every run from now on, all or none; how many were not yet.</summary>
    public (int Changed, string? Refusal) LeaveOut(Person by, LeftOut asked)
    {
        if (by.Lacks(Right.Items) is string no) return (0, no);
        string? warehouse = PlannersSql.Trimmed(asked.Warehouse);
        (List<ItemGlance> found, string? refusal) = Look(asked.Items ?? [], warehouse);
        if (refusal != null) return (0, refusal);
        try
        {
            string why = reasons.Say(InputReasons.Inactive, asked.Reason, asked.Note) ?? throw new ArgumentException("A reason is required.");
            // One left out everywhere is so here too: nothing is to be added, or it would stay out here once it is taken back.
            return (inactive.Set(found.Where(i => !i.Already).Select(i => i.ITEMNUM), warehouse, why, by.Login, asked.Reason), null);
        }
        catch (ArgumentException e) { return (0, char.ToUpperInvariant(e.Message[0]) + e.Message[1..]); }
    }

    /// <summary>Plans the items again from the next run on, as they were left out: in the warehouse, or everywhere (null); how many were.</summary>
    public (int Changed, string? Refusal) TakeBack(Person by, IReadOnlyList<string> items, string? warehouse)
    {
        if (by.Lacks(Right.Items) is string no) return (0, no);
        string[] chosen = Chosen(items ?? []);
        if (chosen.Length == 0) return (0, "Enter at least one item number.");
        warehouse = PlannersSql.Trimmed(warehouse);
        HashSet<string> there = [.. inactive.Now().Where(i => i.Warehouse == warehouse).Select(i => i.ITEMNUM)];
        string[] not = [.. chosen.Where(i => !there.Contains(i))];
        return not.Length > 0 ? (0, $"Not excluded {(warehouse == null ? "for all warehouses" : $"in warehouse {warehouse}")}: {string.Join(", ", not)}.") : (inactive.End(chosen, warehouse, by.Login), null);
    }

    private static string[] Chosen(IReadOnlyList<string> items) => [.. items.Where(i => !string.IsNullOrWhiteSpace(i)).Select(i => i.Trim()).Distinct()];

    private Dictionary<string, string?> Names(string[] items)
    {
        if (items.Length == 0 || !lake.Has("IIM")) return [];
        using DataFrame masters = new LakeWarehouse(lake).Read("IIM", "ITEMNUM", "IDESC");
        return masters.AsQueryable<Master>().Where(m => items.Contains(m.ITEMNUM)).ToList().DistinctBy(m => m.ITEMNUM).ToDictionary(m => m.ITEMNUM, m => m.IDESC?.Trim());
    }
}
