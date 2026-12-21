using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Accounts;
using QMS.Core.Demand;
using QMS.Core.Network;
using QMS.Core.Storage;

namespace QMS.Core.Decisions;

/// <summary>
/// A customer type of the ERP's (CUSTOMER_MASTER.CustomerType) with the customers it holds as of the latest import, and the
/// rank the planners gave it; a type ranked that the ERP no longer has holds no customers.
/// </summary>
public sealed record CustomerTypeRow(string CustomerType, long Customers, KeptCustomerTypeRank? Rank);

/// <summary>What the pages and the API show of the customer types and their ranks, and how a manager changes them.</summary>
public sealed class CustomerTypeDesk(PlanLake lake, CustomerTypeRanks ranks)
{
    private sealed record TypedCustomer(string CustomerCode, string? CustomerType);

    /// <summary>Whether the latest import has customer types at all: the ERP may not send them.</summary>
    public bool Typed() =>
        lake.Has(Customer.Table) && new LakeWarehouse(lake).ColumnsOf(Customer.Table).Contains(Sources.CustomerTypeColumn);

    /// <summary>The types of the latest import and those ranked, the ranked first by rank, then the rest by name.</summary>
    public List<CustomerTypeRow> List()
    {
        Dictionary<string, long> held = [];
        if (Typed())
            using (DataFrame rows = new LakeWarehouse(lake).Read(Customer.Table, "CustomerCode", Sources.CustomerTypeColumn))
                held = rows.AsQueryable<TypedCustomer>().Where(c => c.CustomerType != null && c.CustomerType != "").GroupBy(c => c.CustomerType!)
                    .Select(g => new { Type = g.Key, Customers = (long)g.Count() }).ToList().ToDictionary(t => t.Type, t => t.Customers);
        Dictionary<string, KeptCustomerTypeRank> kept = ranks.All().ToDictionary(k => k.CustomerType);
        return [.. held.Keys.Union(kept.Keys).Select(t => new CustomerTypeRow(t, held.GetValueOrDefault(t), kept.GetValueOrDefault(t)))
            .OrderBy(r => r.Rank?.Rank ?? long.MaxValue).ThenBy(r => r.CustomerType, StringComparer.Ordinal)];
    }

    /// <summary>The changes, the newest first.</summary>
    public List<KeptCustomerTypeRank?> Log() => ranks.Log();

    /// <summary>Ranks a type, which the latest import must have; why not, else null.</summary>
    public string? Set(Person by, string customerType, long rank, string? note)
    {
        if (by.Lacks(Right.DemandPriorities) is string no) return no;
        if (string.IsNullOrWhiteSpace(customerType)) return "A customer type is required.";
        if (!List().Any(r => r.CustomerType == customerType.Trim() && r.Customers > 0))
            return $"The customer type {customerType.Trim()} does not exist in the latest data import (CUSTOMER_MASTER.CustomerType).";
        try { ranks.Set(customerType, rank, note, by.Login); }
        catch (ArgumentException e) { return e.Message.Split(" (Parameter")[0]; }
        return null;
    }

    /// <summary>Takes a type's rank away; why not, else null.</summary>
    public string? Remove(Person by, string customerType, string? note) =>
        by.Lacks(Right.DemandPriorities) ?? (ranks.Remove(customerType, note, by.Login) ? null : $"The customer type {customerType.Trim()} has no rank.");
}
