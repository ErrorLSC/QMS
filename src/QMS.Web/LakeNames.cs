using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Storage;

namespace QMS.Web;

internal static class LakeNames
{
    private sealed record Site(string Warehouse, string? LDESC);

    /// <summary>What the warehouses are called (IWM), where they are called anything.</summary>
    public static Dictionary<string, string> WarehouseNames(this PlanLake lake)
    {
        if (!lake.Has("IWM")) return [];
        using DataFrame sites = new LakeWarehouse(lake).Read("IWM", "Warehouse", "LDESC");
        return sites.AsQueryable<Site>().Where(s => s.LDESC != null).ToList().DistinctBy(s => s.Warehouse).ToDictionary(s => s.Warehouse, s => s.LDESC!.Trim());
    }
}
