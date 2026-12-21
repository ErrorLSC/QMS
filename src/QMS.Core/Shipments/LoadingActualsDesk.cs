using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Decisions;
using QMS.Core.Fcl;
using QMS.Core.Storage;

namespace QMS.Core.Shipments;

/// <summary>The loadings settled with the vendors against the sea shipments that went, for everyone to read.</summary>
public sealed class LoadingActualsDesk(ShipmentDesk shipments, LoadingAgreements agreements, PlanLake lake)
{
    private sealed record PoVendor(string PONUM, string VendorCode);

    /// <summary>Up to the latest shipment known; null where no shipment is.</summary>
    public LoadingComparison? Of()
    {
        List<Shipment> all = shipments.All();
        if (all.Count == 0) return null;
        DateOnly asOf = all.Max(s => s.Shipped);
        List<OpenCargoLine> plans = [];
        if (lake.Has(Consolidation.OpenName) && lake.PublishedDays(Consolidation.OpenName).Count > 0)
        {
            using DataFrame rows = lake.ReadAll(Consolidation.OpenName, PlanLake.Main);
            plans = rows.AsQueryable<OpenCargoLine>().ToList();
        }
        Dictionary<string, string> vendors = [];
        foreach (PoVendor p in shipments.Raw<PoVendor>("PO_DELIVERY_HISTORY_RAW", "PONUM", "VendorCode").Concat(shipments.Raw<PoVendor>("PO_INTRANSIT_RAW", "PONUM", "VendorCode")))
            vendors.TryAdd(p.PONUM, p.VendorCode);
        return LoadingActuals.Of(agreements.History(), all, shipments.Actuals(), plans, vendors, asOf);
    }
}
