using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Changes;
using QMS.Core.Demand;
using QMS.Core.LeadTime;
using QMS.Core.Storage;

namespace QMS.Core.Eta;

/// <summary>PO_ETA_RECOMMENDATION, the ETAs of the open PO lines: a snapshot, replaced on each run.</summary>
public static class EtaTable
{
    public const string Name = "PO_ETA_RECOMMENDATION";

    /// <summary>The columns that identify a row: a PO line of an item at a warehouse.</summary>
    public static readonly string[] Key = ["ITEMNUM", "Warehouse", "PONUM", "POLINE"];

    /// <summary>
    /// Computes the ETAs as of <paramref name="asOf"/> from PO_INTRANSIT_RAW and the lead-time tables, and puts them in
    /// place of the table's rows. A missing text is null, where Python wrote "None".
    /// </summary>
    public static TableReplacement Update(ITableStore store, DateOnly asOf)
    {
        TableReplacement? replaced = null;
        store.Step(() =>
        {
            using Sources source = new(store);
            EtaData data = new(
                source.OpenLines(), source.Table(LeadTimeTables.Smart).AsQueryable<SmartLeadTime>(), source.Table(LeadTimeTables.Profiles).AsQueryable<BatchProfile>(),
                source.Table(LeadTimeTables.Behaviors).AsQueryable<DeliveryBehavior>(), source.Table(LeadTimeTables.Transport).AsQueryable<TransportStats>(),
                source.Vendors(activeOnly: false), source.WarehouseItems(), source.Deliveries(), source.TransportOverrides(),
                source.Table(LeadTimeTables.Prepare).AsQueryable<PrepareStats>(), source.PrepareOverrides(), source.LaneTransits());
            using DataFrame etas = Etas.Of(data, asOf).ToDataFrame();
            replaced = store.Replace(Name, etas, new(Key));
        });
        return replaced!;
    }
}
