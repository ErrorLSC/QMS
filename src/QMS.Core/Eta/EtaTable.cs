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
    public static TableReplacement Update(DuckDbAdbc database, DateOnly asOf)
    {
        TableReplacement? replaced = null;
        database.InTransaction(() =>
        {
            using DataFrame lines = database.Query("SELECT * FROM PO_INTRANSIT_RAW"), smart = database.Query($"SELECT * FROM {LeadTimeTables.Smart}");
            using DataFrame profiles = database.Query($"SELECT * FROM {LeadTimeTables.Profiles}"), behaviors = database.Query($"SELECT * FROM {LeadTimeTables.Behaviors}");
            using DataFrame transport = database.Query($"SELECT * FROM {LeadTimeTables.Transport}");
            using DataFrame vendors = database.Query("SELECT VendorCode, TransportMode, TransportLeadTimeDays FROM VENDOR_MASTER");
            using DataFrame items = database.Query("SELECT ITEMNUM, Warehouse, WLEAD, WSAFE FROM IWI"), deliveries = database.Query("SELECT * FROM PO_DELIVERY_HISTORY_RAW");
            EtaData data = new(
                lines.AsQueryable<OpenLine>(), smart.AsQueryable<SmartLeadTime>(), profiles.AsQueryable<BatchProfile>(), behaviors.AsQueryable<DeliveryBehavior>(),
                transport.AsQueryable<TransportStats>(), vendors.AsQueryable<VendorLeadTime>(), items.AsQueryable<WarehouseItem>(), deliveries.AsQueryable<Delivery>());
            using DataFrame etas = Etas.Of(data, asOf).ToDataFrame();
            replaced = new TableWriter(database).Replace(Name, etas, new(Key));
        });
        return replaced!;
    }
}
