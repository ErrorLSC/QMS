using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Changes;
using QMS.Core.Storage;

namespace QMS.Core.LeadTime;

/// <summary>What one run of the lead-time analysis wrote to each of its tables.</summary>
public sealed record LeadTimeRun(
    TableDelta Transport, TableDelta Prepare, TableDelta Preferences, TableDelta Behaviors, TableDelta Profiles, TableDelta Smart, TableDelta Freight)
    : IDisposable
{
    /// <summary>The tables in the order they were written, with what was written to each.</summary>
    public IEnumerable<(string Table, TableDelta Delta)> Tables =>
    [
        (LeadTimeTables.Transport, Transport), (LeadTimeTables.Prepare, Prepare), (LeadTimeTables.Preferences, Preferences),
        (LeadTimeTables.Behaviors, Behaviors), (LeadTimeTables.Profiles, Profiles), (LeadTimeTables.Smart, Smart), (LeadTimeTables.Transport + " (freight)", Freight),
    ];

    public void Dispose()
    {
        foreach (var (_, delta) in Tables) delta.Dispose();
    }
}

/// <summary>
/// The tables of the lead-time analysis: VENDOR_TRANSPORT_STATS (with the freight charges), ITEM_PREPARE_LT_STATS,
/// ITEM_TRANSPORT_PREFERENCE, ITEM_DELIVERY_BEHAVIOR_STATS, ITEM_BATCH_PROFILE and ITEM_SMART_LEADTIME. Rows are inserted
/// and updated, never deleted, as Python wrote them; they have no log.
/// </summary>
public static class LeadTimeTables
{
    public const string Transport = "VENDOR_TRANSPORT_STATS", Prepare = "ITEM_PREPARE_LT_STATS", Preferences = "ITEM_TRANSPORT_PREFERENCE",
        Behaviors = "ITEM_DELIVERY_BEHAVIOR_STATS", Profiles = "ITEM_BATCH_PROFILE", Smart = "ITEM_SMART_LEADTIME";

    private static readonly string[] Updated = ["LastUpdated"];

    /// <summary>
    /// Analyses the deliveries up to <paramref name="asOf"/> and writes what differs, in one transaction, each step reading
    /// the tables as the steps before left them, in Python's order: transport stats (from themselves as they were),
    /// prepare stats, transport preferences, delivery behavior, batch profiles (from the behavior table), the smart lead
    /// times from the first three and the vendors' lead times, and the freight charges, into the transport stats' CostPerKg
    /// and BaseCharge only. A row that comes out the same keeps its LastUpdated.
    /// </summary>
    /// <param name="changedAt">See <see cref="TableDelta.Between"/>.</param>
    public static LeadTimeRun Update(DuckDbAdbc database, DateOnly asOf, DateTime changedAt)
    {
        LeadTimeRun? run = null;
        database.InTransaction(() =>
        {
            var writer = new TableWriter(database);
            using DataFrame deliveries = database.Query("SELECT * FROM PO_DELIVERY_HISTORY_RAW");
            IQueryable<Delivery> delivered = deliveries.AsQueryable<Delivery>();

            TableDelta transport;
            using (DataFrame previous = database.Query($"SELECT * FROM {Transport}"))
            using (DataFrame stats = TransportLeadTimes.Of(delivered, previous.AsQueryable<TransportStats>(), asOf)
                .Select(s => new
                {
                    s.VendorCode, s.TransportMode, s.Warehouse, s.MeanTransportLeadTime, s.TransportLeadTimeStd, s.ModeTransportLeadTime,
                    s.Q60TransportLeadTime, s.Q90TransportLeadTime, s.SmoothedTransportLeadTime, s.SampleCount, s.LastUpdated,
                })
                .ToDataFrame())
                transport = writer.Update(Transport, stats, new(["VendorCode", "TransportMode", "Warehouse"], Excluded: Updated), changedAt, "Transport lead time analysed");

            TableDelta prepare;
            using (DataFrame stats = PrepareLeadTimes.Of(delivered, asOf).ToDataFrame())
                prepare = writer.Update(Prepare, stats, new(["ITEMNUM", "VendorCode", "Warehouse"], Excluded: Updated), changedAt, "Prepare lead time analysed");

            TableDelta preferences;
            using (DataFrame stats = database.Query($"SELECT * FROM {Transport}"))
            using (DataFrame found = TransportPreferences.Of(delivered, stats.AsQueryable<TransportStats>(), asOf).ToDataFrame())
                preferences = writer.Update(
                    Preferences, found, new(["ITEMNUM", "Warehouse", "VendorCode", "TransportMode"], Excluded: Updated), changedAt, "Transport preference analysed");

            TableDelta behaviors;
            using (DataFrame stats = database.Query($"SELECT * FROM {Transport}"))
            using (DataFrame found = DeliveryBehaviors.Of(delivered, stats.AsQueryable<TransportStats>(), asOf).ToDataFrame())
                behaviors = writer.Update(
                    Behaviors, found, new(["VendorCode", "TransportMode", "Warehouse", "ITEMNUM"], Excluded: Updated), changedAt, "Delivery behavior analysed");

            TableDelta profiles;
            using (DataFrame behaved = database.Query($"SELECT * FROM {Behaviors}"))
            using (DataFrame found = DeliveryBehaviors.Profiles(behaved.AsQueryable<DeliveryBehavior>(), asOf).ToDataFrame())
                profiles = writer.Update(
                    Profiles, found, new(["VendorCode", "TransportMode", "Warehouse", "ITEMNUM"], Excluded: Updated), changedAt, "Batch profile analysed");

            using DataFrame preferred = database.Query($"SELECT * FROM {Preferences}"), prepared = database.Query($"SELECT * FROM {Prepare}");
            using DataFrame shipped = database.Query($"SELECT * FROM {Transport}");
            using DataFrame vendors = database.Query("SELECT VendorCode, TransportMode, TransportLeadTimeDays FROM VENDOR_MASTER");
            using DataFrame smart = SmartLeadTimes.Of(
                preferred.AsQueryable<TransportPreference>(), prepared.AsQueryable<PrepareStats>(), shipped.AsQueryable<TransportStats>(),
                vendors.AsQueryable<VendorLeadTime>(), asOf).ToDataFrame();
            TableDelta smartDelta = writer.Update(
                Smart, smart, new(["ITEMNUM", "Warehouse", "VendorCode", "TransportMode"], Excluded: Updated), changedAt, "Smart lead time analysed");

            using DataFrame invoices = database.Query("SELECT * FROM PO_FREIGHT_CHARGE"), rates = database.Query("SELECT * FROM MULTICURRENCY");
            using DataFrame codes = database.Query("SELECT DISTINCT VendorCode, GlobalCode FROM VENDOR_MASTER");
            // A route whose global code has no vendor code has no row to go in.
            using DataFrame charges = FreightCharges.Of(invoices.AsQueryable<FreightInvoice>(), rates.AsQueryable<CurrencyRate>(), codes.AsQueryable<VendorGlobalCode>())
                .Where(f => f.VendorCode != null)
                .Select(f => new { VendorCode = f.VendorCode!, f.TransportMode, f.Warehouse, f.BaseCharge, f.CostPerKg })
                .ToDataFrame();
            TableDelta freight = writer.Update(Transport, charges, new(["VendorCode", "TransportMode", "Warehouse"]), changedAt, "Freight charge fitted");

            run = new(transport, prepare, preferences, behaviors, profiles, smartDelta, freight);
        });
        return run!;
    }
}
