using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Changes;
using QMS.Core.Storage;

namespace QMS.Core.LeadTime;

/// <summary>What one run of the lead-time analysis wrote to each of its tables.</summary>
public sealed record LeadTimeRun(TableDelta Transport, TableDelta Prepare, TableDelta Preferences, TableDelta Smart) : IDisposable
{
    public void Dispose()
    {
        Transport.Dispose();
        Prepare.Dispose();
        Preferences.Dispose();
        Smart.Dispose();
    }
}

/// <summary>
/// The tables of the lead-time analysis: VENDOR_TRANSPORT_STATS, ITEM_PREPARE_LT_STATS, ITEM_TRANSPORT_PREFERENCE and
/// ITEM_SMART_LEADTIME. Rows are inserted and updated, never deleted, as Python wrote them; they have no log.
/// </summary>
public static class LeadTimeTables
{
    public const string Transport = "VENDOR_TRANSPORT_STATS", Prepare = "ITEM_PREPARE_LT_STATS", Preferences = "ITEM_TRANSPORT_PREFERENCE",
        Smart = "ITEM_SMART_LEADTIME";

    private static readonly string[] Updated = ["LastUpdated"];

    /// <summary>
    /// Analyses the deliveries up to <paramref name="asOf"/> and writes what differs, in one transaction, each step reading
    /// the tables as the steps before left them: transport stats (from themselves as they were), prepare stats, transport
    /// preferences, and the smart lead times from all three and the vendors' lead times. A row that comes out the same
    /// keeps its LastUpdated. The transport stats leave CostPerKg and BaseCharge, of the freight charges, as they are.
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

            using DataFrame preferred = database.Query($"SELECT * FROM {Preferences}"), prepared = database.Query($"SELECT * FROM {Prepare}");
            using DataFrame shipped = database.Query($"SELECT * FROM {Transport}");
            using DataFrame vendors = database.Query("SELECT VendorCode, TransportMode, TransportLeadTimeDays FROM VENDOR_MASTER");
            using DataFrame smart = SmartLeadTimes.Of(
                preferred.AsQueryable<TransportPreference>(), prepared.AsQueryable<PrepareStats>(), shipped.AsQueryable<TransportStats>(),
                vendors.AsQueryable<VendorLeadTime>(), asOf).ToDataFrame();
            run = new(transport, prepare, preferences,
                writer.Update(Smart, smart, new(["ITEMNUM", "Warehouse", "VendorCode", "TransportMode"], Excluded: Updated), changedAt, "Smart lead time analysed"));
        });
        return run!;
    }
}
