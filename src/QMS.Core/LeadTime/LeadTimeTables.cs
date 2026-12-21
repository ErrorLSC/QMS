using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Changes;
using QMS.Core.Fcl;
using QMS.Core.Route;
using QMS.Core.Storage;

namespace QMS.Core.LeadTime;

/// <summary>What one run of the lead-time analysis did to each of its tables, in the order they are written.</summary>
public sealed record LeadTimeRun(
    TableReplacement Transport, TableReplacement Prepare, TableReplacement Preferences, TableReplacement Behaviors, TableReplacement Profiles, TableReplacement Smart)
{
    public IEnumerable<(string Table, TableReplacement Replaced)> Tables =>
    [
        (LeadTimeTables.Transport, Transport), (LeadTimeTables.Prepare, Prepare), (LeadTimeTables.Preferences, Preferences),
        (LeadTimeTables.Behaviors, Behaviors), (LeadTimeTables.Profiles, Profiles), (LeadTimeTables.Smart, Smart),
    ];
}

/// <summary>
/// The tables of the lead-time analysis: VENDOR_TRANSPORT_STATS (with the freight charges), ITEM_PREPARE_LT_STATS,
/// ITEM_TRANSPORT_PREFERENCE, ITEM_DELIVERY_BEHAVIOR_STATS, ITEM_BATCH_PROFILE and ITEM_SMART_LEADTIME. Each is a
/// snapshot of the deliveries up to a day, replaced on each run; they have no log.
/// </summary>
/// <remarks>
/// Python upserted these tables and never deleted a row, and its transport stats read the table they then wrote: what
/// they held hung on the days and the order of earlier runs, and rows of modes, items and vendors that no longer came out
/// stayed (and were picked by Python's dynamic MRP on a tie). Here they hang on the deliveries alone.
/// </remarks>
public static class LeadTimeTables
{
    public const string Transport = "VENDOR_TRANSPORT_STATS", Prepare = "ITEM_PREPARE_LT_STATS", Preferences = "ITEM_TRANSPORT_PREFERENCE",
        Behaviors = "ITEM_DELIVERY_BEHAVIOR_STATS", Profiles = "ITEM_BATCH_PROFILE", Smart = "ITEM_SMART_LEADTIME";

    private static readonly string[] Updated = ["LastUpdated"];

    /// <summary>The columns that identify a row of each table.</summary>
    public static readonly IReadOnlyDictionary<string, string[]> Keys = new Dictionary<string, string[]>
    {
        [Transport] = ["VendorCode", "TransportMode", "Warehouse"],
        [Prepare] = ["ITEMNUM", "VendorCode", "Warehouse"],
        [Preferences] = ["ITEMNUM", "Warehouse", "VendorCode", "TransportMode"],
        [Behaviors] = ["VendorCode", "TransportMode", "Warehouse", "ITEMNUM"],
        [Profiles] = ["VendorCode", "TransportMode", "Warehouse", "ITEMNUM"],
        [Smart] = ["ITEMNUM", "Warehouse", "VendorCode", "TransportMode"],
    };

    /// <summary>
    /// Analyses the deliveries up to <paramref name="asOf"/> and puts the results in place of the tables' rows, all in one
    /// transaction (the open PO lines count in the prepare times, as waiting at least so long: <see cref="OpenWaits"/>): the transport stats, their mode correction by no earlier stats (on the warehouse's deliveries it comes
    /// out the same with Python's), with the freight charges fitted to the routes by the invoices up to the day; the prepare stats; the transport
    /// preferences and the delivery behavior by these transport stats; the batch profiles from this behavior; and the smart
    /// lead times from the three and the vendors' lead times. Every row is dated <paramref name="asOf"/>.
    /// </summary>
    public static LeadTimeRun Update(ITableStore store, DateOnly asOf)
    {
        LeadTimeRun? run = null;
        store.Step(() =>
        {
            using Sources source = new(store);
            IQueryable<Delivery> delivered = source.Deliveries();

            using DataFrame shipped = TransportLeadTimes.Of(delivered, Array.Empty<TransportStats>().AsPolarsQueryable(), asOf).ToDataFrame();
            IQueryable<TransportStats> stats = shipped.AsQueryable<TransportStats>();
            using DataFrame prepared = PrepareLeadTimes.Of(delivered, source.OpenLines(), asOf).ToDataFrame();
            using DataFrame preferred = TransportPreferences.Of(delivered, stats, asOf).ToDataFrame();
            using DataFrame behaved = DeliveryBehaviors.Of(delivered, stats, asOf).ToDataFrame();
            using DataFrame profiles = DeliveryBehaviors.Profiles(behaved.AsQueryable<DeliveryBehavior>(), asOf).ToDataFrame();

            using DataFrame smart = SmartLeadTimes.Of(
                preferred.AsQueryable<TransportPreference>(), prepared.AsQueryable<PrepareStats>(), stats, source.Vendors(activeOnly: false), asOf, source.TransportOverrides(), source.PrepareOverrides(), source.LaneTransits()).ToDataFrame();

            using DataFrame transport = WithFreight(stats, FreightCharges.Of(source.Invoices(), source.Rates(), source.VendorCodes(), asOf), asOf).ToDataFrame();

            run = new(
                store.Replace(Transport, transport, new(Keys[Transport], Excluded: Updated)),
                store.Replace(Prepare, prepared, new(Keys[Prepare], Excluded: Updated)),
                store.Replace(Preferences, preferred, new(Keys[Preferences], Excluded: Updated)),
                store.Replace(Behaviors, behaved, new(Keys[Behaviors], Excluded: Updated)),
                store.Replace(Profiles, profiles, new(Keys[Profiles], Excluded: Updated)),
                store.Replace(Smart, smart, new(Keys[Smart], Excluded: Updated)));
        });
        return run!;
    }

    /// <summary>
    /// The routes' master data as the lead-time step finds them as of <paramref name="asOf"/>, from the deliveries and
    /// invoices up to that day (not the tables stored): what a backtest plans by at a cut. Today's vendors, items and
    /// switched-off routes.
    /// </summary>
    public static RouteMasters MastersAt(Sources source, DateOnly asOf, CargoRules cargo)
    {
        IQueryable<Delivery> delivered = source.Deliveries();
        IQueryable<TransportStats> stats = TransportLeadTimes.Of(delivered, Array.Empty<TransportStats>().AsPolarsQueryable(), asOf);
        IQueryable<TransportStats> transport = WithFreight(stats, FreightCharges.Of(source.Invoices(), source.Rates(), source.VendorCodes(), asOf), asOf);
        return new RouteMasters(
            TransportPreferences.Of(delivered, stats, asOf), source.Weights(cargo), transport, source.Vendors(activeOnly: true), PrepareLeadTimes.Of(delivered, source.OpenLines(), asOf),
            source.WarehouseItems(), source.Inactive(), source.TransportOverrides(), Priorities: source.Priorities(), PrepareOverrides: source.PrepareOverrides(), Lanes: source.LaneTransits());
    }

    /// <summary>
    /// The transport stats with the freight charges of their routes, and a row of its own for each route fitted that has
    /// no stats. A route whose global code has no vendor code has no row to go in.
    /// </summary>
    public static IQueryable<TransportStats> WithFreight(IQueryable<TransportStats> stats, IQueryable<FreightFit> charges, DateOnly asOf)
    {
        IQueryable<FreightFit> routed = charges.Where(f => f.VendorCode != null);

        IQueryable<TransportStats> charged =
            from s in stats
            join f in routed on new { s.VendorCode, s.TransportMode, s.Warehouse } equals new { VendorCode = f.VendorCode!, f.TransportMode, f.Warehouse } into fitted
            from f in fitted.DefaultIfEmpty()
            select new TransportStats(
                s.VendorCode, s.TransportMode, s.Warehouse, s.MeanTransportLeadTime, s.TransportLeadTimeStd, s.ModeTransportLeadTime,
                s.Q60TransportLeadTime, s.Q90TransportLeadTime, s.SmoothedTransportLeadTime, s.SampleCount,
                f == null ? null : f.CostPerKg, f == null ? null : f.BaseCharge, s.LastUpdated);

        IQueryable<TransportStats> alone =
            from f in routed
            join s in stats on new { VendorCode = f.VendorCode!, f.TransportMode, f.Warehouse } equals new { s.VendorCode, s.TransportMode, s.Warehouse } into found
            from s in found.DefaultIfEmpty()
            where s == null
            select new TransportStats(f.VendorCode!, f.TransportMode, f.Warehouse, null, null, null, null, null, null, null, f.CostPerKg, f.BaseCharge, asOf);

        return charged.Concat(alone).OrderBy(s => s.VendorCode).ThenBy(s => s.TransportMode).ThenBy(s => s.Warehouse);
    }
}
