using Polars.CSharp.Linq;

namespace QMS.Core.LeadTime;

/// <summary>
/// A row of ITEM_SMART_LEADTIME: the lead time of an item from a vendor to a warehouse by a mode, prepare time and
/// transport time together, and where it came from.
/// </summary>
public sealed record SmartLeadTime(
    string ITEMNUM, string Warehouse, string VendorCode, string TransportMode, double? MeanLeadTime, double? ModeLeadTime, double? Q60LeadTime,
    double? Q90LeadTime, double? ExpSmoothedLeadTime, double? LeadTimeStd, double? Q60PrepDays, double? Q60TransportLeadTime, long? SampleCount,
    string Source, long TransportFallbackLevel, string? AirFlag, DateOnly LastUpdated, string? LeadTimeSource = null);

public static class SmartLeadTimes
{
    /// <summary>
    /// The lead time of each item, vendor, warehouse and mode it came by (<paramref name="preferences"/>): its prepare
    /// time and the transport time of the vendor's shipments by that mode, or of the vendor's lead time by it as set by
    /// hand. Rows with neither transport time are left out.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Each measure is the sum of the prepare time's and the transport time's, a missing one counting 0; the deviation is
    /// the square root of the product of theirs; the sample count the lesser of the two that exist. The source says what
    /// there was: SMART (both measured, level 0), SEMI_SMART_STATIC (prepare time measured, transport time set by hand,
    /// 1), MISSING_TRANSPORT (prepare time only, 2), NO_PREPARE (no prepare time, 3; FALLBACK_WLEAD before, though no
    /// WLEAD was used). The prepare time is the item's here, else elsewhere, else its vendor's here (<see cref="RouteLeadTimes.Prepare"/>).
    /// </para>
    /// <para>Python read the tables as they were, older rows included; <see cref="LeadTimeTables"/> passes this run's rows.</para>
    /// </remarks>
    public static IQueryable<SmartLeadTime> Of(
        IQueryable<TransportPreference> preferences, IQueryable<PrepareStats> prepare, IQueryable<TransportStats> transport,
        IQueryable<VendorLeadTime> vendors, DateOnly asOf, IQueryable<TransportOverride>? overrides = null,
        IQueryable<PrepareOverride>? prepareOverrides = null, IQueryable<LaneTransit>? laneDays = null)
    {
        IQueryable<TransportOverride> manual = overrides ?? Array.Empty<TransportOverride>().AsPolarsQueryable();
        IQueryable<LaneTransit> entered = laneDays ?? Array.Empty<LaneTransit>().AsPolarsQueryable();
        // The prepare time by its tiers (RouteLeadTimes.Prepare): overridden, the item's here, elsewhere, else its vendor's here.
        IQueryable<ItemPrepare> tiers = RouteLeadTimes.Prepare(preferences.Select(f => new ItemSupply(f.ITEMNUM, f.VendorCode, f.Warehouse)).Distinct(), prepare, prepareOverrides);
        var joined =
            from f in preferences
            join p in prepare on new { f.ITEMNUM, f.Warehouse, f.VendorCode } equals new { p.ITEMNUM, p.Warehouse, p.VendorCode } into prepared
            from p in prepared.DefaultIfEmpty()
            join t in transport on new { f.VendorCode, f.Warehouse, f.TransportMode } equals new { t.VendorCode, t.Warehouse, t.TransportMode } into shipped
            from t in shipped.DefaultIfEmpty()
            join v in vendors on new { f.VendorCode, f.TransportMode } equals new { v.VendorCode, v.TransportMode } into set
            from v in set.DefaultIfEmpty()
            join o in manual on new { f.VendorCode, f.TransportMode } equals new { o.VendorCode, o.TransportMode } into overridden
            from o in overridden.DefaultIfEmpty()
            join e in entered on new { f.VendorCode, f.TransportMode, f.Warehouse } equals new { e.VendorCode, e.TransportMode, e.Warehouse } into tariffed
            from e in tariffed.DefaultIfEmpty()
            join k in tiers on new { f.ITEMNUM, f.VendorCode, f.Warehouse } equals new { k.ITEMNUM, k.VendorCode, k.Warehouse }
            // A manual override is kept to: it stands for every measure of the transport, or of the prepare time; so do a lane's transit days of the tariffs, after it.
            let overriding = o != null ? (double?)o.TransportLeadTimeDays : e != null ? (double?)e.Days : null
            let setDays = v == null ? null : (double?)v.TransportLeadTimeDays
            let q60Prep = k.Days
            // Without the item's own prepare stats here, or with an override before them, its tier's days stand for each of their measures.
            let stands = p == null || k.Why != null
            let q60Measured = t == null ? null : t.Q60TransportLeadTime
            select new
            {
                f.ITEMNUM,
                f.Warehouse,
                f.VendorCode,
                f.TransportMode,
                Prep = p,
                Stands = stands,
                Q60Prep = q60Prep,
                Mean = overriding ?? (t == null ? null : t.MeanTransportLeadTime) ?? setDays,
                Usual = overriding ?? (t == null ? null : t.ModeTransportLeadTime) ?? setDays,
                Q60 = overriding ?? q60Measured ?? setDays,
                Q90 = overriding ?? (t == null ? null : t.Q90TransportLeadTime) ?? setDays,
                Described = "prepare " + k.Source + ", transport "
                    + (o != null ? RouteLeadTimes.Overridden + " (" + o.Why + ")" : e != null ? RouteLeadTimes.Lane + " (" + e.Why + ")" : q60Measured != null ? RouteLeadTimes.Measured : setDays != null ? RouteLeadTimes.FromMaster : RouteLeadTimes.None),
                Smoothed = t == null ? null : t.SmoothedTransportLeadTime,
                Deviation = t == null ? null : t.TransportLeadTimeStd,
                Shipments = t == null ? null : t.SampleCount,
                Level = q60Prep != null && q60Measured != null ? 0 : q60Prep != null && setDays != null ? 1 : q60Prep != null ? 2 : 3,
            };

        return
            from j in joined
            where j.Q60 != null
            let batches = j.Prep == null ? null : (long?)j.Prep.SampleCount
            orderby j.ITEMNUM, j.Warehouse, j.VendorCode, j.TransportMode
            select new SmartLeadTime(
                j.ITEMNUM,
                j.Warehouse,
                j.VendorCode,
                j.TransportMode,
                ((j.Stands ? j.Q60Prep : j.Prep.MeanPrepDays) ?? 0) + (j.Mean ?? 0),
                ((j.Stands ? j.Q60Prep : j.Prep.ModePrepDays) ?? 0) + (j.Usual ?? 0),
                (j.Q60Prep ?? 0) + (j.Q60 ?? 0),
                ((j.Stands ? j.Q60Prep : j.Prep.Q90PrepDays) ?? 0) + (j.Q90 ?? 0),
                ((j.Stands ? j.Q60Prep : j.Prep.ExpSmoothPrepDays) ?? 0) + (j.Smoothed ?? 0),
                Math.Sqrt(((j.Prep == null ? null : j.Prep.PrepStd) ?? 0) * (j.Deviation ?? 0)),
                j.Q60Prep,
                j.Q60,
                batches == null ? j.Shipments : j.Shipments == null ? batches : Math.Min(batches.Value, j.Shipments.Value),
                j.Level == 0 ? "SMART" : j.Level == 1 ? "SEMI_SMART_STATIC" : j.Level == 2 ? "MISSING_TRANSPORT" : "NO_PREPARE",
                j.Level,
                j.TransportMode.ToUpper() == "AIR" ? "Y" : null,
                asOf,
                j.Described);
    }
}
