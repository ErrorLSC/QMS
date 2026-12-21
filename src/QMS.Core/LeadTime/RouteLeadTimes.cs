using Polars.CSharp;
using Polars.CSharp.Linq;

namespace QMS.Core.LeadTime;

/// <summary>
/// Transport days that come before the measured ones (a scenario's cell), and why: <c>scenario 'name': note</c>.
/// </summary>
public sealed record TransportOverride(string VendorCode, string TransportMode, long TransportLeadTimeDays, string Why);

/// <summary>
/// The days a vendor takes to have an order ready that come before the measured ones (a scenario's cell), and why: for
/// <paramref name="ITEMNUM"/> only, or for all its items where null. An item's own come before its vendor's.
/// </summary>
public sealed record PrepareOverride(string VendorCode, long PrepareDays, string Why, string? ITEMNUM = null);

/// <summary>A vendor's shipments by a mode to a warehouse: what a route's transport time is found for.</summary>
public sealed record VendorLane(string VendorCode, string TransportMode, string Warehouse);

/// <summary>
/// The transport days of a lane by the three tiers (<see cref="RouteLeadTimes.Transport"/>): <paramref name="Days"/> as
/// taken, from <paramref name="Source"/> (why, where overridden); <paramref name="BaseDays"/> the days below any override,
/// which a prepare time left by a total lead time is found with. Days are as measured, not rounded.
/// </summary>
/// <remarks>No property but the columns: the LINQ provider reads a record's properties as its columns.</remarks>
/// <summary>A lane's transit days from the freight tariffs (a vendor's lane to a warehouse by a mode), and how they were found.</summary>
public sealed record LaneTransit(string VendorCode, string TransportMode, string Warehouse, double Days, string Why);

public sealed record LaneTransport(string VendorCode, string TransportMode, string Warehouse, double? Days, double? BaseDays, string Source, string? Why);

/// <summary>An item from a vendor to a warehouse: what a prepare time is found for.</summary>
public sealed record ItemSupply(string ITEMNUM, string VendorCode, string Warehouse);

/// <summary>An item's prepare days from a vendor to a warehouse by the tiers (<see cref="RouteLeadTimes.Prepare"/>), and which ("Override (why)" where overridden, <paramref name="Why"/> null where not); none where none is.</summary>
public sealed record ItemPrepare(string ITEMNUM, string VendorCode, string Warehouse, double? Days, string Source, string? Why);

/// <summary>
/// A route's lead time is its prepare time and its transport time, each found by tiers and each saying where it came
/// from: one definition for SmartMRP's routes, the smart lead times and the ETAs.
/// </summary>
/// <remarks>
/// Transport, by lane (vendor, mode, warehouse): a manual override (a scenario's), else the 60th percentile of the
/// lane's shipments, else VENDOR_MASTER's days set by hand. Prepare, by item, vendor and warehouse: a manual override (a
/// scenario's) for the item from the vendor, else for all the vendor's items, else the 60th percentile of the item's from that vendor to that warehouse, else to another (the most), else the median of the vendor's items' to
/// that warehouse. Where neither tier has days, the route has no lead time: it is not planned by a guess, but said to
/// have none. The prepare percentiles count the lines still waiting (<see cref="OpenWaits"/>). IWI's lead time (WLEAD) is not a route's and is not used.
/// </remarks>
public static class RouteLeadTimes
{
    public const string Overridden = "Override", Lane = "Lane", Measured = "Stats", FromMaster = "VendorMaster", None = "None";

    public const string OtherWarehouse = "OtherWarehouse", VendorStats = "VendorStats";

    /// <summary>
    /// The prepare days of each of <paramref name="supplies"/>: overridden for the item, else for its vendor, else the item's from the vendor
    /// to the warehouse, else to another (the most), else the median of the vendor's items' to the warehouse (60th percentiles all); none where none is.
    /// </summary>
    public static IQueryable<ItemPrepare> Prepare(IQueryable<ItemSupply> supplies, IQueryable<PrepareStats> stats, IQueryable<PrepareOverride>? overrides = null)
    {
        IQueryable<PrepareOverride> manual = overrides ?? Array.Empty<PrepareOverride>().AsPolarsQueryable();
        var elsewhere =
            from p in stats
            where p.Q60PrepDays != null
            group p.Q60PrepDays!.Value by new { p.ITEMNUM, p.VendorCode } into g
            select new { g.Key.ITEMNUM, g.Key.VendorCode, Days = g.Max() };
        var pooled =
            from p in stats
            where p.Q60PrepDays != null
            group p.Q60PrepDays!.Value by new { p.VendorCode, p.Warehouse } into g
            select new { g.Key.VendorCode, g.Key.Warehouse, Days = g.Quantile(0.5, QuantileMethod.Linear) };
        return
            from k in supplies
            join h in stats on new { k.ITEMNUM, k.VendorCode, k.Warehouse } equals new { h.ITEMNUM, h.VendorCode, h.Warehouse } into here
            from h in here.DefaultIfEmpty()
            join e in elsewhere on new { k.ITEMNUM, k.VendorCode } equals new { e.ITEMNUM, e.VendorCode } into there
            from e in there.DefaultIfEmpty()
            join v in pooled on new { k.VendorCode, k.Warehouse } equals new { v.VendorCode, v.Warehouse } into vendor
            from v in vendor.DefaultIfEmpty()
            join i in manual.Where(o => o.ITEMNUM != null) on new { k.ITEMNUM, k.VendorCode } equals new { ITEMNUM = i.ITEMNUM!, i.VendorCode } into itself
            from i in itself.DefaultIfEmpty()
            join a in manual.Where(o => o.ITEMNUM == null) on k.VendorCode equals a.VendorCode into all
            from a in all.DefaultIfEmpty()
            let set = i != null ? (double?)i.PrepareDays : a != null ? (double?)a.PrepareDays : null
            let why = i != null ? i.Why : a != null ? a.Why : null
            let own = h == null ? null : h.Q60PrepDays
            let other = e == null ? null : (double?)e.Days
            let pool = v == null ? null : v.Days
            select new ItemPrepare(k.ITEMNUM, k.VendorCode, k.Warehouse, set ?? own ?? other ?? pool,
                set != null ? Overridden + " (" + why + ")" : own != null ? Measured : other != null ? OtherWarehouse : pool != null ? VendorStats : None,
                why);
    }

    /// <summary>"transport Stats", "transport Override (scenario 'x': note)".</summary>
    public static string Describe(string what, string source, string? why) => what + " " + source + (why == null ? "" : " (" + why + ")");

    /// <summary>
    /// The transport days of each lane of <paramref name="lanes"/>: overridden, else the lane's transit days of the freight
    /// tariffs (<paramref name="laneDays"/>), else measured, else set by hand (<paramref name="master"/>); none where none is
    /// (<see cref="None"/>).
    /// </summary>
    public static IQueryable<LaneTransport> Transport(
        IQueryable<VendorLane> lanes, IQueryable<TransportStats> stats, IQueryable<VendorLeadTime> master, IQueryable<TransportOverride>? overrides,
        IQueryable<LaneTransit>? laneDays = null)
    {
        IQueryable<TransportOverride> manual = overrides ?? Array.Empty<TransportOverride>().AsPolarsQueryable();
        IQueryable<LaneTransit> entered = laneDays ?? Array.Empty<LaneTransit>().AsPolarsQueryable();
        return
            from l in lanes
            join s in stats on new { l.VendorCode, l.TransportMode, l.Warehouse } equals new { s.VendorCode, s.TransportMode, s.Warehouse } into shipped
            from s in shipped.DefaultIfEmpty()
            join m in master on new { l.VendorCode, l.TransportMode } equals new { m.VendorCode, m.TransportMode } into set
            from m in set.DefaultIfEmpty()
            join o in manual on new { l.VendorCode, l.TransportMode } equals new { o.VendorCode, o.TransportMode } into overridden
            from o in overridden.DefaultIfEmpty()
            join t in entered on new { l.VendorCode, l.TransportMode, l.Warehouse } equals new { t.VendorCode, t.TransportMode, t.Warehouse } into tariffed
            from t in tariffed.DefaultIfEmpty()
            let measured = s == null ? null : s.Q60TransportLeadTime
            let based = (t == null ? null : (double?)t.Days) ?? measured ?? (m == null ? null : (double?)m.TransportLeadTimeDays)
            select new LaneTransport(
                l.VendorCode, l.TransportMode, l.Warehouse,
                o != null ? (double?)o.TransportLeadTimeDays : based,
                based,
                o != null ? Overridden : t != null ? Lane : measured != null ? Measured : m != null ? FromMaster : None,
                o != null ? o.Why : t != null ? t.Why : null);
    }

    /// <summary>The lanes of some routes, once each.</summary>
    public static IQueryable<VendorLane> Lanes<T>(IQueryable<T> routes, System.Linq.Expressions.Expression<Func<T, VendorLane>> lane) => routes.Select(lane).Distinct();
}
