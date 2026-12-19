using Polars.CSharp.Linq;

namespace QMS.Core.LeadTime;

/// <summary>
/// Transport days that come before the measured ones (a scenario's cell), and why: <c>scenario 'name': note</c>.
/// </summary>
public sealed record TransportOverride(string VendorCode, string TransportMode, long TransportLeadTimeDays, string Why);

/// <summary>A vendor's shipments by a mode to a warehouse: what a route's transport time is found for.</summary>
public sealed record VendorLane(string VendorCode, string TransportMode, string Warehouse);

/// <summary>
/// The transport days of a lane by the three tiers (<see cref="RouteLeadTimes.Transport"/>): <paramref name="Days"/> as
/// taken, from <paramref name="Source"/> (why, where overridden); <paramref name="BaseDays"/> the days below any override,
/// which a prepare time left by a total lead time is found with. Days are as measured, not rounded.
/// </summary>
/// <remarks>No property but the columns: the LINQ provider reads a record's properties as its columns.</remarks>
public sealed record LaneTransport(string VendorCode, string TransportMode, string Warehouse, double? Days, double? BaseDays, string Source, string? Why);

/// <summary>
/// A route's lead time is its prepare time and its transport time, each found by tiers and each saying where it came
/// from: one definition for SmartMRP's routes, the smart lead times and the ETAs.
/// </summary>
/// <remarks>
/// Transport, by lane (vendor, mode, warehouse): a manual override (a scenario's), else the 60th percentile of the
/// lane's shipments, else VENDOR_MASTER's days set by hand. Prepare, by item, vendor and warehouse: the 60th percentile of
/// the item's from that vendor to that warehouse, else to another (the most).
/// </remarks>
public static class RouteLeadTimes
{
    public const string Overridden = "Override", Measured = "Stats", FromMaster = "VendorMaster", None = "None";

    public const string OtherWarehouse = "OtherWarehouse";

    /// <summary>"transport Stats", "transport Override (scenario 'x': note)".</summary>
    public static string Describe(string what, string source, string? why) => what + " " + source + (why == null ? "" : " (" + why + ")");

    /// <summary>
    /// The transport days of each lane of <paramref name="lanes"/>: overridden, else measured, else set by hand
    /// (<paramref name="master"/>); none where none is (<see cref="None"/>).
    /// </summary>
    public static IQueryable<LaneTransport> Transport(
        IQueryable<VendorLane> lanes, IQueryable<TransportStats> stats, IQueryable<VendorLeadTime> master, IQueryable<TransportOverride>? overrides)
    {
        IQueryable<TransportOverride> manual = overrides ?? Array.Empty<TransportOverride>().AsPolarsQueryable();
        return
            from l in lanes
            join s in stats on new { l.VendorCode, l.TransportMode, l.Warehouse } equals new { s.VendorCode, s.TransportMode, s.Warehouse } into shipped
            from s in shipped.DefaultIfEmpty()
            join m in master on new { l.VendorCode, l.TransportMode } equals new { m.VendorCode, m.TransportMode } into set
            from m in set.DefaultIfEmpty()
            join o in manual on new { l.VendorCode, l.TransportMode } equals new { o.VendorCode, o.TransportMode } into overridden
            from o in overridden.DefaultIfEmpty()
            let measured = s == null ? null : s.Q60TransportLeadTime
            let based = measured ?? (m == null ? null : (double?)m.TransportLeadTimeDays)
            select new LaneTransport(
                l.VendorCode, l.TransportMode, l.Warehouse,
                o != null ? (double?)o.TransportLeadTimeDays : based,
                based,
                o != null ? Overridden : measured != null ? Measured : m != null ? FromMaster : None,
                o == null ? null : o.Why);
    }

    /// <summary>The lanes of some routes, once each.</summary>
    public static IQueryable<VendorLane> Lanes<T>(IQueryable<T> routes, System.Linq.Expressions.Expression<Func<T, VendorLane>> lane) => routes.Select(lane).Distinct();
}
