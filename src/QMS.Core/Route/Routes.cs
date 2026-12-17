using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.LeadTime;

namespace QMS.Core.Route;

/// <summary>An item's main vendor and net weight, from IIM.</summary>
public sealed record ItemWeight(string ITEMNUM, string? IVEND, double? NETWEIGHT_KG);

/// <summary>What the routes of an item are found in.</summary>
public sealed record RouteMasters(
    IQueryable<TransportPreference> Preferences, IQueryable<ItemWeight> Items, IQueryable<TransportStats> Transport, IQueryable<VendorLeadTime> Vendors,
    IQueryable<PrepareStats> Prepare, IQueryable<WarehouseItem> WarehouseItems);

/// <summary>An item and a warehouse to find routes for.</summary>
public sealed record ItemPlace(string ITEMNUM, string Warehouse);

/// <summary>
/// A route an item can come to a warehouse by: its days, and its freight per shipment, <paramref name="BaseCharge"/> plus
/// <paramref name="CostPerKg"/> times <paramref name="Weight"/> (a piece's, in kilograms) and the quantity; null where not known.
/// </summary>
public sealed record RouteCandidate(
    string ITEMNUM, string Warehouse, string VendorCode, string TransportMode, long PrepareDays, string PrepareSource, long TransportDays, long LeadDays,
    double? BaseCharge, double? CostPerKg, double? Weight, bool Main);

public static class Routes
{
    /// <summary>A vendor an item came from this share of the time, or more, is a candidate.</summary>
    public const double MinConfidence = 0.1;

    public const string FromStats = "Stats", FromOtherWarehouse = "OtherWarehouse", FromLeadTime = "WLEAD";

    /// <summary>
    /// The routes of each item to its warehouse: every vendor the item came from (<see cref="MinConfidence"/> of the time
    /// at least) and its main vendor, by every mode the vendor ships to the warehouse or is set up for.
    /// </summary>
    /// <remarks>
    /// A route takes its prepare days and its transport days, the 60th percentiles rounded up. Prepare days are the
    /// item's from that vendor to that warehouse, else to another (the most), else what IWI's lead time leaves after the
    /// transport. Transport days are the vendor's shipments' to the warehouse by the mode, else those set by hand; a route
    /// with neither is none. Python's RouteSelector listed such candidates without choosing; it gave a route without a
    /// time 999 days and one without a cost 99999, and took IWI's whole lead time as the prepare time.
    /// </remarks>
    public static IQueryable<RouteCandidate> Candidates(IQueryable<ItemPlace> places, RouteMasters data)
    {
        var vendors =
            (from o in places
             join f in data.Preferences on new { o.ITEMNUM, o.Warehouse } equals new { f.ITEMNUM, f.Warehouse }
             where f.Confidence >= MinConfidence
             select new { o.ITEMNUM, o.Warehouse, f.VendorCode })
            .Concat(
                from o in places
                join i in data.Items on o.ITEMNUM equals i.ITEMNUM
                where i.IVEND != null
                select new { o.ITEMNUM, o.Warehouse, VendorCode = i.IVEND! })
            .Distinct();

        var routes =
            (from v in vendors
             join s in data.Transport on new { v.VendorCode, v.Warehouse } equals new { s.VendorCode, s.Warehouse }
             select new { v.ITEMNUM, v.Warehouse, v.VendorCode, s.TransportMode })
            .Concat(
                from v in vendors
                join m in data.Vendors on v.VendorCode equals m.VendorCode
                select new { v.ITEMNUM, v.Warehouse, v.VendorCode, m.TransportMode })
            .Distinct();

        var otherWarehouses =
            from p in data.Prepare
            group p.Q60PrepDays by new { p.ITEMNUM, p.VendorCode } into g
            select new { g.Key.ITEMNUM, g.Key.VendorCode, Days = g.Max() };

        return
            from r in routes
            join i in data.Items on r.ITEMNUM equals i.ITEMNUM into described
            from i in described.DefaultIfEmpty()
            join s in data.Transport on new { r.VendorCode, r.TransportMode, r.Warehouse } equals new { s.VendorCode, s.TransportMode, s.Warehouse } into shipped
            from s in shipped.DefaultIfEmpty()
            join m in data.Vendors on new { r.VendorCode, r.TransportMode } equals new { m.VendorCode, m.TransportMode } into set
            from m in set.DefaultIfEmpty()
            join p in data.Prepare on new { r.ITEMNUM, r.VendorCode, r.Warehouse } equals new { p.ITEMNUM, p.VendorCode, p.Warehouse } into prepared
            from p in prepared.DefaultIfEmpty()
            join q in otherWarehouses on new { r.ITEMNUM, r.VendorCode } equals new { q.ITEMNUM, q.VendorCode } into elsewhere
            from q in elsewhere.DefaultIfEmpty()
            join w in data.WarehouseItems on new { r.ITEMNUM, r.Warehouse } equals new { w.ITEMNUM, w.Warehouse } into items
            from w in items.DefaultIfEmpty()
            let measured = s == null ? null : s.Q60TransportLeadTime
            let transport = measured != null ? (long?)Math.Ceiling(measured.Value) : m != null ? (long?)m.TransportLeadTimeDays : null
            where transport != null
            let here = p == null ? null : p.Q60PrepDays
            let there = q == null ? null : q.Days
            let prepare = here != null ? (long)Math.Ceiling(here.Value)
                : there != null ? (long)Math.Ceiling(there.Value)
                : Math.Max((w == null ? 0 : w.WLEAD ?? 0) - transport!.Value, 0)
            select new RouteCandidate(
                r.ITEMNUM, r.Warehouse, r.VendorCode, r.TransportMode, prepare, here != null ? FromStats : there != null ? FromOtherWarehouse : FromLeadTime,
                transport!.Value, prepare + transport!.Value, s == null ? null : s.BaseCharge, s == null ? null : s.CostPerKg, i == null ? null : i.NETWEIGHT_KG,
                i != null && i.IVEND == r.VendorCode);
    }
}
