using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.LeadTime;

namespace QMS.Core.Route;

/// <summary>An item's main vendor, from IIM.</summary>
public sealed record ItemVendor(string ITEMNUM, string? IVEND);

/// <summary>An item's main vendor (IIM) and what a piece weighs packed, as freight is charged (<see cref="Cargo"/>); null where no weight is known.</summary>
public sealed record ItemWeight(string ITEMNUM, string? IVEND, double? GrossKg);

/// <summary>
/// What the routes of an item are found in; <paramref name="Inactive"/>, the routes the master data switched off (none
/// where null), <paramref name="Overrides"/> and <paramref name="PrepareOverrides"/>, the transport and the prepare days that come before the measured (none where null), and
/// <paramref name="Network"/>, the lanes between the warehouses (none where null): an item comes to a warehouse by its lane, and no other way, where the warehouse at its other end keeps the item; and
/// <paramref name="NeverFly"/>, the goods no route by air or courier is allowed for (none where null).
/// </summary>
public sealed record RouteMasters(
    IQueryable<TransportPreference> Preferences, IQueryable<ItemWeight> Items, IQueryable<TransportStats> Transport, IQueryable<VendorLeadTime> Vendors,
    IQueryable<PrepareStats> Prepare, IQueryable<WarehouseItem> WarehouseItems, IQueryable<VendorMode>? Inactive = null, IQueryable<TransportOverride>? Overrides = null,
    IQueryable<ItemKey>? NeverFly = null, IQueryable<RoutePriority>? Priorities = null, IQueryable<Network.SupplyLane>? Network = null,
    IQueryable<PrepareOverride>? PrepareOverrides = null, IQueryable<LaneTransit>? Lanes = null);

/// <summary>An item and a warehouse to find routes for.</summary>
public sealed record ItemPlace(string ITEMNUM, string Warehouse);

/// <summary>
/// A route an item can come to a warehouse by: its days, and its freight per shipment, <paramref name="BaseCharge"/> plus
/// <paramref name="CostPerKg"/> times <paramref name="Weight"/> (a piece's gross, in kilograms: the charges are fitted to gross weights) and the quantity; null where not known.
/// <paramref name="TransportSource"/> says which tier the transport days came from (<see cref="Routes.Overridden"/>,
/// <see cref="Routes.FromStats"/>, <see cref="Routes.FromMaster"/>); a route <paramref name="Excluded"/> may not be taken,
/// and says why (<see cref="Routes.SwitchedOff"/>, <see cref="Routes.NeverFlies"/>): kept to say why an item has no route,
/// never ranked.
/// </summary>
public sealed record RouteCandidate(
    string ITEMNUM, string Warehouse, string VendorCode, string TransportMode, long PrepareDays, string PrepareSource, long TransportDays, long LeadDays,
    double? BaseCharge, double? CostPerKg, double? Weight, bool Main, string TransportSource = Routes.FromStats, string? Excluded = null, string? TransportWhy = null,
    long? Priority = null, string? PrioritySource = null);

/// <summary>A route, whether it is by sea, and whether it is the best of its kind (by sea, or otherwise) for its item.</summary>
public sealed record RankedRoute(RouteCandidate Route, bool Sea, bool Best);

public static class Routes
{
    /// <summary>A vendor an item came from this share of the time, or more, is a candidate.</summary>
    public const double MinConfidence = 0.1;

    public const string FromStats = RouteLeadTimes.Measured, FromOtherWarehouse = RouteLeadTimes.OtherWarehouse, FromVendor = RouteLeadTimes.VendorStats,
        FromMaster = RouteLeadTimes.FromMaster, Overridden = RouteLeadTimes.Overridden;

    /// <summary>Why a route may not be taken: switched off in the master data (VENDOR_MASTER.IS_ACTIVE), or by air for goods that never fly.</summary>
    public const string SwitchedOff = "SwitchedOff", NeverFlies = "NeverFlies", NoLeadTime = "NoLeadTime";

    /// <summary>Whether a mode flies: air and courier.</summary>
    public static bool Flies(string mode) => mode == TransportModes.Air || mode == TransportModes.Courier;

    /// <summary>
    /// Each route of <paramref name="candidates"/> ranked against the others of its item and kind: by sea, the cheapest a
    /// piece (those of unknown freight after), then the quicker; otherwise, the quicker, then the cheaper; on a tie, the main
    /// vendor, then by vendor and mode. A <paramref name="preferred"/> vendor's route comes before all of its kind (a hub).
    /// </summary>
    public static IQueryable<RankedRoute> Ranked(IQueryable<RouteCandidate> candidates, string? preferred = null)
    {
        string first = preferred ?? "";
        return
            from c in candidates
            where c.Excluded == null
            let sea = c.TransportMode == TransportModes.Vessel
            let perPiece = c.CostPerKg == null || c.Weight == null ? null : (double?)(c.CostPerKg.Value * c.Weight.Value)
            let cost = perPiece == null ? "1" + new string('0', 15) : "0" + ((long)Math.Round(perPiece.Value * 1_000_000)).ToString("D15")
            // A preferred vendor first (a hub), then the routes' priority (1 first; none after), then the rules.
            let order = (c.VendorCode == first ? "0" : "1") + (c.Priority == null ? "1000000000" : "0" + c.Priority!.Value.ToString("D9")) + (sea ? cost + "|" + c.LeadDays.ToString("D5") : c.LeadDays.ToString("D5") + "|" + cost)
                + "|" + (c.Main ? "0" : "1") + "|" + c.VendorCode + "|" + c.TransportMode
            select new RankedRoute(c, sea, order.Rank(RankMethod.Ordinal).Over(new { c.ITEMNUM, c.Warehouse, Sea = sea }) == 1);
    }

    /// <summary>
    /// The routes of each item to its warehouse: every vendor the item came from (<see cref="MinConfidence"/> of the time
    /// at least) and its main vendor, by every mode the vendor ships to the warehouse or is set up for.
    /// </summary>
    /// <remarks>
    /// A route takes its prepare days and its transport days by their tiers (<see cref="RouteLeadTimes"/>), rounded up.
    /// A route with no transport days is none; one with no prepare days is <see cref="NoLeadTime"/> (not taken, said why).
    /// IWI's lead time is not a route's and is not read. Python's RouteSelector listed such candidates without choosing; it gave a route without a
    /// time 999 days and one without a cost 99999, and took IWI's whole lead time as the prepare time.
    /// </remarks>
    public static IQueryable<RouteCandidate> Candidates(IQueryable<ItemPlace> places, RouteMasters data)
    {
        var vendors =
            (from o in places
             join f in data.Preferences on new { o.ITEMNUM, o.Warehouse } equals new { f.ITEMNUM, f.Warehouse }
             where f.Confidence >= MinConfidence
             select new { o.ITEMNUM, o.Warehouse, f.VendorCode })
            .Union(
                from o in places
                join i in data.Items on o.ITEMNUM equals i.ITEMNUM
                where i.IVEND != null
                select new { o.ITEMNUM, o.Warehouse, VendorCode = i.IVEND! });

        if (data.Network is IQueryable<Network.SupplyLane> network)
        {
            var laned =
                from o in places
                join n in network on o.Warehouse equals n.ToWarehouse
                join w in data.WarehouseItems on new { o.ITEMNUM, Warehouse = n.FromWarehouse } equals new { w.ITEMNUM, w.Warehouse }
                select new { o.ITEMNUM, o.Warehouse, n.VendorCode };
            vendors =
                (from v in vendors
                 join n in laned on new { v.ITEMNUM, v.Warehouse } equals new { n.ITEMNUM, n.Warehouse } into ours
                 from n in ours.DefaultIfEmpty()
                 where n == null
                 select v).Union(laned);
        }

        var routes =
            (from v in vendors
             join s in data.Transport on new { v.VendorCode, v.Warehouse } equals new { s.VendorCode, s.Warehouse }
             select new { v.ITEMNUM, v.Warehouse, v.VendorCode, s.TransportMode })
            .Union(
                from v in vendors
                join m in data.Vendors on v.VendorCode equals m.VendorCode
                select new { v.ITEMNUM, v.Warehouse, v.VendorCode, m.TransportMode });

        IQueryable<VendorMode> inactive = data.Inactive ?? Array.Empty<VendorMode>().AsPolarsQueryable();
        IQueryable<ItemKey> neverFly = data.NeverFly ?? Array.Empty<ItemKey>().AsPolarsQueryable();

        IQueryable<LaneTransport> lanes = RouteLeadTimes.Transport(
            routes.Select(r => new VendorLane(r.VendorCode, r.TransportMode, r.Warehouse)).Distinct(), data.Transport, data.Vendors, data.Overrides, data.Lanes);
        IQueryable<RouteRank> ranks = RoutePriorities.Resolve(
            routes.Select(r => new VendorRoute(r.ITEMNUM, r.Warehouse, r.VendorCode, r.TransportMode)).Distinct(),
            data.Priorities ?? Array.Empty<RoutePriority>().AsPolarsQueryable());
        IQueryable<ItemPrepare> prepares = RouteLeadTimes.Prepare(routes.Select(r => new ItemSupply(r.ITEMNUM, r.VendorCode, r.Warehouse)).Distinct(), data.Prepare, data.PrepareOverrides);

        return
            from r in routes
            join t in lanes on new { r.VendorCode, r.TransportMode, r.Warehouse } equals new { t.VendorCode, t.TransportMode, t.Warehouse }
            join i in data.Items on r.ITEMNUM equals i.ITEMNUM into described
            from i in described.DefaultIfEmpty()
            join s in data.Transport on new { r.VendorCode, r.TransportMode, r.Warehouse } equals new { s.VendorCode, s.TransportMode, s.Warehouse } into shipped
            from s in shipped.DefaultIfEmpty()
            join p in prepares on new { r.ITEMNUM, r.VendorCode, r.Warehouse } equals new { p.ITEMNUM, p.VendorCode, p.Warehouse }
            join x in inactive on new { r.VendorCode, r.TransportMode } equals new { x.VendorCode, x.TransportMode } into off
            from x in off.DefaultIfEmpty()
            join n in neverFly on r.ITEMNUM equals n.ITEMNUM into barred
            from n in barred.DefaultIfEmpty()
            join k in ranks on new { r.ITEMNUM, r.Warehouse, r.VendorCode, r.TransportMode } equals new { k.ITEMNUM, k.Warehouse, k.VendorCode, k.TransportMode } into ranked
            from k in ranked.DefaultIfEmpty()
            // The tiers (RouteLeadTimes), whole days begun.
            let transport = t.Days == null ? null : (long?)Math.Ceiling(t.Days!.Value)
            where transport != null
            let prepare = p.Days == null ? 0 : (long)Math.Ceiling(p.Days!.Value)
            select new RouteCandidate(
                r.ITEMNUM, r.Warehouse, r.VendorCode, r.TransportMode, prepare, p.Source,
                transport!.Value, prepare + transport!.Value, s == null ? null : s.BaseCharge, s == null ? null : s.CostPerKg, i == null ? null : i.GrossKg,
                i != null && i.IVEND == r.VendorCode, t.Source,
                x != null ? SwitchedOff
                    : n != null && (r.TransportMode == TransportModes.Air || r.TransportMode == TransportModes.Courier) ? NeverFlies
                    : p.Days == null ? NoLeadTime : null,
                t.Why,
                k == null ? null : (long?)k.Priority,
                k == null ? null : k.Source + (k.Why == null ? "" : " (" + k.Why + ")"));
    }
}
