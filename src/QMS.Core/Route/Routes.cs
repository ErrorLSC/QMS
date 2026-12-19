using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.LeadTime;

namespace QMS.Core.Route;

/// <summary>An item's main vendor and net weight, from IIM.</summary>
public sealed record ItemWeight(string ITEMNUM, string? IVEND, double? NETWEIGHT_KG);

/// <summary>
/// What the routes of an item are found in; <paramref name="Inactive"/>, the routes the master data switched off (none
/// where null), <paramref name="Overrides"/>, the transport days that come before the measured (none where null), and
/// <paramref name="NeverFly"/>, the goods no route by air or courier is allowed for (none where null).
/// </summary>
public sealed record RouteMasters(
    IQueryable<TransportPreference> Preferences, IQueryable<ItemWeight> Items, IQueryable<TransportStats> Transport, IQueryable<VendorLeadTime> Vendors,
    IQueryable<PrepareStats> Prepare, IQueryable<WarehouseItem> WarehouseItems, IQueryable<VendorMode>? Inactive = null, IQueryable<TransportOverride>? Overrides = null,
    IQueryable<ItemKey>? NeverFly = null);

/// <summary>An item and a warehouse to find routes for.</summary>
public sealed record ItemPlace(string ITEMNUM, string Warehouse);

/// <summary>
/// A route an item can come to a warehouse by: its days, and its freight per shipment, <paramref name="BaseCharge"/> plus
/// <paramref name="CostPerKg"/> times <paramref name="Weight"/> (a piece's, in kilograms) and the quantity; null where not known.
/// <paramref name="TransportSource"/> says which tier the transport days came from (<see cref="Routes.Overridden"/>,
/// <see cref="Routes.FromStats"/>, <see cref="Routes.FromMaster"/>); a route <paramref name="Excluded"/> may not be taken,
/// and says why (<see cref="Routes.SwitchedOff"/>, <see cref="Routes.NeverFlies"/>): kept to say why an item has no route,
/// never ranked.
/// </summary>
public sealed record RouteCandidate(
    string ITEMNUM, string Warehouse, string VendorCode, string TransportMode, long PrepareDays, string PrepareSource, long TransportDays, long LeadDays,
    double? BaseCharge, double? CostPerKg, double? Weight, bool Main, string TransportSource = Routes.FromStats, string? Excluded = null, string? TransportWhy = null);

/// <summary>A route, whether it is by sea, and whether it is the best of its kind (by sea, or otherwise) for its item.</summary>
public sealed record RankedRoute(RouteCandidate Route, bool Sea, bool Best);

public static class Routes
{
    /// <summary>A vendor an item came from this share of the time, or more, is a candidate.</summary>
    public const double MinConfidence = 0.1;

    public const string FromStats = RouteLeadTimes.Measured, FromOtherWarehouse = RouteLeadTimes.OtherWarehouse, FromLeadTime = "WLEAD",
        FromMaster = RouteLeadTimes.FromMaster, Overridden = RouteLeadTimes.Overridden;

    /// <summary>Why a route may not be taken: switched off in the master data (VENDOR_MASTER.IS_ACTIVE), or by air for goods that never fly.</summary>
    public const string SwitchedOff = "SwitchedOff", NeverFlies = "NeverFlies";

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
            let order = (c.VendorCode == first ? "0" : "1") + (sea ? cost + "|" + c.LeadDays.ToString("D5") : c.LeadDays.ToString("D5") + "|" + cost)
                + "|" + (c.Main ? "0" : "1") + "|" + c.VendorCode + "|" + c.TransportMode
            select new RankedRoute(c, sea, order.Rank(RankMethod.Ordinal).Over(new { c.ITEMNUM, c.Warehouse, Sea = sea }) == 1);
    }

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
            .Union(
                from o in places
                join i in data.Items on o.ITEMNUM equals i.ITEMNUM
                where i.IVEND != null
                select new { o.ITEMNUM, o.Warehouse, VendorCode = i.IVEND! });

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

        var otherWarehouses =
            from p in data.Prepare
            group p.Q60PrepDays by new { p.ITEMNUM, p.VendorCode } into g
            select new { g.Key.ITEMNUM, g.Key.VendorCode, Days = g.Max() };

        IQueryable<LaneTransport> lanes = RouteLeadTimes.Transport(
            routes.Select(r => new VendorLane(r.VendorCode, r.TransportMode, r.Warehouse)).Distinct(), data.Transport, data.Vendors, data.Overrides);

        return
            from r in routes
            join t in lanes on new { r.VendorCode, r.TransportMode, r.Warehouse } equals new { t.VendorCode, t.TransportMode, t.Warehouse }
            join i in data.Items on r.ITEMNUM equals i.ITEMNUM into described
            from i in described.DefaultIfEmpty()
            join s in data.Transport on new { r.VendorCode, r.TransportMode, r.Warehouse } equals new { s.VendorCode, s.TransportMode, s.Warehouse } into shipped
            from s in shipped.DefaultIfEmpty()
            join p in data.Prepare on new { r.ITEMNUM, r.VendorCode, r.Warehouse } equals new { p.ITEMNUM, p.VendorCode, p.Warehouse } into prepared
            from p in prepared.DefaultIfEmpty()
            join q in otherWarehouses on new { r.ITEMNUM, r.VendorCode } equals new { q.ITEMNUM, q.VendorCode } into elsewhere
            from q in elsewhere.DefaultIfEmpty()
            join w in data.WarehouseItems on new { r.ITEMNUM, r.Warehouse } equals new { w.ITEMNUM, w.Warehouse } into items
            from w in items.DefaultIfEmpty()
            join x in inactive on new { r.VendorCode, r.TransportMode } equals new { x.VendorCode, x.TransportMode } into off
            from x in off.DefaultIfEmpty()
            join n in neverFly on r.ITEMNUM equals n.ITEMNUM into barred
            from n in barred.DefaultIfEmpty()
            // The three tiers (RouteLeadTimes.Transport), whole days begun.
            let based = t.BaseDays == null ? null : (long?)Math.Ceiling(t.BaseDays!.Value)
            let transport = t.Days == null ? null : (long?)Math.Ceiling(t.Days!.Value)
            where transport != null
            let here = p == null ? null : p.Q60PrepDays
            let there = q == null ? null : q.Days
            // What the lead time leaves after the transport, by the transport before any override: an override moves the total.
            let prepare = here != null ? (long)Math.Ceiling(here.Value)
                : there != null ? (long)Math.Ceiling(there.Value)
                : Math.Max((w == null ? 0 : w.WLEAD ?? 0) - (based ?? transport!.Value), 0)
            select new RouteCandidate(
                r.ITEMNUM, r.Warehouse, r.VendorCode, r.TransportMode, prepare, here != null ? FromStats : there != null ? FromOtherWarehouse : FromLeadTime,
                transport!.Value, prepare + transport!.Value, s == null ? null : s.BaseCharge, s == null ? null : s.CostPerKg, i == null ? null : i.NETWEIGHT_KG,
                i != null && i.IVEND == r.VendorCode, t.Source,
                x != null ? SwitchedOff : n != null && (r.TransportMode == TransportModes.Air || r.TransportMode == TransportModes.Courier) ? NeverFlies : null,
                t.Why);
    }
}
