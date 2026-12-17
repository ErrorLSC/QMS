using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.LeadTime;

namespace QMS.Core.Route;

/// <summary>An item's main vendor and net weight, from IIM.</summary>
public sealed record ItemWeight(string ITEMNUM, string? IVEND, double? NETWEIGHT_KG);

/// <summary>
/// A row of ROUTE_RECOMMENDATION: a way an order of an item can come to a warehouse, a vendor and a mode, when it would
/// arrive and what its freight would cost (for the whole order), and how much of the order it is planned for.
/// </summary>
/// <param name="NeedDate">The Monday of the week the stock is projected below the safety stock; null if it is not.</param>
/// <param name="Plan"><see cref="Routes.Sea"/>, <see cref="Routes.Bridge"/> or <see cref="Routes.Main"/>; null for a route not planned.</param>
/// <param name="Freight">The freight of the order in yen, by the route's fitted charges; null where none are.</param>
public sealed record RouteOption(
    string ITEMNUM, string Warehouse, long Rank, string VendorCode, string TransportMode, long Quantity, string? Plan, long PlannedQty,
    long PrepareDays, string PrepareSource,
    long TransportDays, long LeadDays, DateOnly ArrivalDate, DateOnly? NeedDate, string InTime, double? Freight, DateOnly CalcDate);

/// <summary>What the routes are chosen from.</summary>
public sealed record RouteData(
    IQueryable<MrpOrder> Orders, IQueryable<VirtualTransaction> Movements, IQueryable<TransportPreference> Preferences, IQueryable<ItemWeight> Items,
    IQueryable<TransportStats> Transport, IQueryable<VendorLeadTime> Vendors, IQueryable<PrepareStats> Prepare, IQueryable<WarehouseItem> WarehouseItems)
{
    public RouteMasters Masters => new(Preferences, Items, Transport, Vendors, Prepare, WarehouseItems);
}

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

    /// <summary>What a route is planned for: all of an order by sea, what must come before the sea, or all by a route without sea.</summary>
    public const string Sea = "Sea", Bridge = "Bridge", Main = "Main";

    public const string FromStats = "Stats", FromOtherWarehouse = "OtherWarehouse", FromLeadTime = "WLEAD";

    private sealed record Week(string YearWeek, int Offset);

    /// <summary>
    /// The routes of each order: every vendor the item came from (<see cref="MinConfidence"/> of the time at least) and
    /// its main vendor, by every mode the vendor ships to the warehouse or is set up for; the plan first, then the others
    /// as preferred.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The plan is to ship by sea, which costs least, and to fly only what cannot wait: aimed at the week the stock is
    /// projected below the safety stock, the sea route if it comes in time (<see cref="Sea"/>, all of the order); if it
    /// does not, the best other route for what the stock falls short of the safety stock until the sea comes
    /// (<see cref="Bridge"/>), and the rest by sea, so that what follows is back on the sea's rhythm. An item no vendor
    /// ships by sea goes by the best route (<see cref="Main"/>).
    /// </para>
    /// <para>
    /// The stock is projected week by week from what is available and the movements to expect (the ETAs in, the forecast
    /// out). A route arrives after its prepare days and its transport days, the 60th percentiles rounded up, and is in
    /// time if it comes within the week needed. Prepare days are the item's from that vendor to that warehouse, else to
    /// another (the most), else what IWI's lead time leaves after the transport. Transport days are the vendor's
    /// shipments' to the warehouse by the mode, else those set by hand; a route with neither is none.
    /// </para>
    /// <para>
    /// The vendors are their group's logistics centres and quote alike, so routes differ by freight alone: base charge
    /// plus cost per kilogram times the item's net weight and the quantity. The best sea route is the cheapest (those of
    /// unknown freight after), then the quicker; the best other route the cheapest of those in time, or else the
    /// quickest. On a tie, the main vendor, then by name.
    /// </para>
    /// <para>
    /// Python's RouteSelector listed candidates without choosing; it gave a route without a time 999 days and one without
    /// a cost 99999, and took IWI's whole lead time as the prepare time.
    /// </para>
    /// </remarks>
    public static IQueryable<RouteOption> Of(RouteData data, DateOnly asOf, int horizonWeeks = 104)
    {
        DateOnly monday = WeeklyDemand.MondayOf(asOf);
        IQueryable<Week> weeks = Enumerable.Range(0, horizonWeeks + 1).Select(k => new Week(Etas.WeekOf(monday.AddDays(7 * k)), k)).AsPolarsQueryable();

        var orders =
            from o in data.Orders
            where o.RecommendedQty > 0
            select new { o.ITEMNUM, o.Warehouse, o.RecommendedQty, o.AvailableStock, o.FinalSafetyStock };

        // The stock at the end of this week and of each week with a movement; the first week it is below the safety stock.
        var moves =
            (from o in orders select new { o.ITEMNUM, o.Warehouse, Offset = 0, Quantity = 0.0 })
            .Concat(
                from m in data.Movements
                join w in weeks on m.YearWeek equals w.YearWeek
                select new { m.ITEMNUM, m.Warehouse, w.Offset, Quantity = m.QtyChange });

        var stocks =
            from m in moves
            group m.Quantity by new { m.ITEMNUM, m.Warehouse, m.Offset } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, g.Key.Offset, Quantity = g.Sum() } into w
            join o in orders on new { w.ITEMNUM, w.Warehouse } equals new { o.ITEMNUM, o.Warehouse }
            select new
            {
                w.ITEMNUM,
                w.Warehouse,
                w.Offset,
                Stock = o.AvailableStock + w.Quantity.CumSum().Over(new { w.ITEMNUM, w.Warehouse }, w.Offset),
                Safety = o.FinalSafetyStock,
            };

        var projected =
            from w in stocks
            where w.Stock < w.Safety
            group w.Offset by new { w.ITEMNUM, w.Warehouse } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, Offset = g.Min() };

        var timed =
            from c in Candidates(orders.Select(o => new ItemPlace(o.ITEMNUM, o.Warehouse)), data.Masters)
            join o in orders on new { c.ITEMNUM, c.Warehouse } equals new { o.ITEMNUM, o.Warehouse }
            join n in projected on new { c.ITEMNUM, c.Warehouse } equals new { n.ITEMNUM, n.Warehouse } into needed
            from n in needed.DefaultIfEmpty()
            let lead = c.LeadDays
            let arrival = asOf.AddDays((int)lead)
            let need = n == null ? null : (DateOnly?)monday.AddDays(7 * n.Offset)
            select new
            {
                c.ITEMNUM,
                c.Warehouse,
                c.VendorCode,
                c.TransportMode,
                Quantity = o.RecommendedQty,
                Prepare = c.PrepareDays,
                c.PrepareSource,
                Transport = c.TransportDays,
                Lead = lead,
                Arrival = arrival,
                Need = need,
                // In time if it comes within the week it is needed.
                InTime = need == null || arrival < need.Value.AddDays(7),
                Freight = c.CostPerKg == null || c.Weight == null ? null : (double?)((c.BaseCharge ?? 0) + c.CostPerKg!.Value * c.Weight!.Value * o.RecommendedQty),
                c.Main,
                Safety = o.FinalSafetyStock,
            };

        var ranked =
            from t in timed
            // Keys that sort as the routes are preferred. In general: in time, by freight (known first), then quicker; or
            // else quicker. By sea: by freight, then quicker.
            let cost = t.Freight == null ? "1" + new string('0', 15) : "0" + ((long)Math.Round(t.Freight.Value * 100)).ToString("D15")
            let days = t.Lead.ToString("D5")
            let tie = "|" + (t.Main ? "0" : "1") + "|" + t.VendorCode + "|" + t.TransportMode
            let general = (t.InTime ? "0|" + cost + "|" + days : "1|" + days + "|" + cost) + tie
            let sea = t.TransportMode == TransportModes.Vessel
            select new
            {
                t.ITEMNUM, t.Warehouse, t.VendorCode, t.TransportMode, t.Quantity, t.Prepare, t.PrepareSource, t.Transport, t.Lead, t.Arrival, t.Need,
                t.InTime, t.Freight, t.Safety,
                Sea = sea,
                General = general,
                // The best of its kind (by sea, or not), and the best in all.
                First = (sea ? cost + "|" + days + tie : general).Rank(RankMethod.Ordinal).Over(new { t.ITEMNUM, t.Warehouse, Sea = sea }) == 1,
                Best = general.Rank(RankMethod.Ordinal).Over(new { t.ITEMNUM, t.Warehouse }) == 1,
                ArrivalWeek = (t.Arrival.DayNumber - monday.DayNumber) / 7,
            };

        var plans =
            from r in ranked
            group r by new { r.ITEMNUM, r.Warehouse } into g
            select new
            {
                g.Key.ITEMNUM,
                g.Key.Warehouse,
                HasSea = g.Any(r => r.Sea),
                HasFast = g.Any(r => !r.Sea),
                SeaInTime = g.Any(r => r.Sea && r.First && r.InTime),
                SeaWeek = g.Where(r => r.Sea && r.First).Max(r => (int?)r.ArrivalWeek),
                Safety = g.Max(r => r.Safety),
                Quantity = g.Max(r => r.Quantity),
            };

        // What must come before the sea: the most the stock falls below the safety stock until the week the sea comes.
        var bridges =
            from p in plans
            where p.HasSea && !p.SeaInTime && p.HasFast
            join w in stocks on new { p.ITEMNUM, p.Warehouse } equals new { w.ITEMNUM, w.Warehouse }
            where w.Offset <= p.SeaWeek
            group new { w.Stock, p.Safety, p.Quantity } by new { p.ITEMNUM, p.Warehouse } into g
            let short_ = (long)Math.Ceiling(g.Max(x => x.Safety) - g.Min(x => x.Stock))
            select new { g.Key.ITEMNUM, g.Key.Warehouse, Bridge = Math.Min(Math.Max(short_, 1), g.Max(x => x.Quantity)) };

        var planned =
            from r in ranked
            join p in plans on new { r.ITEMNUM, r.Warehouse } equals new { p.ITEMNUM, p.Warehouse }
            join b in bridges on new { r.ITEMNUM, r.Warehouse } equals new { b.ITEMNUM, b.Warehouse } into bridged
            from b in bridged.DefaultIfEmpty()
            let bridge = b == null ? 0 : b.Bridge
            let plan = !p.HasSea ? (r.Best ? Main : null)
                : b == null ? (r.Sea && r.First ? Sea : null)
                : r.First ? (r.Sea ? (r.Quantity > bridge ? Sea : null) : Bridge)
                : null
            let quantity = plan == Bridge ? bridge : plan == Sea ? r.Quantity - bridge : plan == Main ? r.Quantity : 0
            select new { r, Plan = plan, Planned = quantity };

        return
            from x in planned
            // The routes planned first, what comes first first; then the others as preferred.
            let order = (x.Plan == Bridge ? "0" : x.Plan != null ? "1" : "2") + "|" + x.r.General
            orderby x.r.ITEMNUM, x.r.Warehouse, order
            select new RouteOption(
                x.r.ITEMNUM, x.r.Warehouse, (long)order.Rank(RankMethod.Ordinal).Over(new { x.r.ITEMNUM, x.r.Warehouse }), x.r.VendorCode, x.r.TransportMode,
                x.r.Quantity, x.Plan, x.Planned, x.r.Prepare, x.r.PrepareSource, x.r.Transport, x.r.Lead, x.r.Arrival, x.r.Need, x.r.InTime ? "Y" : "N",
                x.r.Freight, asOf);
    }

    /// <summary>
    /// The routes of each item to its warehouse: every vendor the item came from (<see cref="MinConfidence"/> of the time
    /// at least) and its main vendor, by every mode the vendor ships to the warehouse or is set up for. See
    /// <see cref="Of"/> for their days.
    /// </summary>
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
