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
/// arrive and what its freight would cost; <paramref name="Rank"/> 1 is the one recommended.
/// </summary>
/// <param name="NeedDate">The Monday of the week the stock is projected to run out; null if it does not.</param>
/// <param name="Freight">The freight of the order in yen, by the route's fitted charges; null where none are.</param>
public sealed record RouteOption(
    string ITEMNUM, string Warehouse, long Rank, string VendorCode, string TransportMode, long Quantity, long PrepareDays, string PrepareSource,
    long TransportDays, long LeadDays, DateOnly ArrivalDate, DateOnly? NeedDate, string InTime, double? Freight, DateOnly CalcDate);

/// <summary>What the routes are chosen from.</summary>
public sealed record RouteData(
    IQueryable<MrpOrder> Orders, IQueryable<VirtualTransaction> Movements, IQueryable<TransportPreference> Preferences, IQueryable<ItemWeight> Items,
    IQueryable<TransportStats> Transport, IQueryable<VendorLeadTime> Vendors, IQueryable<PrepareStats> Prepare, IQueryable<WarehouseItem> WarehouseItems);

public static class Routes
{
    /// <summary>A vendor an item came from this share of the time, or more, is a candidate.</summary>
    public const double MinConfidence = 0.1;

    public const string FromStats = "Stats", FromOtherWarehouse = "OtherWarehouse", FromLeadTime = "WLEAD";

    private sealed record Week(string YearWeek, int Offset);

    /// <summary>
    /// The routes of each order: every vendor the item came from (<see cref="MinConfidence"/> of the time at least) and
    /// its main vendor, by every mode the vendor ships to the warehouse or is set up for; ranked, the one recommended
    /// first.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The stock is projected week by week from what is available and the movements to expect (the ETAs in, the forecast
    /// out); the order is needed in the first week it runs out (below zero): the safety stock is the buffer for lead
    /// times that run long, not a date to meet. A route arrives after its prepare days and its transport days, the 60th
    /// percentiles rounded up. Prepare days are the item's from that vendor to that warehouse, else to another (the most),
    /// else what IWI's lead time leaves after the transport. Transport days are the vendor's shipments' to the warehouse
    /// by the mode, else those set by hand; a route with neither is none.
    /// </para>
    /// <para>
    /// The vendors are their group's logistics centres and quote alike, so routes differ by freight alone: base charge
    /// plus cost per kilogram times the item's net weight and the quantity. Routes that arrive in the week needed or
    /// before come first, the cheapest first (those of unknown freight after), then the quicker; if none does, the
    /// quickest first. On a tie, the main vendor, then by name.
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

        // The stock at the end of each week with a movement, and at the end of this week; the first week it runs out.
        var moves =
            (from o in orders select new { o.ITEMNUM, o.Warehouse, Offset = 0, Quantity = 0.0 })
            .Concat(
                from m in data.Movements
                join w in weeks on m.YearWeek equals w.YearWeek
                select new { m.ITEMNUM, m.Warehouse, w.Offset, Quantity = m.QtyChange });

        var projected =
            from m in moves
            group m.Quantity by new { m.ITEMNUM, m.Warehouse, m.Offset } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, g.Key.Offset, Quantity = g.Sum() } into w
            join o in orders on new { w.ITEMNUM, w.Warehouse } equals new { o.ITEMNUM, o.Warehouse }
            let stock = o.AvailableStock + w.Quantity.CumSum().Over(new { w.ITEMNUM, w.Warehouse }, w.Offset)
            where stock < 0
            group w.Offset by new { w.ITEMNUM, w.Warehouse } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, Offset = g.Min() };

        var vendors =
            (from o in orders
             join f in data.Preferences on new { o.ITEMNUM, o.Warehouse } equals new { f.ITEMNUM, f.Warehouse }
             where f.Confidence >= MinConfidence
             select new { o.ITEMNUM, o.Warehouse, f.VendorCode })
            .Concat(
                from o in orders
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

        var timed =
            from r in routes
            join o in orders on new { r.ITEMNUM, r.Warehouse } equals new { o.ITEMNUM, o.Warehouse }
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
            join n in projected on new { r.ITEMNUM, r.Warehouse } equals new { n.ITEMNUM, n.Warehouse } into needed
            from n in needed.DefaultIfEmpty()
            let measured = s == null ? null : s.Q60TransportLeadTime
            let transport = measured != null ? (long?)Math.Ceiling(measured.Value) : m != null ? (long?)m.TransportLeadTimeDays : null
            where transport != null
            let here = p == null ? null : p.Q60PrepDays
            let there = q == null ? null : q.Days
            let prepare = here != null ? (long)Math.Ceiling(here.Value)
                : there != null ? (long)Math.Ceiling(there.Value)
                : Math.Max((w == null ? 0 : w.WLEAD ?? 0) - transport!.Value, 0)
            let lead = prepare + transport!.Value
            let arrival = asOf.AddDays((int)lead)
            let need = n == null ? null : (DateOnly?)monday.AddDays(7 * n.Offset)
            let weight = i == null ? null : i.NETWEIGHT_KG
            let perKg = s == null ? null : s.CostPerKg
            select new
            {
                r.ITEMNUM,
                r.Warehouse,
                r.VendorCode,
                r.TransportMode,
                Quantity = o.RecommendedQty,
                Prepare = prepare,
                PrepareSource = here != null ? FromStats : there != null ? FromOtherWarehouse : FromLeadTime,
                Transport = transport!.Value,
                Lead = lead,
                Arrival = arrival,
                Need = need,
                // In time if it comes within the week it is needed.
                InTime = need == null || arrival < need.Value.AddDays(7),
                Freight = perKg == null || weight == null ? null : (double?)((s!.BaseCharge ?? 0) + perKg.Value * weight.Value * o.RecommendedQty),
                Main = i != null && i.IVEND == r.VendorCode,
            };

        return
            from t in timed
            // A key that sorts as the routes are preferred: in time, by freight (known first), then quicker; or else quicker.
            let cost = t.Freight == null ? "1" + new string('0', 15) : "0" + ((long)Math.Round(t.Freight.Value * 100)).ToString("D15")
            let days = t.Lead.ToString("D5")
            let order = (t.InTime ? "0|" + cost + "|" + days : "1|" + days + "|" + cost) + "|" + (t.Main ? "0" : "1") + "|" + t.VendorCode + "|" + t.TransportMode
            orderby t.ITEMNUM, t.Warehouse, order
            select new RouteOption(
                t.ITEMNUM, t.Warehouse, (long)order.Rank(RankMethod.Ordinal).Over(new { t.ITEMNUM, t.Warehouse }), t.VendorCode, t.TransportMode, t.Quantity,
                t.Prepare, t.PrepareSource, t.Transport, t.Lead, t.Arrival, t.Need, t.InTime ? "Y" : "N", t.Freight, asOf);
    }
}
