using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Eta;
using QMS.Core.Fcl;
using QMS.Core.LeadTime;
using QMS.Core.Route;

namespace QMS.Core.Demand;

/// <summary>
/// A row of SMART_MRP_ORDERS: a PO line to place, of an item from a vendor by a mode, what for (<see cref="SmartMrp.Sea"/>,
/// <see cref="SmartMrp.Bridge"/> or <see cref="SmartMrp.Main"/>), when it would arrive and what its freight would cost; with the
/// item's MRP figures (the forecast over the planning lead time, the net requirement), the same in each of its lines.
/// </summary>
/// <param name="NeedDate">The Monday of the week the stock is projected below the safety stock; null if it is not.</param>
/// <param name="Freight">Yen, by the route's fitted charges; null where none are, or the route is IWI's lead time alone.</param>
public sealed record SmartOrder(
    string ITEMNUM, string Warehouse, string VendorCode, string TransportMode, string Plan, long OrderQty, long LeadDays, DateOnly ArrivalDate,
    DateOnly? NeedDate, string InTime, double? Freight, string? OrderReason, string DemandType, string ActivityLevel, long AvailableStock, long OnOrder,
    double SafetyStock, double Forecast_within_LT, double NetRequirement, long MOQ, string? ITEMDESC, string? CXPPLC, DateOnly CalcDate,
    string? LeadTimeSource = null);

/// <summary>What the smart MRP plans from; without <paramref name="Goods"/> and <paramref name="Cargo"/>, no item is barred from flying.</summary>
public sealed record MrpData(
    IQueryable<DemandLine> Lines, IQueryable<Replacement> Replacements, IQueryable<DemandClass> Classes, IQueryable<ForecastWeek> Forecast,
    IQueryable<ItemSafety> Safeties, IQueryable<ItemDescription> Descriptions, IQueryable<WarehouseOrdering> Orderings, IQueryable<Stock> Stock,
    IQueryable<EtaRow> Etas, RouteMasters Routes, IQueryable<ItemGoods>? Goods = null, CargoRules? Cargo = null);

public static class SmartMrp
{
    public const string Algorithm = "Smart";

    /// <summary>What a line is for: by sea, flown before the sea comes, or by an item's only kind of route.</summary>
    public const string Sea = "Sea", Bridge = "Bridge", Main = "Main";

    /// <summary>
    /// The plan of an item that cannot be bought: it has no route left that is not switched off in the master data, and its
    /// main vendor none either. Not ordered: <see cref="MrpTable"/> keeps it apart, as a plan exception (<see cref="PlanExceptions"/>).
    /// </summary>
    public const string Unsourced = "Unsourced";

    /// <summary>The mode of an item without a route: ordered by IWI's lead time from its main vendor.</summary>
    public const string Default = "Default";

    private sealed record Offset(int Week);

    /// <summary>
    /// What to order of each item, from whom and how: MRP planned by the sea, flying only what cannot wait.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The routes of an item are <see cref="Routes.Candidates"/>: the best by sea (the cheapest a piece, those of unknown
    /// freight after, then the quicker) and the best other (the quicker, then the cheaper); on a tie, the main vendor,
    /// then by name. An item is planned by its sea route's lead time if it has one, else by its other route's, else by
    /// IWI's (<see cref="Default"/>, from its main vendor). How much to order is MRP's (<see cref="Mrp"/>): the forecast
    /// over that lead time and the safety stock, less the stock available and on order, the MOQ at least, and its reason.
    /// </para>
    /// <para>
    /// The stock is projected week by week from what is available, the ETAs (an overdue one this week) and the forecast.
    /// Where the sea route's order comes after the week the stock falls below the safety stock, the most it falls short
    /// until the sea comes (of the <see cref="MrpParams.BridgeTo"/> share of the safety stock: the whole by default, none
    /// to only keep it from running out) flies by the other route (<see cref="Bridge"/>), the MOQ at least, as part of the order, and
    /// the rest goes by sea; if there is nothing to order, the shortfall alone flies. A rest that is only the order's
    /// rounding up to a whole piece flies with the bridge, not by sea alone. Goods that may never fly
    /// (<see cref="Cargo.NeverFly"/>, too long for air), and a bridge heavier than <see cref="CargoRules.MaxAirKg"/>, go all by sea. So the sea carries what it can, and
    /// what follows is back on its rhythm. Planned by the sea, the order comes earlier than by IWI's lead time, which most
    /// items have shorter than the sea's.
    /// </para>
    /// <para>
    /// The vendors are their group's logistics centres and factories and quote alike: routes differ by freight, base
    /// charge plus cost per kilogram times the item's net weight and the quantity.
    /// </para>
    /// </remarks>
    /// <param name="horizonWeeks">The weeks the stock is projected over to find when it falls short: the planning horizon (<see cref="ForecastParams.HorizonWeeks"/>).</param>
    public static IQueryable<SmartOrder> Of(MrpData data, DateOnly asOf, MrpParams? settings = null, int horizonWeeks = ForecastParams.DefaultHorizonWeeks)
    {
        MrpParams p = settings ?? new();
        bool useMoq = p.UseMoq;
        long minMoq = Math.Max(p.MinMoq, 1);
        double bridgeTo = p.BridgeTo;
        DateOnly monday = WeeklyDemand.MondayOf(asOf);

        IQueryable<RouteCandidate> candidates = Routes.Candidates(data.Classes.Select(c => new ItemPlace(c.ITEMNUM, c.Warehouse)), data.Routes);
        IQueryable<RankedRoute> ranked = Routes.Ranked(candidates);
        // What the master data switched off: an item's routes, a main vendor with no mode left active.
        var blocked = candidates.Where(c => !c.Active).Select(c => new { c.ITEMNUM, c.Warehouse }).Distinct();
        var activeVendors = data.Routes.Vendors.Select(v => new { v.VendorCode }).Distinct();
        var offVendors = (data.Routes.Inactive ?? Array.Empty<VendorMode>().AsPolarsQueryable()).Select(v => new { v.VendorCode }).Distinct();
        var seas = ranked.Where(x => x.Sea && x.Best).Select(x => x.Route);
        var others = ranked.Where(x => !x.Sea && x.Best).Select(x => x.Route);

        var planned =
            from c in data.Classes
            join s in seas on new { c.ITEMNUM, c.Warehouse } equals new { s.ITEMNUM, s.Warehouse } into bySea
            from s in bySea.DefaultIfEmpty()
            join f in others on new { c.ITEMNUM, c.Warehouse } equals new { f.ITEMNUM, f.Warehouse } into byOther
            from f in byOther.DefaultIfEmpty()
            join o in data.Orderings on new { c.ITEMNUM, c.Warehouse } equals new { o.ITEMNUM, o.Warehouse } into ordered
            from o in ordered.DefaultIfEmpty()
            join d in data.Descriptions on c.ITEMNUM equals d.ITEMNUM into described
            from d in described.DefaultIfEmpty()
            join b in blocked on new { c.ITEMNUM, c.Warehouse } equals new { b.ITEMNUM, b.Warehouse } into wasBlocked
            from b in wasBlocked.DefaultIfEmpty()
            join av in activeVendors on (d == null ? null : d.IVEND) equals av.VendorCode into mainActive
            from av in mainActive.DefaultIfEmpty()
            join ov in offVendors on (d == null ? null : d.IVEND) equals ov.VendorCode into mainOff
            from ov in mainOff.DefaultIfEmpty()
            let days = s != null ? s.LeadDays : f != null ? f.LeadDays : o == null ? 0 : o.WLEAD ?? 0
            select new
            {
                c.ITEMNUM,
                c.Warehouse,
                Days = days,
                Weeks = (int)Math.Max(Math.Ceiling(days / 7.0), 1),
                Mode = s != null ? TransportModes.Vessel : f != null ? f.TransportMode : Default,
                HasSea = s != null,
                HasOther = f != null,
                SeaVendor = s == null ? null : s.VendorCode,
                SeaLead = s == null ? 0 : s.LeadDays,
                SeaFreight = s == null || s.CostPerKg == null || s.Weight == null ? null : (double?)(s.CostPerKg!.Value * s.Weight!.Value),
                SeaBase = s == null ? null : s.BaseCharge,
                SeaSource = s == null ? null : "prepare " + s.PrepareSource + ", transport " + s.TransportSource + (s.TransportWhy == null ? "" : " (" + s.TransportWhy + ")"),
                OtherVendor = f != null ? f.VendorCode : d == null ? null : d.IVEND,
                OtherMode = f != null ? f.TransportMode : Default,
                OtherLead = f != null ? f.LeadDays : o == null ? 0 : o.WLEAD ?? 0,
                OtherFreight = f == null || f.CostPerKg == null || f.Weight == null ? null : (double?)(f.CostPerKg!.Value * f.Weight!.Value),
                OtherBase = f == null ? null : f.BaseCharge,
                OtherSource = f == null ? "lead WLEAD (no route)" : "prepare " + f.PrepareSource + ", transport " + f.TransportSource + (f.TransportWhy == null ? "" : " (" + f.TransportWhy + ")"),
                // No route left, and the main vendor not to be ordered from by its lead time either, because the master data switched it off.
                Unsourced = s == null && f == null && av == null && (b != null || ov != null),
            };

        IQueryable<OrderLead> leads = planned.Select(x => new OrderLead(x.ITEMNUM, x.Warehouse, x.Days, x.Weeks, x.Mode));
        IQueryable<MrpOrder> orders = Mrp.Orders(
            data.Lines, data.Replacements, data.Classes, data.Forecast, data.Safeties, data.Descriptions, data.Orderings, data.Stock, leads, Algorithm, asOf,
            p);

        // The stock at the end of each week from this one: available, the ETAs in, the forecast out.
        IQueryable<Offset> weeks = Enumerable.Range(0, horizonWeeks + 1).Select(k => new Offset(k)).AsPolarsQueryable();
        var inbound =
            from e in data.Etas
            group e.InTransitQty by new { e.ITEMNUM, e.Warehouse, Week = e.ETA_Date < monday ? 0 : (e.ETA_Date.DayNumber - monday.DayNumber) / 7 } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, g.Key.Week, Quantity = g.Sum() };
        var projected =
            from o in orders
            from w in weeks
            join i in inbound on new { o.ITEMNUM, o.Warehouse, w.Week } equals new { i.ITEMNUM, i.Warehouse, i.Week } into came
            from i in came.DefaultIfEmpty()
            join f in data.Forecast on new { o.ITEMNUM, o.Warehouse, w.Week } equals new { f.ITEMNUM, f.Warehouse, Week = f.Step } into went
            from f in went.DefaultIfEmpty()
            let move = (i == null ? 0 : i.Quantity) - (f == null ? 0 : f.Quantity ?? 0)
            select new
            {
                o.ITEMNUM,
                o.Warehouse,
                w.Week,
                Short = o.FinalSafetyStock - (o.AvailableStock + move.CumSum().Over(new { o.ITEMNUM, o.Warehouse }, w.Week)),
                // What it falls short of the level a bridge flies it up to.
                Bridged = o.FinalSafetyStock * bridgeTo - (o.AvailableStock + move.CumSum().Over(new { o.ITEMNUM, o.Warehouse }, w.Week)),
            };
        var needed =
            from x in projected
            where x.Short > 0
            group x.Week by new { x.ITEMNUM, x.Warehouse } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, Week = g.Min() };

        IQueryable<ItemCargo> cargo = data.Goods == null || data.Cargo == null ? Array.Empty<ItemCargo>().AsPolarsQueryable() : Cargo.Of(data.Goods, data.Cargo);
        double maxAirKg = data.Cargo?.MaxAirKg ?? double.MaxValue;
        var weighed =
            from o in orders
            join r in cargo on o.ITEMNUM equals r.ITEMNUM into weights
            from r in weights.DefaultIfEmpty()
            join x in planned on new { o.ITEMNUM, o.Warehouse } equals new { x.ITEMNUM, x.Warehouse }
            join n in needed on new { o.ITEMNUM, o.Warehouse } equals new { n.ITEMNUM, n.Warehouse } into wanted
            from n in wanted.DefaultIfEmpty()
            let need = n == null ? null : (DateOnly?)monday.AddDays(7 * n.Week)
            let seaArrives = asOf.AddDays((int)x.SeaLead)
            let otherArrives = asOf.AddDays((int)x.OtherLead)
            select new
            {
                o,
                x,
                Need = need,
                GrossKg = r == null ? 0 : r.GrossKg,
                SeaWeek = (seaArrives.DayNumber - monday.DayNumber) / 7,
                OtherWeek = (otherArrives.DayNumber - monday.DayNumber) / 7,
                // A bridge where the sea comes after the week needed and another route can come before it; never of goods
                // that may not fly.
                Bridges = x.HasSea && x.HasOther && need != null && seaArrives >= need.Value.AddDays(7) && (r == null || !r.SeaOnly),
            };

        var shortfalls =
            from w in weighed
            where w.Bridges
            join s in projected on new { w.o.ITEMNUM, w.o.Warehouse } equals new { s.ITEMNUM, s.Warehouse }
            where s.Week >= w.OtherWeek && s.Week < w.SeaWeek
            group s.Bridged by new { s.ITEMNUM, s.Warehouse } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, Short = g.Max() };

        var split =
            from w in weighed
            join s in shortfalls on new { w.o.ITEMNUM, w.o.Warehouse } equals new { s.ITEMNUM, s.Warehouse } into fell
            from s in fell.DefaultIfEmpty()
            let shortfall = s == null || s.Short <= 0 ? 0 : (long)Math.Ceiling(s.Short)
            let least = useMoq ? Math.Max(w.o.MOQ, minMoq) : 1
            let wanted = shortfall == 0 ? 0 : w.o.RecommendedQty > 0 ? Math.Min(Math.Max(shortfall, least), w.o.RecommendedQty) : Math.Max(shortfall, least)
            let left = Math.Max(w.o.RecommendedQty - wanted, 0)
            // What is left for the sea only because the order was rounded up to a whole piece (the flight covers the
            // requirement but a fraction) flies with it: a piece by air costs less than a sea shipment of its own.
            let fraction = wanted > 0 && left == 1 && w.o.NetRequirement - wanted < 1 - Mrp.PieceDust
            let flight = fraction ? wanted + left : wanted
            // A bridge heavier than may fly does not: the whole order goes by sea.
            let flown = flight * w.GrossKg > maxAirKg ? 0 : flight
            select new { w.o, w.x, w.Need, Bridge = flown, Rest = Math.Max(w.o.RecommendedQty - flown, 0) };

        var lines =
            (from s in split
             where s.x.HasSea && s.Rest > 0
             select new { s.o, s.Need, Vendor = s.x.SeaVendor!, Mode = TransportModes.Vessel, Plan = Sea, Quantity = s.Rest, Lead = s.x.SeaLead, PerPiece = s.x.SeaFreight, Base = s.x.SeaBase, Source = s.x.SeaSource })
            .Concat(
                from s in split
                where s.Bridge > 0 || !s.x.HasSea && s.o.RecommendedQty > 0
                select new
                {
                    s.o,
                    s.Need,
                    Vendor = s.x.OtherVendor ?? "",
                    Mode = s.x.OtherMode,
                    Plan = s.x.HasSea ? Bridge : s.x.Unsourced ? Unsourced : Main,
                    Quantity = s.x.HasSea ? s.Bridge : s.o.RecommendedQty,
                    Lead = s.x.OtherLead,
                    PerPiece = s.x.OtherFreight,
                    Base = s.x.OtherBase,
                    Source = (string?)s.x.OtherSource,
                });

        return
            from l in lines
            let arrival = asOf.AddDays((int)l.Lead)
            orderby l.o.Warehouse, l.o.ITEMNUM, l.Plan
            select new SmartOrder(
                l.o.ITEMNUM, l.o.Warehouse, l.Vendor, l.Mode, l.Plan, l.Quantity, l.Lead, arrival, l.Need,
                l.Need == null || arrival < l.Need.Value.AddDays(7) ? "Y" : "N",
                l.PerPiece == null ? null : (double?)((l.Base ?? 0) + l.PerPiece.Value * l.Quantity),
                l.o.OrderReason ?? (l.Plan == Bridge ? "Bridge" : null), l.o.DemandType, l.o.ActivityLevel, l.o.AvailableStock, l.o.InTransitStock,
                l.o.FinalSafetyStock, l.o.Forecast_within_LT, l.o.NetRequirement, l.o.MOQ, l.o.ITEMDESC, l.o.CXPPLC, asOf, l.Source);
    }
}
