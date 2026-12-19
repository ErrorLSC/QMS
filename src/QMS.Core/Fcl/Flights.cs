using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.LeadTime;

namespace QMS.Core.Fcl;

/// <summary>
/// A row of BLOCKED_FLIGHTS: a line SmartMRP would fly (<see cref="SmartOrder"/>) were its goods not of those that never
/// fly. Not proposed: it may go only where someone entitled to approves it.
/// </summary>
/// <param name="SeaQtyLess">What SmartMRP's order by sea of the item would be less by, were this flown.</param>
/// <param name="UnitKg">A piece's gross kilograms.</param>
/// <param name="UnitCost">A piece's standard cost.</param>
public sealed record BlockedFlight(
    string ITEMNUM, string Warehouse, string VendorCode, string TransportMode, string Plan, long OrderQty, long LeadDays, DateOnly ArrivalDate,
    DateOnly? NeedDate, string InTime, double? Freight, string DemandType, string ActivityLevel, long AvailableStock, long OnOrder, double SafetyStock,
    double Forecast_within_LT, long MOQ, string? ITEMDESC, string? CXPPLC, DateOnly CalcDate, long SeaQtyLess, double UnitKg, double UnitCost)
{
    /// <summary>What is approved, in yen: <paramref name="quantity"/> pieces at standard cost and their air freight (the line's, more in proportion above its quantity).</summary>
    public long Amount(long quantity) => (long)Math.Ceiling(quantity * UnitCost + (Freight ?? 0) * Math.Max(1, (double)quantity / OrderQty));
}

/// <summary>
/// The flights the rule on goods that never fly (<see cref="CargoRules"/>) stops: the rule is a principle, and an exception
/// to it is someone's to approve, so what it stops is shown, not lost.
/// </summary>
public static class Flights
{
    public const string Name = "BLOCKED_FLIGHTS";

    public static readonly string[] Key = MrpTable.Key;

    /// <summary>
    /// SmartMRP planned again for the goods that never fly as if they could, and of that the lines by air: the same
    /// quantities, routes and freight as any flight it plans, the weight a bridge may have included.
    /// </summary>
    /// <param name="orders">The plan made, by the rule.</param>
    public static DataFrame Of(MrpData data, IQueryable<SmartOrder> orders, DateOnly asOf, MrpParams? settings, int horizonWeeks)
    {
        if (data.Goods == null || data.Cargo == null || string.IsNullOrEmpty(data.Cargo.NeverFlyWord)) return DataFrame.From<BlockedFlight>([]);
        IQueryable<ItemCargo> grounded = Cargo.Of(data.Goods, data.Cargo).Where(c => c.SeaOnly);
        IQueryable<DemandClass> classes =
            from c in data.Classes
            join g in grounded on c.ITEMNUM equals g.ITEMNUM
            select c;
        using DataFrame free = SmartMrp.Of(data with { Classes = classes, Cargo = data.Cargo with { NeverFlyWord = null } }, asOf, settings, horizonWeeks).ToDataFrame();
        return Stopped(free.AsQueryable<SmartOrder>(), orders, grounded).ToDataFrame();
    }

    private sealed record SeaQuantity(string ITEMNUM, string Warehouse, long Quantity);

    /// <summary>The lines by air of the plan <paramref name="free"/> of the rule, with what they save by sea of the plan by it.</summary>
    public static IQueryable<BlockedFlight> Stopped(IQueryable<SmartOrder> free, IQueryable<SmartOrder> ruled, IQueryable<ItemCargo> grounded)
    {
        static IQueryable<SeaQuantity> Sea(IQueryable<SmartOrder> orders) =>
            from o in orders
            where o.TransportMode == TransportModes.Vessel
            group o.OrderQty by new { o.ITEMNUM, o.Warehouse } into g
            select new SeaQuantity(g.Key.ITEMNUM, g.Key.Warehouse, g.Sum());
        return
            from o in free
            where (o.TransportMode == TransportModes.Air || o.TransportMode == TransportModes.Courier) && o.Plan != SmartMrp.Unsourced && o.OrderQty > 0
            join g in grounded on o.ITEMNUM equals g.ITEMNUM
            join r in Sea(ruled) on new { o.ITEMNUM, o.Warehouse } equals new { r.ITEMNUM, r.Warehouse } into now
            from r in now.DefaultIfEmpty()
            join f in Sea(free) on new { o.ITEMNUM, o.Warehouse } equals new { f.ITEMNUM, f.Warehouse } into then
            from f in then.DefaultIfEmpty()
            let less = (r == null ? 0 : r.Quantity) - (f == null ? 0 : f.Quantity)
            orderby o.ITEMNUM, o.Warehouse
            select new BlockedFlight(
                o.ITEMNUM, o.Warehouse, o.VendorCode, o.TransportMode, o.Plan, o.OrderQty, o.LeadDays, o.ArrivalDate, o.NeedDate, o.InTime, o.Freight, o.DemandType,
                o.ActivityLevel, o.AvailableStock, o.OnOrder, o.SafetyStock, o.Forecast_within_LT, o.MOQ, o.ITEMDESC, o.CXPPLC, o.CalcDate, less > 0 ? less : 0,
                g.GrossKg, g.Cost);
    }
}
