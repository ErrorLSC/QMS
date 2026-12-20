using Polars.CSharp.Linq;
using QMS.Core.Storage;

namespace QMS.Core.Demand;

/// <summary>
/// The forecast a plan is made of. Every step of the chain that needs it takes it here (the forecast's table, MRP, the
/// consolidation, the inventory plan), so that all plan the same demand: what changes the forecast of a plan belongs here.
/// </summary>
/// <remarks>
/// Not here: the backtest and the simulations, which try the statistical methods on the past (<see cref="DemandForecast.Weeks"/>).
/// Nor the safety stock of burst demand, a share of the statistical forecast: it does not follow what the planners change.
/// </remarks>
public static class PlannedForecast
{
    /// <summary>The forecast of every classified item week by week, the known orders not yet taken off: the statistical one with the planners' adjustments in it.</summary>
    public static IQueryable<ForecastWeek> Weeks(Sources source, DateOnly asOf, ForecastParams? settings = null) =>
        ForecastAdjustments.Apply(Statistical(source, asOf, settings), source.ForecastAdjustments, asOf, (settings ?? new()).HorizonWeeks);

    /// <summary>The statistical forecast of every classified item (ITEM_DEMAND_TYPE), whatever the planners say: none of those they introduced (<see cref="NewProducts"/>).</summary>
    public static IQueryable<ForecastWeek> Statistical(Sources source, DateOnly asOf, ForecastParams? settings = null) =>
        NewProducts.Weeks(source, DemandForecast.Weeks(
            source.Lines(), source.Replacements(), source.Table(DemandTypeTable.Name, "ITEMNUM", "Warehouse", "DemandType", "ActivityLevel").AsQueryable<DemandKind>(),
            asOf, settings), (settings ?? new()).HorizonWeeks);

    /// <summary>
    /// The forecast less what the known orders consumed, and the orders the stock's allocation does not hold
    /// (<see cref="ForecastConsumption"/>): the demand of each warehouse's own customers.
    /// </summary>
    /// <param name="stocking">With the first stock of the new products (<see cref="NewProducts"/>), which is to be bought; not where it is asked what leaves.</param>
    public static NetForecast Net(Sources source, DateOnly asOf, ForecastParams? settings = null, bool stocking = true)
    {
        NetForecast net = ForecastConsumption.Of(source.CustomerOrders(), source.Lines(), source.Replacements(), Weeks(source, asOf, settings), asOf, settings, source.OnHand());
        return stocking ? NewProducts.Stocked(source, net, asOf, (settings ?? new()).HorizonWeeks) : net;
    }

    /// <summary>What MRP planned, for the steps after it: <see cref="Net"/> with the transfers it planned as demand of the warehouses that send them.</summary>
    public static IQueryable<ForecastWeek> Planned(Sources source, DateOnly asOf, ForecastParams? settings = null, bool stocking = true) =>
        Net(source, asOf, settings, stocking).With(source.PlannedTransfers()).Planned;
}
