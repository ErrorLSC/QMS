using Polars.CSharp.Linq;
using QMS.Core.Storage;

namespace QMS.Core.Demand;

/// <summary>
/// The forecast a plan is made of. Every step of the chain that needs it takes it here (the forecast's table, MRP, the
/// consolidation, the inventory plan), so that all plan the same demand: what changes the forecast of a plan belongs here.
/// </summary>
/// <remarks>
/// Not here: the backtest and the simulations, which try the statistical methods on the past (<see cref="DemandForecast.Weeks"/>).
/// Nor, as yet, the safety stock of burst demand, a share of the statistical forecast: whether it is to follow a forecast the
/// planners change is open.
/// </remarks>
public static class PlannedForecast
{
    /// <summary>The forecast of every classified item (ITEM_DEMAND_TYPE) week by week, the known orders not yet taken off.</summary>
    public static IQueryable<ForecastWeek> Weeks(Sources source, DateOnly asOf, ForecastParams? settings = null) =>
        DemandForecast.Weeks(
            source.Lines(), source.Replacements(), source.Table(DemandTypeTable.Name, "ITEMNUM", "Warehouse", "DemandType", "ActivityLevel").AsQueryable<DemandKind>(),
            asOf, settings);

    /// <summary>
    /// The forecast less what the known orders consumed, and the orders the stock's allocation does not hold
    /// (<see cref="ForecastConsumption"/>): the demand of each warehouse's own customers.
    /// </summary>
    public static NetForecast Net(Sources source, DateOnly asOf, ForecastParams? settings = null) =>
        ForecastConsumption.Of(source.CustomerOrders(), source.Lines(), source.Replacements(), Weeks(source, asOf, settings), asOf, settings, source.OnHand());

    /// <summary>What MRP planned, for the steps after it: <see cref="Net"/> with the transfers it planned as demand of the warehouses that send them.</summary>
    public static IQueryable<ForecastWeek> Planned(Sources source, DateOnly asOf, ForecastParams? settings = null) =>
        Net(source, asOf, settings).With(source.PlannedTransfers()).Planned;
}
