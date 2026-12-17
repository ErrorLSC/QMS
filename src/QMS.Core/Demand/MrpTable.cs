using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Storage;

namespace QMS.Core.Demand;

/// <summary>MRP_ORDERS, what to order now: a snapshot, its rows of one algorithm replaced on each run.</summary>
public static class MrpTable
{
    public const string Name = "MRP_ORDERS";

    /// <summary>
    /// Computes the static orders as of <paramref name="asOf"/>, by the classification in ITEM_DEMAND_TYPE, the forecast
    /// it gives and the safety stock in ITEM_SAFETY, and puts them in place of the table's static rows, in one transaction.
    /// </summary>
    /// <returns>The rows written.</returns>
    public static int Update(DuckDbAdbc database, DateOnly asOf, MrpParams? settings = null, ForecastParams? forecastSettings = null)
    {
        int written = 0;
        database.InTransaction(() =>
        {
            using DataFrame lines = database.Query("SELECT ITEMNUM, Warehouse, LODTE, LQORD FROM DEMANDHISTORY");
            using DataFrame replacements = database.Query("SELECT ITEMNUM_PARENT, ITEMNUM_CHILD, TYPE, USING_EXISTING FROM DPS");
            using DataFrame classes = database.Query($"SELECT * FROM {DemandTypeTable.Name}");
            using DataFrame safeties = database.Query($"SELECT * FROM {SafetyTable.Name}");
            using DataFrame descriptions = database.Query("SELECT ITEMNUM, IDESC, IVEND, VNDNAM, CXPPLC FROM IIM");
            using DataFrame orderings = database.Query("SELECT ITEMNUM, Warehouse, WLEAD, WSAFE, MOQ, WLOTS FROM IWI");
            using DataFrame stock = database.Query("SELECT ITEMNUM, Warehouse, AVAIL, IONOD FROM STKOH_IWI_AVAIL");

            IQueryable<DemandClass> kinds = classes.AsQueryable<DemandClass>();
            IQueryable<ForecastWeek> forecast = DemandForecast.Weeks(
                lines.AsQueryable<DemandLine>(), replacements.AsQueryable<Replacement>(),
                kinds.Select(c => new DemandKind(c.ITEMNUM, c.Warehouse, c.DemandType, c.ActivityLevel)), asOf, forecastSettings);
            using DataFrame orders = Mrp.Of(
                lines.AsQueryable<DemandLine>(), replacements.AsQueryable<Replacement>(), kinds, forecast, safeties.AsQueryable<ItemSafety>(),
                descriptions.AsQueryable<ItemDescription>(), orderings.AsQueryable<WarehouseOrdering>(), stock.AsQueryable<Stock>(), asOf, settings).ToDataFrame();

            database.Execute($"DELETE FROM {Name} WHERE Algorithm = '{Mrp.Static}'");
            database.Append(Name, orders);
            written = (int)orders.Height;
        });
        return written;
    }
}
