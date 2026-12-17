using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.LeadTime;
using QMS.Core.Storage;

namespace QMS.Core.Demand;

/// <summary>MRP_ORDERS, what to order now: a snapshot, replaced on each run.</summary>
public static class MrpTable
{
    public const string Name = "MRP_ORDERS";

    /// <summary>
    /// Computes the orders as of <paramref name="asOf"/>, by the classification in ITEM_DEMAND_TYPE, the forecast it gives
    /// and the safety stock in ITEM_SAFETY: static ones by IWI's lead times, dynamic ones by those of ITEM_SMART_LEADTIME
    /// and ITEM_TRANSPORT_PREFERENCE. Each puts them in place of the table's rows of its algorithm, all in one transaction.
    /// </summary>
    /// <returns>The static and the dynamic rows written.</returns>
    public static (int Static, int Dynamic) Update(DuckDbAdbc database, DateOnly asOf, MrpParams? settings = null, ForecastParams? forecastSettings = null)
    {
        (int, int) written = default;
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
            using DataFrame smart = database.Query("SELECT * FROM ITEM_SMART_LEADTIME"), preferences = database.Query("SELECT * FROM ITEM_TRANSPORT_PREFERENCE");
            using DataFrame statics = Mrp.Of(
                lines.AsQueryable<DemandLine>(), replacements.AsQueryable<Replacement>(), kinds, forecast, safeties.AsQueryable<ItemSafety>(),
                descriptions.AsQueryable<ItemDescription>(), orderings.AsQueryable<WarehouseOrdering>(), stock.AsQueryable<Stock>(), asOf, settings).ToDataFrame();
            using DataFrame dynamics = Mrp.WithSmartLeadTimes(
                lines.AsQueryable<DemandLine>(), replacements.AsQueryable<Replacement>(), kinds, forecast, safeties.AsQueryable<ItemSafety>(),
                descriptions.AsQueryable<ItemDescription>(), orderings.AsQueryable<WarehouseOrdering>(), stock.AsQueryable<Stock>(),
                smart.AsQueryable<SmartLeadTime>(), preferences.AsQueryable<TransportPreference>(), asOf, settings).ToDataFrame();

            database.Execute($"DELETE FROM {Name} WHERE Algorithm IN ('{Mrp.Static}', '{Mrp.Dynamic}')");
            database.Append(Name, statics);
            database.Append(Name, dynamics);
            written = ((int)statics.Height, (int)dynamics.Height);
        });
        return written;
    }
}
