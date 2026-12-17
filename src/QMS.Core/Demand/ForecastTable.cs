using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Storage;

namespace QMS.Core.Demand;

/// <summary>ITEM_FORECAST, the latest forecast of each item and warehouse. It has no log.</summary>
public static class ForecastTable
{
    public const string Name = "ITEM_FORECAST";

    /// <summary>
    /// Forecasts the demand after <paramref name="asOf"/> by the classification in ITEM_DEMAND_TYPE and merges it into
    /// the table, in one transaction. A forecast that comes out the same keeps its row and ForecastDate, and an item
    /// without orders its row.
    /// </summary>
    /// <returns>The rows inserted and those updated.</returns>
    public static (int New, int Changed) Update(DuckDbAdbc database, DateOnly asOf, ForecastParams? settings = null)
    {
        (int, int) counts = default;
        database.InTransaction(() =>
        {
            using DataFrame lines = database.Query("SELECT ITEMNUM, Warehouse, LODTE, LQORD FROM DEMANDHISTORY");
            using DataFrame replacements = database.Query("SELECT ITEMNUM_PARENT, ITEMNUM_CHILD, TYPE, USING_EXISTING FROM DPS");
            using DataFrame kinds = database.Query($"SELECT ITEMNUM, Warehouse, DemandType, ActivityLevel FROM {DemandTypeTable.Name}");
            using DataFrame stored = database.Query($"SELECT ITEMNUM, Warehouse, Forecast_monthly, ForecastDate, ForecastModel, ForecastSeriesJSON FROM {Name}");
            using DataFrame computed = DemandForecast.Of(
                lines.AsQueryable<DemandLine>(), replacements.AsQueryable<Replacement>(), kinds.AsQueryable<DemandKind>(), asOf, settings).ToDataFrame();

            IQueryable<ItemForecast> table = stored.AsQueryable<ItemForecast>(), forecasts = computed.AsQueryable<ItemForecast>();

            var differing =
                from f in forecasts
                join t in table on new { f.ITEMNUM, f.Warehouse } equals new { t.ITEMNUM, t.Warehouse } into found
                from t in found.DefaultIfEmpty()
                where t == null || t.ForecastModel != f.ForecastModel || t.ForecastSeriesJSON != f.ForecastSeriesJSON || t.Forecast_monthly != f.Forecast_monthly
                select new { IsNew = t == null };
            counts = (differing.Count(d => d.IsNew), differing.Count(d => !d.IsNew));

            using DataFrame merged = table.Merge(forecasts, t => new { t.ITEMNUM, t.Warehouse }, f => new { f.ITEMNUM, f.Warehouse })
                .WhenMatched(
                    (t, f) => t.ForecastModel != f.ForecastModel || t.ForecastSeriesJSON != f.ForecastSeriesJSON || t.Forecast_monthly != f.Forecast_monthly,
                    then => then.Update())
                .WhenNotMatchedByTarget(then => then.Insert())
                .IncludeNulls() // a whole row's null is written too, not passed over
                .ToDataFrame();

            database.Execute($"DELETE FROM {Name}");
            database.Append(Name, merged);
        });
        return counts;
    }
}
