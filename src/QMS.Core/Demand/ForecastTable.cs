using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Storage;

namespace QMS.Core.Demand;

/// <summary>ITEM_FORECAST, the latest forecast of each item and warehouse. It has no log.</summary>
public static class ForecastTable
{
    public const string Name = "ITEM_FORECAST";

    /// <summary>The columns that identify a row: an item at a warehouse (merged on them).</summary>
    public static readonly string[] Key = ["ITEMNUM", "Warehouse"];

    /// <summary>
    /// Forecasts the demand after <paramref name="asOf"/> by the classification in ITEM_DEMAND_TYPE and merges it into
    /// the table, in one transaction. A forecast that comes out the same keeps its row and ForecastDate, and an item
    /// without orders its row.
    /// </summary>
    /// <returns>The rows inserted and those updated.</returns>
    public static (int New, int Changed) Update(ITableStore store, DateOnly asOf, ForecastParams? settings = null)
    {
        (int, int) counts = default;
        store.Step(() =>
        {
            using Sources source = new(store);
            IQueryable<DemandKind> kinds = source.Table(DemandTypeTable.Name, "ITEMNUM", "Warehouse", "DemandType", "ActivityLevel").AsQueryable<DemandKind>();
            using DataFrame stored = store.Read(Name, "ITEMNUM", "Warehouse", "Forecast_monthly", "ForecastDate", "ForecastModel", "ForecastSeriesJSON");
            using DataFrame computed = DemandForecast.Of(source.Lines(), source.Replacements(), kinds, asOf, settings).ToDataFrame();

            IQueryable<ItemForecast> table = stored.AsQueryable<ItemForecast>(), forecasts = computed.AsQueryable<ItemForecast>();

            using DataFrame merged = table.Merge(forecasts, t => new { t.ITEMNUM, t.Warehouse }, f => new { f.ITEMNUM, f.Warehouse })
                .WhenMatched(
                    (t, f) => t.ForecastModel != f.ForecastModel || t.ForecastSeriesJSON != f.ForecastSeriesJSON || t.Forecast_monthly != f.Forecast_monthly,
                    then => then.Update())
                .WhenNotMatchedByTarget(then => then.Insert())
                .IncludeNulls() // a whole row's null is written too, not passed over
                .ToDataFrame(out MergeCounts merge); // inserted: new rows; updated: those the clause took, which differ
            counts = ((int)merge.Inserted, (int)merge.Updated);

            store.Overwrite(Name, merged);
        });
        return counts;
    }
}
