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

    private sealed record Beside(string ITEMNUM, string Warehouse, double Statistic_monthly, string StatisticSeriesJSON, string AdjustedWhy);

    /// <summary>
    /// Forecasts the demand after <paramref name="asOf"/> by the classification in ITEM_DEMAND_TYPE and merges it into
    /// the table, in one transaction. A forecast that comes out the same keeps its row and ForecastDate, and an item
    /// without orders its row. One the planners adjusted has the statistical forecast beside it.
    /// </summary>
    /// <returns>The rows inserted and those updated.</returns>
    public static (int New, int Changed) Update(ITableStore store, DateOnly asOf, ForecastParams? settings = null)
    {
        (int, int) counts = default;
        store.Step(() =>
        {
            using Sources source = new(store);
            using DataFrame kept = store.Read(Name);
            if (!kept.Columns.Contains(nameof(ItemForecast.AdjustedWhy))) throw new InvalidOperationException($"{Name} was written by an earlier QMS: bring the lake up to date first (qms lake migrate).");
            using DataFrame stored = kept.Select("ITEMNUM", "Warehouse", "Forecast_monthly", "ForecastDate", "ForecastModel", "ForecastSeriesJSON",
                "Statistic_monthly", "StatisticSeriesJSON", "AdjustedWhy");
            using DataFrame computed = DemandForecast.Rows(PlannedForecast.Weeks(source, asOf, settings), asOf).ToDataFrame();
            using DataFrame beside = DataFrame.From<Beside>(Statistics(source, asOf, settings));

            IQueryable<ItemForecast> table = stored.AsQueryable<ItemForecast>(), forecasts = computed.AsQueryable<ItemForecast>();
            if (beside.Height > 0)
                forecasts =
                    from f in forecasts
                    join s in beside.AsQueryable<Beside>() on new { f.ITEMNUM, f.Warehouse } equals new { s.ITEMNUM, s.Warehouse } into adjusted
                    from s in adjusted.DefaultIfEmpty()
                    select new ItemForecast(
                        f.ITEMNUM, f.Warehouse, f.Forecast_monthly, f.ForecastDate, f.ForecastModel, f.ForecastSeriesJSON,
                        s == null ? null : (double?)s.Statistic_monthly, s == null ? null : s.StatisticSeriesJSON, s == null ? null : s.AdjustedWhy);

            using DataFrame merged = table.Merge(forecasts, t => new { t.ITEMNUM, t.Warehouse }, f => new { f.ITEMNUM, f.Warehouse })
                .WhenMatched(
                    (t, f) => t.ForecastModel != f.ForecastModel || t.ForecastSeriesJSON != f.ForecastSeriesJSON || t.Forecast_monthly != f.Forecast_monthly
                        || t.StatisticSeriesJSON != f.StatisticSeriesJSON || t.AdjustedWhy != f.AdjustedWhy,
                    then => then.Update())
                .WhenNotMatchedByTarget(then => then.Insert())
                .IncludeNulls() // a whole row's null is written too, not passed over
                .ToDataFrame(out MergeCounts merge); // inserted: new rows; updated: those the clause took, which differ
            counts = ((int)merge.Inserted, (int)merge.Updated);

            store.Overwrite(Name, merged);
        });
        return counts;
    }

    /// <summary>The statistical forecast of the items the planners adjusted, and why they did.</summary>
    private static List<Beside> Statistics(Sources source, DateOnly asOf, ForecastParams? settings)
    {
        var reasons = ForecastAdjustments.Reasons(source.ForecastAdjustments, asOf, (settings ?? new()).HorizonWeeks);
        if (reasons.Count == 0) return [];
        IQueryable<Route.ItemPlace> places = reasons.Keys.Select(k => new Route.ItemPlace(k.ITEMNUM, k.Warehouse)).AsPolarsQueryable();
        return [.. DemandForecast.Rows(
                from f in PlannedForecast.Statistical(source, asOf, settings)
                join p in places on new { f.ITEMNUM, f.Warehouse } equals new { p.ITEMNUM, p.Warehouse }
                select f, asOf).ToList()
            .Select(s => new Beside(s.ITEMNUM, s.Warehouse, s.Forecast_monthly, s.ForecastSeriesJSON, reasons[(s.ITEMNUM, s.Warehouse)]))];
    }
}
