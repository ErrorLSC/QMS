using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Changes;
using QMS.Core.Demand;
using QMS.Core.Storage;

namespace QMS.Core.Eta;

/// <summary>A row of VIRTUAL_STOCK_TRANSACTION: what is expected to come in (above 0) or go out of stock in a week.</summary>
public sealed record VirtualTransaction(string ITEMNUM, string Warehouse, string YearWeek, string StockChangeType, double QtyChange);

/// <summary>The stock movements to expect: the ETAs coming in and the forecast going out, week by week.</summary>
public static class VirtualTransactions
{
    public const string Name = "VIRTUAL_STOCK_TRANSACTION", Inbound = "ETAInbound", Demand = "ForecastDemand";

    /// <summary>The columns that identify a row: an item's move of a kind in a week.</summary>
    public static readonly string[] Key = ["ITEMNUM", "Warehouse", "YearWeek", "StockChangeType"];

    private sealed record Ahead(int Step, string YearWeek);

    /// <summary>
    /// The movements from the week of <paramref name="asOf"/> on: the ETAs' quantities in their weeks, and the forecast's,
    /// as consumption, in the weeks after; by item, warehouse, week and kind. A movement of nothing is left out.
    /// </summary>
    /// <remarks>
    /// An overdue ETA is still coming: it counts in the week of <paramref name="asOf"/>. Python dropped it; it also read
    /// the forecasts stored, of whatever day, and put their first week in the week it ran, where the forecast's first
    /// week is the one after its date.
    /// </remarks>
    public static IQueryable<VirtualTransaction> Of(IQueryable<EtaRow> etas, IQueryable<ForecastWeek> forecast, DateOnly asOf, int horizon = 52)
    {
        string thisWeek = Etas.WeekOf(asOf);
        DateOnly monday = WeeklyDemand.MondayOf(asOf);
        IQueryable<Ahead> ahead = Enumerable.Range(1, horizon).Select(step => new Ahead(step, Etas.WeekOf(monday.AddDays(7 * step)))).AsPolarsQueryable();

        var inbound =
            from e in etas
            select new { e.ITEMNUM, e.Warehouse, YearWeek = e.ETA_Date < monday ? thisWeek : e.ETA_Week, Kind = Inbound, Quantity = e.InTransitQty };

        var outbound =
            from f in forecast
            join a in ahead on f.Step equals a.Step
            select new { f.ITEMNUM, f.Warehouse, a.YearWeek, Kind = Demand, Quantity = -(f.Quantity ?? 0) };

        return
            from m in inbound.Concat(outbound)
            group m.Quantity by new { m.ITEMNUM, m.Warehouse, m.YearWeek, m.Kind } into g
            let total = g.Sum()
            where total != 0
            orderby g.Key.ITEMNUM, g.Key.Warehouse, g.Key.YearWeek, g.Key.Kind
            select new VirtualTransaction(g.Key.ITEMNUM, g.Key.Warehouse, g.Key.YearWeek, g.Key.Kind, total);
    }

    /// <summary>
    /// Computes the movements as of <paramref name="asOf"/>, from PO_ETA_RECOMMENDATION and the forecast of the
    /// classification stored (as MRP computes it), and puts them in place of the table's rows.
    /// </summary>
    public static TableReplacement Update(DuckDbAdbc database, DateOnly asOf, ForecastParams? settings = null)
    {
        TableReplacement? replaced = null;
        database.InTransaction(() =>
        {
            using DataFrame etas = database.Query($"SELECT * FROM {EtaTable.Name}"), lines = database.Query(DemandHistory.Lines);
            using DataFrame replacements = database.Query("SELECT ITEMNUM_PARENT, ITEMNUM_CHILD, TYPE, USING_EXISTING FROM DPS");
            using DataFrame classes = database.Query($"SELECT ITEMNUM, Warehouse, DemandType, ActivityLevel FROM {DemandTypeTable.Name}");
            IQueryable<ForecastWeek> forecast = DemandForecast.Weeks(
                lines.AsQueryable<DemandLine>(), replacements.AsQueryable<Replacement>(), classes.AsQueryable<DemandKind>(), asOf, settings);
            using DataFrame moves = Of(etas.AsQueryable<EtaRow>(), forecast, asOf).ToDataFrame();
            replaced = new TableWriter(database).Replace(Name, moves, new(Key));
        });
        return replaced!;
    }
}
