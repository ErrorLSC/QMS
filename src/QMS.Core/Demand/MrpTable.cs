using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Changes;
using QMS.Core.Eta;
using QMS.Core.LeadTime;
using QMS.Core.Route;
using QMS.Core.Storage;

namespace QMS.Core.Demand;

/// <summary>SMART_MRP_ORDERS, the PO lines to place now (see <see cref="SmartMrp"/>): a snapshot, replaced on each run.</summary>
public static class MrpTable
{
    public const string Name = "SMART_MRP_ORDERS";

    /// <summary>The columns that identify a row: a PO line.</summary>
    public static readonly string[] Key = ["ITEMNUM", "Warehouse", "VendorCode", "TransportMode"];

    /// <summary>
    /// Plans the orders as of <paramref name="asOf"/>, by the classification in ITEM_DEMAND_TYPE, the forecast it gives,
    /// the safety stock in ITEM_SAFETY, the stock, the ETAs in PO_ETA_RECOMMENDATION and the lead-time tables, and puts
    /// them in place of the table's rows, created if it is not there.
    /// </summary>
    /// <param name="cargo">Which goods may never fly (none if null).</param>
    public static TableReplacement Update(
        ITableStore store, DateOnly asOf, MrpParams? settings = null, ForecastParams? forecastSettings = null, QMS.Core.Fcl.CargoRules? cargo = null)
    {
        TableReplacement? replaced = null;
        store.Step(() =>
        {
            using Sources source = new(store);
            IQueryable<DemandLine> lines = source.Lines();
            IQueryable<Replacement> replacements = source.Replacements();
            IQueryable<DemandClass> kinds = source.Table(DemandTypeTable.Name).AsQueryable<DemandClass>();
            IQueryable<ForecastWeek> forecast = DemandForecast.Weeks(
                lines, replacements, kinds.Select(c => new DemandKind(c.ITEMNUM, c.Warehouse, c.DemandType, c.ActivityLevel)), asOf, forecastSettings);
            MrpData data = new(
                lines, replacements, kinds, forecast, source.Table(SafetyTable.Name).AsQueryable<ItemSafety>(), source.Descriptions(), source.Orderings(),
                source.Stock(), source.Table(EtaTable.Name).AsQueryable<EtaRow>(), source.Routes(), source.Goods(), cargo);
            using DataFrame orders = SmartMrp.Of(data, asOf, settings, (forecastSettings ?? new()).HorizonWeeks).ToDataFrame();
            replaced = store.Replace(Name, orders, new(Key));
        });
        return replaced!;
    }
}
