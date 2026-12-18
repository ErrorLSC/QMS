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

    private const string Create = $"""
        CREATE TABLE IF NOT EXISTS {Name} (
            ITEMNUM VARCHAR NOT NULL, Warehouse VARCHAR NOT NULL, VendorCode VARCHAR NOT NULL, TransportMode VARCHAR NOT NULL, Plan VARCHAR NOT NULL,
            OrderQty BIGINT NOT NULL, LeadDays BIGINT NOT NULL, ArrivalDate DATE NOT NULL, NeedDate DATE, InTime VARCHAR NOT NULL, Freight DOUBLE,
            OrderReason VARCHAR, DemandType VARCHAR NOT NULL, ActivityLevel VARCHAR NOT NULL, AvailableStock BIGINT NOT NULL, OnOrder BIGINT NOT NULL,
            SafetyStock DOUBLE NOT NULL, Forecast_within_LT DOUBLE NOT NULL, NetRequirement DOUBLE NOT NULL, MOQ BIGINT NOT NULL, ITEMDESC VARCHAR,
            CXPPLC VARCHAR, CalcDate DATE NOT NULL,
            PRIMARY KEY (ITEMNUM, Warehouse, VendorCode, TransportMode))
        """;

    /// <summary>
    /// Plans the orders as of <paramref name="asOf"/>, by the classification in ITEM_DEMAND_TYPE, the forecast it gives,
    /// the safety stock in ITEM_SAFETY, the stock, the ETAs in PO_ETA_RECOMMENDATION and the lead-time tables, and puts
    /// them in place of the table's rows, created if it is not there.
    /// </summary>
    /// <param name="cargo">Which goods may never fly (none if null).</param>
    public static TableReplacement Update(
        DuckDbAdbc database, DateOnly asOf, MrpParams? settings = null, ForecastParams? forecastSettings = null, QMS.Core.Fcl.CargoRules? cargo = null)
    {
        TableReplacement? replaced = null;
        database.InTransaction(() =>
        {
            database.Execute(Create);
            using DataFrame lines = database.Query(DemandHistory.Lines);
            using DataFrame replacements = database.Query("SELECT ITEMNUM_PARENT, ITEMNUM_CHILD, TYPE, USING_EXISTING FROM DPS");
            using DataFrame classes = database.Query($"SELECT * FROM {DemandTypeTable.Name}");
            using DataFrame safeties = database.Query($"SELECT * FROM {SafetyTable.Name}");
            using DataFrame descriptions = database.Query("SELECT ITEMNUM, IDESC, IVEND, VNDNAM, CXPPLC FROM IIM");
            using DataFrame orderings = database.Query("SELECT ITEMNUM, Warehouse, WLEAD, WSAFE, MOQ, WLOTS FROM IWI");
            using DataFrame stock = database.Query("SELECT ITEMNUM, Warehouse, AVAIL, IONOD FROM STKOH_IWI_AVAIL");
            using DataFrame etas = database.Query($"SELECT * FROM {EtaTable.Name}");
            using DataFrame preferences = database.Query($"SELECT * FROM {LeadTimeTables.Preferences}");
            using DataFrame prepare = database.Query($"SELECT * FROM {LeadTimeTables.Prepare}");
            using DataFrame weights = database.Query("SELECT ITEMNUM, IVEND, NETWEIGHT_KG FROM IIM");
            using DataFrame transport = database.Query($"SELECT * FROM {LeadTimeTables.Transport}");
            using DataFrame vendors = database.Query("SELECT VendorCode, TransportMode, TransportLeadTimeDays FROM VENDOR_MASTER WHERE IS_ACTIVE = 'Y'");
            using DataFrame warehouseItems = database.Query("SELECT ITEMNUM, Warehouse, WLEAD, WSAFE FROM IWI");
            using DataFrame goods = database.Query("SELECT ITEMNUM, CXPPLC, PGC, IDESC, NETWEIGHT_KG, ISCST FROM IIM");

            IQueryable<DemandClass> kinds = classes.AsQueryable<DemandClass>();
            IQueryable<ForecastWeek> forecast = DemandForecast.Weeks(
                lines.AsQueryable<DemandLine>(), replacements.AsQueryable<Replacement>(),
                kinds.Select(c => new DemandKind(c.ITEMNUM, c.Warehouse, c.DemandType, c.ActivityLevel)), asOf, forecastSettings);
            MrpData data = new(
                lines.AsQueryable<DemandLine>(), replacements.AsQueryable<Replacement>(), kinds, forecast, safeties.AsQueryable<ItemSafety>(),
                descriptions.AsQueryable<ItemDescription>(), orderings.AsQueryable<WarehouseOrdering>(), stock.AsQueryable<Stock>(), etas.AsQueryable<EtaRow>(),
                new RouteMasters(
                    preferences.AsQueryable<TransportPreference>(), weights.AsQueryable<ItemWeight>(), transport.AsQueryable<TransportStats>(),
                    vendors.AsQueryable<VendorLeadTime>(), prepare.AsQueryable<PrepareStats>(), warehouseItems.AsQueryable<WarehouseItem>()),
                goods.AsQueryable<QMS.Core.Fcl.ItemGoods>(), cargo);
            using DataFrame orders = SmartMrp.Of(data, asOf, settings).ToDataFrame();
            replaced = new TableWriter(database).Replace(Name, orders, new(Key));
        });
        return replaced!;
    }
}
