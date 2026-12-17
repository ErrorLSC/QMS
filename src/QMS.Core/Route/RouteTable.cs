using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Changes;
using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.LeadTime;
using QMS.Core.Storage;

namespace QMS.Core.Route;

/// <summary>ROUTE_RECOMMENDATION, the routes of the orders MRP recommends: a snapshot, replaced on each run.</summary>
public static class RouteTable
{
    public const string Name = "ROUTE_RECOMMENDATION";

    private const string Create = $"""
        CREATE TABLE IF NOT EXISTS {Name} (
            ITEMNUM VARCHAR NOT NULL, Warehouse VARCHAR NOT NULL, Rank BIGINT NOT NULL, VendorCode VARCHAR NOT NULL, TransportMode VARCHAR NOT NULL,
            Quantity BIGINT NOT NULL, Plan VARCHAR, PlannedQty BIGINT NOT NULL, PrepareDays BIGINT NOT NULL, PrepareSource VARCHAR NOT NULL, TransportDays BIGINT NOT NULL, LeadDays BIGINT NOT NULL,
            ArrivalDate DATE NOT NULL, NeedDate DATE, InTime VARCHAR NOT NULL, Freight DOUBLE, CalcDate DATE NOT NULL,
            PRIMARY KEY (ITEMNUM, Warehouse, VendorCode, TransportMode))
        """;

    /// <summary>
    /// Ranks the routes of the orders of <paramref name="algorithm"/> in MRP_ORDERS as of <paramref name="asOf"/>, by the
    /// movements in VIRTUAL_STOCK_TRANSACTION and the lead-time tables, and puts them in place of the table's rows. The
    /// table is created if it is not there.
    /// </summary>
    public static TableReplacement Update(DuckDbAdbc database, DateOnly asOf, string algorithm = Mrp.Static)
    {
        TableReplacement? replaced = null;
        database.InTransaction(() =>
        {
            database.Execute(Create);
            using DataFrame orders = database.Query($"SELECT * FROM {MrpTable.Name} WHERE Algorithm = '{algorithm.Replace("'", "''")}'");
            using DataFrame movements = database.Query($"SELECT * FROM {VirtualTransactions.Name}");
            using DataFrame preferences = database.Query($"SELECT * FROM {LeadTimeTables.Preferences}"), prepare = database.Query($"SELECT * FROM {LeadTimeTables.Prepare}");
            using DataFrame items = database.Query("SELECT ITEMNUM, IVEND, NETWEIGHT_KG FROM IIM"), transport = database.Query($"SELECT * FROM {LeadTimeTables.Transport}");
            using DataFrame vendors = database.Query("SELECT VendorCode, TransportMode, TransportLeadTimeDays FROM VENDOR_MASTER WHERE IS_ACTIVE = 'Y'");
            using DataFrame warehouseItems = database.Query("SELECT ITEMNUM, Warehouse, WLEAD, WSAFE FROM IWI");
            RouteData data = new(
                orders.AsQueryable<MrpOrder>(), movements.AsQueryable<VirtualTransaction>(), preferences.AsQueryable<TransportPreference>(),
                items.AsQueryable<ItemWeight>(), transport.AsQueryable<TransportStats>(), vendors.AsQueryable<VendorLeadTime>(),
                prepare.AsQueryable<PrepareStats>(), warehouseItems.AsQueryable<WarehouseItem>());
            using DataFrame routes = Routes.Of(data, asOf).ToDataFrame();
            replaced = new TableWriter(database).Replace(Name, routes, new(["ITEMNUM", "Warehouse", "VendorCode", "TransportMode"]));
        });
        return replaced!;
    }
}
