using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.LeadTime;
using QMS.Core.Route;
using QMS.Core.Storage;

namespace QMS.Cli;

/// <summary>What the backtest, the explanation and the simulation read from the database, kept until disposed.</summary>
internal sealed class Inputs : IDisposable
{
    private readonly List<DataFrame> _frames = [];
    private readonly DuckDbAdbc _database;

    public Inputs(FileInfo path)
    {
        _database = new DuckDbAdbc(path.FullName);
        Data = new BacktestData(
            Read(DemandHistory.Lines).AsQueryable<DemandLine>(),
            Read("SELECT ITEMNUM_PARENT, ITEMNUM_CHILD, TYPE, USING_EXISTING FROM DPS").AsQueryable<Replacement>(),
            Read("SELECT ITEMNUM, RPFLAG FROM IIM").AsQueryable<ItemMaster>(),
            Read("SELECT ITEMNUM, ISCST FROM IIM").AsQueryable<ItemCost>(),
            Read("SELECT ITEMNUM, Warehouse, WLEAD, WSAFE FROM IWI").AsQueryable<WarehouseItem>());
    }

    /// <summary>The orders and the master data.</summary>
    public BacktestData Data { get; }

    /// <summary>The routes' master data and the items' ordering rules, for the simulation.</summary>
    public (RouteMasters Masters, IQueryable<WarehouseOrdering> Orderings) Routes() =>
        (new RouteMasters(
            Read($"SELECT * FROM {LeadTimeTables.Preferences}").AsQueryable<TransportPreference>(),
            Read("SELECT ITEMNUM, IVEND, NETWEIGHT_KG FROM IIM").AsQueryable<ItemWeight>(),
            Read($"SELECT * FROM {LeadTimeTables.Transport}").AsQueryable<TransportStats>(),
            Read("SELECT VendorCode, TransportMode, TransportLeadTimeDays FROM VENDOR_MASTER WHERE IS_ACTIVE = 'Y'").AsQueryable<VendorLeadTime>(),
            Read($"SELECT * FROM {LeadTimeTables.Prepare}").AsQueryable<PrepareStats>(),
            Data.WarehouseItems),
         Read("SELECT ITEMNUM, Warehouse, WLEAD, WSAFE, MOQ, WLOTS FROM IWI").AsQueryable<WarehouseOrdering>());

    /// <summary>The items' goods, for their weight and volume as freight.</summary>
    public IQueryable<QMS.Core.Fcl.ItemGoods> Goods() =>
        Read("SELECT ITEMNUM, CXPPLC, PGC, IDESC, NETWEIGHT_KG, ISCST FROM IIM").AsQueryable<QMS.Core.Fcl.ItemGoods>();

    /// <summary>The vendors' codes under their groups' global codes.</summary>
    public IQueryable<VendorGlobalCode> VendorCodes() => Read("SELECT DISTINCT VendorCode, GlobalCode FROM VENDOR_MASTER").AsQueryable<VendorGlobalCode>();

    /// <summary>Each vendor's freight fits as of <paramref name="asOf"/>, every warehouse taken as one port.</summary>
    public IQueryable<FreightFit> PortFreight(DateOnly asOf) =>
        FreightCharges.Of(
            Read($"SELECT * REPLACE ('{QMS.Core.Fcl.FclSimulation.Port}' AS Warehouse) FROM PO_FREIGHT_CHARGE WHERE Warehouse IS NOT NULL").AsQueryable<FreightInvoice>(),
            Read("SELECT * FROM MULTICURRENCY").AsQueryable<CurrencyRate>(),
            Read("SELECT DISTINCT VendorCode, GlobalCode FROM VENDOR_MASTER").AsQueryable<VendorGlobalCode>(), asOf);

    private DataFrame Read(string sql)
    {
        DataFrame frame = _database.Query(sql);
        _frames.Add(frame);
        return frame;
    }

    public void Dispose()
    {
        foreach (DataFrame frame in _frames) frame.Dispose();
        _database.Dispose();
    }
}
