using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.LeadTime;
using QMS.Core.Route;
using QMS.Core.Storage;

namespace QMS.Cli;

/// <summary>What the backtest, the explanation and the simulation read from the database, kept until disposed.</summary>
internal sealed class Inputs : IDisposable
{
    private readonly OpenStore _store;
    private readonly Sources _sources;

    /// <summary>The tables of <paramref name="path"/>, or of the lake by <paramref name="config"/> (./qms.toml if none).</summary>
    public Inputs(FileInfo path, QmsConfig? config = null)
    {
        _store = Stores.Reading(path, config ?? QmsConfig.Find(null));
        _sources = new Sources(_store.Store);
        Data = new BacktestData(_sources.Lines(), _sources.Replacements(), _sources.ItemMasters(), _sources.Costs(), _sources.WarehouseItems());
    }

    /// <summary>The orders and the master data.</summary>
    public BacktestData Data { get; }

    /// <summary>The routes' master data and the items' ordering rules, for the simulation.</summary>
    public (RouteMasters Masters, IQueryable<WarehouseOrdering> Orderings) Routes() => (_sources.Routes(), _sources.Orderings());

    /// <summary>The items' goods, for their weight and volume as freight.</summary>
    public IQueryable<QMS.Core.Fcl.ItemGoods> Goods() => _sources.Goods();

    /// <summary>The vendors' codes under their groups' global codes.</summary>
    public IQueryable<VendorGlobalCode> VendorCodes() => _sources.VendorCodes();

    /// <summary>Each vendor's freight fits as of <paramref name="asOf"/>, every warehouse taken as one port.</summary>
    public IQueryable<FreightFit> PortFreight(DateOnly asOf) => FreightCharges.Of(_sources.Invoices(port: true), _sources.Rates(), _sources.VendorCodes(), asOf);

    public void Dispose()
    {
        _sources.Dispose();
        _store.Dispose();
    }
}
