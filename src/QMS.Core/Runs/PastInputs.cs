using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.LeadTime;
using QMS.Core.Route;
using QMS.Core.Storage;

namespace QMS.Core.Runs;

/// <summary>What the backtest, the explanation and the simulation read from the lake, kept until disposed.</summary>
public sealed class PastInputs : IDisposable
{
    private readonly Sources _sources;

    private readonly Dictionary<DateOnly, Polars.CSharp.DataFrame> _leads = [];

    /// <summary>The tables of the lake <paramref name="config"/> names.</summary>
    /// <param name="iwiLeads">Plan by IWI's lead times as they were at each cut (as before routes had lead times), not the routes'.</param>
    /// <param name="demandDate">The day the history counts demand on; else the settings' ([forecast] demand_date).</param>
    public PastInputs(QmsConfig config, bool iwiLeads = false, DemandDate? demandDate = null)
    {
        _sources = new Sources(Stores.Reading(config));
        CargoRules cargo = config.CargoRules;
        IQueryable<ItemPlace> places = _sources.WarehouseItems().Select(w => new ItemPlace(w.ITEMNUM, w.Warehouse));
        // Each cut's routes from the deliveries up to it, the goods that never fly kept off the air.
        // Each cut's computed once and kept: the backtest asks for a cut's again for every mix.
        Func<DateOnly, IQueryable<ItemLead>>? leads = iwiLeads ? null : cut =>
        {
            if (!_leads.TryGetValue(cut, out Polars.CSharp.DataFrame? kept))
            {
                RouteMasters masters = LeadTimeTables.MastersAt(_sources, cut, cargo);
                if (cargo != CargoRules.None) masters = masters with { NeverFly = Cargo.NeverFly(_sources.Goods(), cargo) };
                _leads[cut] = kept = SmartMrp.PlannedLeads(places, masters).ToDataFrame();
            }
            return kept.AsQueryable<ItemLead>();
        };
        DemandDate = demandDate ?? config.DemandDate;
        Data = new BacktestData(
            _sources.Lines(DemandDate), _sources.Replacements(), _sources.ItemMasters(), _sources.Costs(), _sources.WarehouseItems(), _sources.LeadTimeChanges(), leads,
            _sources.CustomerOrders()); // not an internal customer's: the branches' orders are planned as transfers, never forecast
    }

    /// <summary>The day the history counts demand on.</summary>
    public DemandDate DemandDate { get; }

    /// <summary>The orders and the master data.</summary>
    public BacktestData Data { get; }

    /// <summary>The routes' master data and the items' ordering rules, for the simulation.</summary>
    public (RouteMasters Masters, IQueryable<WarehouseOrdering> Orderings) Routes(CargoRules cargo) => (_sources.Routes(cargo), _sources.Orderings());

    /// <summary>The items' goods, for their weight and volume as freight.</summary>
    public IQueryable<ItemGoods> Goods() => _sources.Goods();

    /// <summary>The vendors' codes under their groups' global codes.</summary>
    public IQueryable<VendorGlobalCode> VendorCodes() => _sources.VendorCodes();

    /// <summary>Each vendor's freight fits as of <paramref name="asOf"/>, every warehouse taken as one port.</summary>
    public IQueryable<FreightFit> PortFreight(DateOnly asOf) => FreightCharges.Of(_sources.Invoices(port: true), _sources.Rates(), _sources.VendorCodes(), asOf);

    public void Dispose()
    {
        foreach (Polars.CSharp.DataFrame kept in _leads.Values) kept.Dispose();
        _sources.Dispose();
    }
}
