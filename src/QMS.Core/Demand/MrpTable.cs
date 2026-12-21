using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Changes;
using QMS.Core.Eta;
using QMS.Core.Fcl;
using QMS.Core.LeadTime;
using QMS.Core.Network;
using QMS.Core.Route;
using QMS.Core.Storage;

namespace QMS.Core.Demand;

/// <summary>What an MRP run wrote: the PO lines, the plan's exceptions (symptoms) and their causes, the demand netted, the pegs, the return to forecast, the orders proposed, the flights its rule stops, the items' volumes and the transfers between the warehouses.</summary>
public sealed record MrpRun(
    TableReplacement Orders, TableReplacement Exceptions, TableReplacement Causes, TableReplacement Netted, TableReplacement Pegs, TableReplacement Rtf,
    TableReplacement Proposed, TableReplacement Flights, TableReplacement Cargo, TableReplacement Transfers, TableReplacement Freight, TableReplacement OpenTransfers, TableReplacement Chains, TableReplacement Health);

/// <summary>SMART_MRP_ORDERS, the PO lines to place now (see <see cref="SmartMrp"/>): a snapshot, replaced on each run.</summary>
public static class MrpTable
{
    public const string Name = "SMART_MRP_ORDERS";

    /// <summary>The columns that identify a row: a PO line.</summary>
    public static readonly string[] Key = ["ITEMNUM", "Warehouse", "VendorCode", "TransportMode"];

    /// <summary>
    /// Plans the orders as of <paramref name="asOf"/>, by the classification in ITEM_DEMAND_TYPE, the forecast it gives,
    /// the safety stock in ITEM_SAFETY, the stock, the ETAs in PO_ETA_RECOMMENDATION and the lead-time tables, and puts
    /// them in place of the table's rows, created if it is not there; what cannot be bought, and what comes too late, as
    /// PLAN_EXCEPTIONS and their causes (<see cref="PlanExceptions"/>); the demand told apart by what
    /// the plan before committed, as DEMAND_NETTING (<see cref="Netting"/>); which supply meets which demand, as PEGGING
    /// (<see cref="Pegging"/>), and the customers' orders met late among the exceptions; what supply commits to the
    /// forecast week by week, as RETURN_TO_FORECAST (<see cref="ReturnToForecast"/>), and the forecast not returned in
    /// time among the exceptions.
    /// </summary>
    /// <param name="cargo">Which goods may never fly (none if null).</param>
    /// <param name="holding">What goods sent early cost to hold; null for the default.</param>
    /// <param name="freight">The planners' freight tariffs (those valid as of the day are taken, and kept with the plan: FREIGHT_TARIFFS).</param>
    public static MrpRun Update(
        ITableStore store, DateOnly asOf, MrpParams? settings = null, ForecastParams? forecastSettings = null, CargoRules? cargo = null,
        RtfParams? rtfSettings = null, NettingParams? netting = null, Fcl.Holding? holding = null, Freight.FreightBook? freight = null,
        IReadOnlyList<Decisions.LoadingAgreement>? agreed = null)
    {
        RtfParams rtf = rtfSettings ?? new();
        freight = freight?.On(asOf);
        int horizon = (forecastSettings ?? new()).HorizonWeeks;
        MrpRun? replaced = null;
        store.Step(() =>
        {
            using Sources source = new(store);
            IQueryable<DemandLine> lines = source.Lines();
            IQueryable<Replacement> replacements = source.Replacements();
            IQueryable<DemandClass> kinds = source.Table(DemandTypeTable.Name).AsQueryable<DemandClass>();
            // The forecast less what the known orders consumed, and the orders the stock's allocation does not hold.
            NetForecast net = PlannedForecast.Net(source, asOf, forecastSettings);
            MrpData data = new(
                lines, replacements, kinds, net.Planned, source.Table(SafetyTable.Name).AsQueryable<ItemSafety>(), source.Descriptions(), source.Orderings(),
                source.Stock(), source.Table(EtaTable.Name).AsQueryable<EtaRow>(), source.Routes(cargo ?? CargoRules.None), source.Goods(), cargo);
            // The warehouses others supply first: what they are to be sent is demand of those that send it.
            Transfers.Result sent = new([], []);
            if (source.Network.Count > 0)
            {
                Dictionary<(string ITEMNUM, string Warehouse), SupplyLane> laned = Transfers.Laned(source.Network, source.WarehouseItems());
                sent = Transfers.Of(source.Network, laned, data, net, asOf, settings, horizon, holding, freight, Transfers.Placed(source.Network, source.OpenLines().ToList()), agreed);
                net = net.With(sent.Lines) with { Placed = sent.Open ?? [] };
                data = data with { Classes = kinds.ToList().Where(k => !laned.ContainsKey((k.ITEMNUM, k.Warehouse))).AsPolarsQueryable(), Forecast = net.Planned };
            }
            using DataFrame bought = SmartMrp.Of(data, asOf, settings, horizon).ToDataFrame(), moved = DataFrame.From<SmartOrder>(sent.Orders);
            using DataFrame all = sent.Orders.Count == 0 ? bought.Clone() : DataFrame.Concat([bought, moved]);
            // What cannot be bought is not ordered: it is a plan exception.
            using DataFrame orders = all.AsQueryable<SmartOrder>().Where(o => o.Plan != SmartMrp.Unsourced).ToDataFrame();
            var (symptoms, causes) = PlanExceptions.Of(all.AsQueryable<SmartOrder>(), data, asOf);
            var (overSymptoms, overCauses) = ForecastConsumption.Exceptions(net);
            var (gapSymptoms, gapCauses) = ForecastConsumption.UnallocatedExceptions(net);
            List<PlanException> mrpSymptoms = symptoms.ToList();
            Netting.Result netted = Netting.Of(net, source.Commitments(), source.CustomerOrders(), lines, replacements, asOf, horizon);
            // Demand short or late beyond its item's lead time is bought by a later order: only that needed sooner is an exception,
            // and only that has a priority. The routes as MRP takes them: goods that never fly have no air route.
            IQueryable<ItemPlace> wanted = netted.Demand.Select(d => new ItemPlace(d.ITEMNUM, d.Warehouse)).Distinct().AsPolarsQueryable();
            using DataFrame leadRows = SmartMrp.PlannedLeads(wanted, SmartMrp.Masters(data)).ToDataFrame();
            Dictionary<(string, string), long?> leads = leadRows.AsQueryable<ItemLead>().ToList().ToDictionary(l => (l.ITEMNUM, l.Warehouse), l => l.LeadDays);
            // The Demand Priority module: the order lines' own priorities and their customers' types, ranked by the settings.
            List<OrderPriority> ranks = source.OrderPriorities().ToList();
            List<Preempted> preempted = [];
            using DataFrame byPriority = Pegging.ByPriority(
                net, data.Safeties, source.OnHand(), data.Etas, orders.AsQueryable<SmartOrder>(), lines, replacements, asOf, netted.Demand, leads, netting, ranks, preempted);
            // Each excess with its reason.
            using DataFrame pegRows = Pegging.WithExcessReasons(byPriority.AsQueryable<Peg>(), kinds).ToDataFrame();
            List<Peg> pegs = pegRows.AsQueryable<Peg>().ToList();
            HashSet<string> mrpIds = mrpSymptoms.Select(e => e.ExceptionId).ToHashSet();
            var (lateSymptoms, lateCauses) = Pegging.Exceptions(pegs, mrpIds, leads, asOf, preempted);
            var (waitingSymptoms, waitingCauses) = Pegging.TransferExceptions(pegs, mrpIds, leads, asOf);
            // Across the warehouses: what a transfer brings, and when; an order it brings late though it looked in time.
            List<PegLink> links = PegChain.Of(pegs, net.Placed, net.Transfers, source.Network, leads, asOf);
            var (chainSymptoms, chainCauses) = PegChain.Exceptions(links, lateSymptoms.Select(s => s.ExceptionId).ToHashSet());
            var (unreturnedSymptoms, unreturnedCauses) = ReturnToForecast.Exceptions(pegs, mrpIds, leads, asOf);
            // The safety stock not there by the end of the lead time, and why; a flight the rule stops is one of the reasons.
            using DataFrame stopped = Flights.Of(data, orders.AsQueryable<SmartOrder>(), asOf, settings, horizon);
            List<Pegging.Stopped> held = stopped.AsQueryable<BlockedFlight>().Select(f => new Pegging.Stopped(f.ITEMNUM, f.Warehouse, f.VendorCode, f.TransportMode, f.OrderQty, f.ArrivalDate)).ToList();
            var (safetySymptoms, safetyCauses) = Pegging.SafetyExceptions(pegs, new HashSet<string>([.. mrpIds, .. overSymptoms.Select(s => s.ExceptionId)]), leads, asOf, held);
            // Supply there or bought only: pegged again without the planned orders, and nothing left to later orders.
            using DataFrame rtfRows = rtf.Planned
                ? ReturnToForecast.Of(pegRows.AsQueryable<Peg>(), net, leadRows.AsQueryable<ItemLead>(), source.Costs(), asOf, horizon).ToDataFrame()
                : ReturnToForecast.Firm(net, data.Safeties, source.OnHand(), data.Etas, lines, replacements, source.Costs(), asOf, horizon, netted.Demand, leads, netting, ranks);
            using DataFrame nettedRows = DataFrame.From<NettedWeek>(netted.Weeks);
            using DataFrame symptomRows = DataFrame.From<PlanException>([.. mrpSymptoms, .. overSymptoms, .. gapSymptoms, .. lateSymptoms, .. waitingSymptoms, .. chainSymptoms, .. unreturnedSymptoms, .. safetySymptoms]);
            using DataFrame causeRows = DataFrame.From<ExceptionCause>([.. causes.ToList(), .. overCauses, .. gapCauses, .. lateCauses, .. waitingCauses, .. chainCauses, .. unreturnedCauses, .. safetyCauses]);
            TableReplacement ordered = store.Replace(Name, orders, new(Key));
            TableReplacement exceptions = store.Replace(PlanExceptions.Name, symptomRows, new(PlanExceptions.Key));
            TableReplacement why = store.Replace(PlanExceptions.Causes, causeRows, new(PlanExceptions.CauseKey));
            TableReplacement classed = store.Replace(Netting.Name, nettedRows, new(Netting.Key));
            TableReplacement pegged = store.Replace(Pegging.Name, pegRows, new(Pegging.Key));
            using DataFrame chainRows = DataFrame.From<PegLink>(links);
            TableReplacement chained = store.Replace(PegChain.Name, chainRows, new(PegChain.Key));
            TableReplacement returned = store.Replace(ReturnToForecast.Name, rtfRows, new(ReturnToForecast.Key));
            // As they are, until the consolidation, where it runs, puts its own in place of those by sea.
            using DataFrame proposals = ProposedOrders.FromMrp(
                orders.AsQueryable<SmartOrder>(), Array.Empty<ConsolidatedItem>().AsPolarsQueryable()).ToDataFrame();
            TableReplacement proposed = store.Replace(ProposedOrders.Name, proposals, new(ProposedOrders.Key));
            TableReplacement flights = store.Replace(Flights.Name, stopped, new(Flights.Key));
            using DataFrame volumes = Cargo.Volumes(source.Goods(), cargo ?? CargoRules.None, asOf).ToDataFrame();
            TableReplacement volume = store.Replace(Cargo.Name, volumes, new(Cargo.Key));
            using DataFrame transferRows = DataFrame.From<PlannedTransfer>(sent.Lines);
            TableReplacement transfers = store.Replace(Transfers.Name, transferRows, new(Transfers.Key));
            using DataFrame tariffRows = DataFrame.From<Freight.FreightTariffRow>(Freight.FreightUse.Rows(freight ?? Freight.FreightBook.Empty, asOf));
            TableReplacement tariffs = store.Replace(Freight.FreightUse.Name, tariffRows, new(Freight.FreightUse.Key));
            using DataFrame openRows = DataFrame.From<OpenTransfer>(sent.Open ?? []);
            TableReplacement opened = store.Replace(Transfers.OpenName, openRows, new(Transfers.OpenKey));
            // Each item's stock against the most it needs.
            using DataFrame healthRows = StockHealth.Of(
                pegRows.AsQueryable<Peg>(), data.Safeties, net.Planned,
                WeeklyDemand.Capped(WeeklyDemand.Of(lines, replacements, asOf), new SafetyParams().CapQuantile), source.Orderings(), source.Deliveries(),
                source.OpenLines(), asOf, horizon, settings).ToDataFrame();
            TableReplacement health = store.Replace(StockHealth.Name, healthRows, new(StockHealth.Key));
            replaced = new(ordered, exceptions, why, classed, pegged, returned, proposed, flights, volume, transfers, tariffs, opened, chained, health);
        });
        return replaced!;
    }
}
