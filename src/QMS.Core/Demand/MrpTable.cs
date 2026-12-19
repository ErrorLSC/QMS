using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Changes;
using QMS.Core.Eta;
using QMS.Core.LeadTime;
using QMS.Core.Route;
using QMS.Core.Storage;

namespace QMS.Core.Demand;

/// <summary>What an MRP run wrote: the PO lines, the plan's exceptions (symptoms) and their causes, the pegs and the return to forecast.</summary>
public sealed record MrpRun(TableReplacement Orders, TableReplacement Exceptions, TableReplacement Causes, TableReplacement Pegs, TableReplacement Rtf);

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
    /// PLAN_EXCEPTIONS and their causes (<see cref="PlanExceptions"/>); which supply meets which demand, as PEGGING
    /// (<see cref="Pegging"/>), and the customers' orders met late among the exceptions; what supply commits to the
    /// forecast week by week, as RETURN_TO_FORECAST (<see cref="ReturnToForecast"/>), and the forecast not returned in
    /// time among the exceptions.
    /// </summary>
    /// <param name="cargo">Which goods may never fly (none if null).</param>
    public static MrpRun Update(
        ITableStore store, DateOnly asOf, MrpParams? settings = null, ForecastParams? forecastSettings = null, QMS.Core.Fcl.CargoRules? cargo = null,
        RtfParams? rtfSettings = null)
    {
        RtfParams rtf = rtfSettings ?? new();
        int horizon = (forecastSettings ?? new()).HorizonWeeks;
        MrpRun? replaced = null;
        store.Step(() =>
        {
            using Sources source = new(store);
            IQueryable<DemandLine> lines = source.Lines();
            IQueryable<Replacement> replacements = source.Replacements();
            IQueryable<DemandClass> kinds = source.Table(DemandTypeTable.Name).AsQueryable<DemandClass>();
            // The forecast less what the known orders consumed, and the orders the stock's allocation does not hold.
            NetForecast net = ForecastConsumption.Of(
                source.Orders(), lines, replacements,
                DemandForecast.Weeks(lines, replacements, kinds.Select(c => new DemandKind(c.ITEMNUM, c.Warehouse, c.DemandType, c.ActivityLevel)), asOf, forecastSettings),
                asOf, forecastSettings, source.OnHand());
            IQueryable<ForecastWeek> forecast = net.Planned;
            MrpData data = new(
                lines, replacements, kinds, forecast, source.Table(SafetyTable.Name).AsQueryable<ItemSafety>(), source.Descriptions(), source.Orderings(),
                source.Stock(), source.Table(EtaTable.Name).AsQueryable<EtaRow>(), source.Routes(), source.Goods(), cargo);
            IQueryable<SmartOrder> planned = SmartMrp.Of(data, asOf, settings, horizon);
            using DataFrame all = planned.ToDataFrame();
            // What cannot be bought is not ordered: it is a plan exception.
            using DataFrame orders = all.AsQueryable<SmartOrder>().Where(o => o.Plan != SmartMrp.Unsourced).ToDataFrame();
            var (symptoms, causes) = PlanExceptions.Of(all.AsQueryable<SmartOrder>(), data, asOf);
            var (overSymptoms, overCauses) = ForecastConsumption.Exceptions(net);
            var (gapSymptoms, gapCauses) = ForecastConsumption.UnallocatedExceptions(net);
            List<PlanException> mrpSymptoms = symptoms.ToList();
            using DataFrame pegRows = Pegging.Of(
                net, data.Safeties, source.OnHand(), data.Etas, orders.AsQueryable<SmartOrder>(), lines, replacements, asOf).ToDataFrame();
            List<Peg> pegs = pegRows.AsQueryable<Peg>().ToList();
            // Demand short or late beyond its item's lead time is bought by a later order: only that needed sooner is an exception.
            IQueryable<ItemPlace> missedItems = pegs
                .Where(p => (p.DemandKind == Pegging.Order || p.DemandKind == Pegging.Forecast) && (p.SupplyKind == "" || p.DaysLate > 0))
                .Select(p => new ItemPlace(p.ITEMNUM, p.Warehouse)).Distinct().AsPolarsQueryable();
            using DataFrame leadRows = SmartMrp.PlannedLeads(missedItems, data.Routes).ToDataFrame();
            Dictionary<(string, string), long?> leads = leadRows.AsQueryable<ItemLead>().ToList().ToDictionary(l => (l.ITEMNUM, l.Warehouse), l => l.LeadDays);
            HashSet<string> mrpIds = mrpSymptoms.Select(e => e.ExceptionId).ToHashSet();
            var (lateSymptoms, lateCauses) = Pegging.Exceptions(pegs, mrpIds, leads, asOf);
            var (unreturnedSymptoms, unreturnedCauses) = ReturnToForecast.Exceptions(pegs, mrpIds, leads, asOf);
            // Supply there or bought only: pegged again without the planned orders, and nothing left to later orders.
            using DataFrame rtfRows = rtf.Planned
                ? ReturnToForecast.Of(pegRows.AsQueryable<Peg>(), net, leadRows.AsQueryable<ItemLead>(), source.Costs(), asOf, horizon).ToDataFrame()
                : RtfFirm(net, data, source, lines, replacements, asOf, horizon);
            using DataFrame symptomRows = DataFrame.From<PlanException>([.. mrpSymptoms, .. overSymptoms, .. gapSymptoms, .. lateSymptoms, .. unreturnedSymptoms]);
            using DataFrame causeRows = DataFrame.From<ExceptionCause>([.. causes.ToList(), .. overCauses, .. gapCauses, .. lateCauses, .. unreturnedCauses]);
            TableReplacement ordered = store.Replace(Name, orders, new(Key));
            TableReplacement exceptions = store.Replace(PlanExceptions.Name, symptomRows, new(PlanExceptions.Key));
            TableReplacement why = store.Replace(PlanExceptions.Causes, causeRows, new(PlanExceptions.CauseKey));
            TableReplacement pegged = store.Replace(Pegging.Name, pegRows, new(Pegging.Key));
            TableReplacement returned = store.Replace(ReturnToForecast.Name, rtfRows, new(ReturnToForecast.Key));
            replaced = new(ordered, exceptions, why, pegged, returned);
        });
        return replaced!;
    }

    /// <summary>The return to forecast of the supply there or bought only: on hand and the open PO lines, pegged without the planned orders.</summary>
    private static DataFrame RtfFirm(
        NetForecast net, MrpData data, Sources source, IQueryable<DemandLine> lines, IQueryable<Replacement> replacements, DateOnly asOf, int horizon)
    {
        using DataFrame firm = Pegging.Of(
            net, data.Safeties, source.OnHand(), data.Etas, Array.Empty<SmartOrder>().AsPolarsQueryable(), lines, replacements, asOf).ToDataFrame();
        return ReturnToForecast.Of(firm.AsQueryable<Peg>(), net, Array.Empty<ItemLead>().AsPolarsQueryable(), source.Costs(), asOf, horizon).ToDataFrame();
    }
}
