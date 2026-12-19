using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Changes;
using QMS.Core.Eta;
using QMS.Core.LeadTime;
using QMS.Core.Route;
using QMS.Core.Storage;

namespace QMS.Core.Demand;

/// <summary>What an MRP run wrote: the PO lines, the plan's exceptions (symptoms) and their causes, and the pegs.</summary>
public sealed record MrpRun(TableReplacement Orders, TableReplacement Exceptions, TableReplacement Causes, TableReplacement Pegs);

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
    /// (<see cref="Pegging"/>), and the customers' orders met late among the exceptions.
    /// </summary>
    /// <param name="cargo">Which goods may never fly (none if null).</param>
    public static MrpRun Update(
        ITableStore store, DateOnly asOf, MrpParams? settings = null, ForecastParams? forecastSettings = null, QMS.Core.Fcl.CargoRules? cargo = null)
    {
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
            IQueryable<SmartOrder> planned = SmartMrp.Of(data, asOf, settings, (forecastSettings ?? new()).HorizonWeeks);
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
            // An order short beyond its item's lead time is bought by a later order: only one wanted sooner is an exception.
            IQueryable<ItemPlace> shortItems = pegs.Where(p => p.DemandKind == Pegging.Order && p.SupplyKind == "")
                .Select(p => new ItemPlace(p.ITEMNUM, p.Warehouse)).Distinct().AsPolarsQueryable();
            Dictionary<(string, string), long?> leads = SmartMrp.PlannedLeads(shortItems, data.Routes).ToList().ToDictionary(l => (l.ITEMNUM, l.Warehouse), l => l.LeadDays);
            var (lateSymptoms, lateCauses) = Pegging.Exceptions(pegs, mrpSymptoms.Select(e => e.ExceptionId).ToHashSet(), leads, asOf);
            using DataFrame symptomRows = DataFrame.From<PlanException>([.. mrpSymptoms, .. overSymptoms, .. gapSymptoms, .. lateSymptoms]);
            using DataFrame causeRows = DataFrame.From<ExceptionCause>([.. causes.ToList(), .. overCauses, .. gapCauses, .. lateCauses]);
            TableReplacement ordered = store.Replace(Name, orders, new(Key));
            TableReplacement exceptions = store.Replace(PlanExceptions.Name, symptomRows, new(PlanExceptions.Key));
            TableReplacement why = store.Replace(PlanExceptions.Causes, causeRows, new(PlanExceptions.CauseKey));
            TableReplacement pegged = store.Replace(Pegging.Name, pegRows, new(Pegging.Key));
            replaced = new(ordered, exceptions, why, pegged);
        });
        return replaced!;
    }
}
