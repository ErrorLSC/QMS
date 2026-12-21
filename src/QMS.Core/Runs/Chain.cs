using QMS.Core.Changes;
using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.Fcl;
using QMS.Core.LeadTime;
using QMS.Core.Network;
using QMS.Core.Planning;
using QMS.Core.Storage;

namespace QMS.Core.Runs;

/// <summary>What a step wrote to a table: its rows (where it replaces the table), and those new, changed and removed.</summary>
public sealed record Written(string Table, long? Rows, long New, long Changed, long? Removed, string? Note = null);

/// <summary>A step of the chain: what it does, and the tables it writes as of a day.</summary>
public sealed record ChainStep(string Name, string Description, Func<ITableStore, DateOnly, QmsConfig, IEnumerable<Written>> Work);

/// <summary>How far a run is: step <paramref name="Number"/> of <paramref name="Of"/> begun, or done, with the tables it wrote, where it says how long it <paramref name="Took"/>.</summary>
public sealed record ChainProgress(int Number, int Of, string Step, TimeSpan? Took, IReadOnlyList<Written> Tables);

/// <summary>
/// The planning chain: its steps in order, each writing its tables. One for `qms run`, a scenario's run from the command
/// line and one from the planners' pages.
/// </summary>
public static class Chain
{
    public static readonly IReadOnlyList<ChainStep> Steps =
    [
        new("classify", "Classifies each item's weekly demand and how active it is (ITEM_DEMAND_TYPE, its changes logged).", (db, asOf, config) => Classify(db, asOf, config.ForecastParams.HorizonWeeks)),
        new("forecast", "Forecasts each item by the method of its demand type (ITEM_FORECAST).", (db, asOf, config) =>
        {
            var (added, changed) = ForecastTable.Update(db, asOf, config.ForecastParams);
            return [new Written(ForecastTable.Name, null, added, changed, null)];
        }),
        new("leadtime", "Measures lead times from the deliveries: transport, prepare, modes, preferences, behaviour, freight (six tables).", (db, asOf, _) =>
            LeadTimeTables.Update(db, asOf).Tables.Select(t => Replaced(t.Table, t.Replaced))),
        new("safety", "Sets each item's safety stock by its type and service level, over the lead time of the route it is planned by (ITEM_SAFETY).", (db, asOf, config) =>
        {
            var (added, changed) = SafetyTable.Update(db, asOf, config.SafetyParams, config.ForecastParams, config.CargoRules);
            return [new Written(SafetyTable.Name, null, added, changed, null)];
        }),
        new("eta", "Predicts when each open PO line arrives, by the lead times stored (PO_ETA_RECOMMENDATION).", (db, asOf, _) =>
            [Replaced(EtaTable.Name, EtaTable.Update(db, asOf))]),
        new("mrp", "SmartMRP: what to order, from whom, by sea or by air (SMART_MRP_ORDERS, one PO line a row); what cannot be bought or comes late, and why (PLAN_EXCEPTIONS, PLAN_EXCEPTION_CAUSES); the demand by what the plan before committed (DEMAND_NETTING); which supply meets which demand (PEGGING); what supply commits to the forecast, week by week (RETURN_TO_FORECAST); the orders proposed to the planners (PROPOSED_ORDERS); the flights of goods that never fly, for someone to approve (BLOCKED_FLIGHTS); what a piece of each item weighs and takes up (ITEM_CARGO); the freight tariffs it took (FREIGHT_TARIFFS).", (db, asOf, config) =>
        {
            MrpRun run = MrpTable.Update(db, asOf, config.MrpParams, config.ForecastParams, config.CargoRules, config.RtfParams, config.NettingParams, config.Holding?.ToHolding(),
                Core.Shipments.Calibration.Freight(Stores.Freight(config), Stores.Shipments(config), db, asOf), Stores.Agreed(config));
            return [Replaced(MrpTable.Name, run.Orders, "PO lines"), Replaced(PlanExceptions.Name, run.Exceptions, "symptoms"), Replaced(PlanExceptions.Causes, run.Causes, "their causes"),
                Replaced(Netting.Name, run.Netted, "item weeks"), Replaced(Pegging.Name, run.Pegs, "pegs"), Replaced(ReturnToForecast.Name, run.Rtf, "item weeks"),
                Replaced(ProposedOrders.Name, run.Proposed, "lines for the planners"), Replaced(Flights.Name, run.Flights, "flights only an approval can order"), Replaced(Cargo.Name, run.Cargo, "items' weights and volumes"),
                Replaced(Transfers.Name, run.Transfers, "lines from warehouse to warehouse"), Replaced(Freight.FreightUse.Name, run.Freight, "freight tariffs taken"),
                Replaced(Transfers.OpenName, run.OpenTransfers, "transfer orders not sent"), Replaced(PegChain.Name, run.Chains, "pegs across the warehouses"),
                Replaced(StockHealth.Name, run.Health, "items' stock against the most they need")];
        }),
        new("inventory", "The plan's calendar, and the ETAs coming in and the forecast going out over the planning horizon, by its buckets (PLAN_CALENDAR, INVENTORY_PLAN).", (db, asOf, config) =>
            Inventory(db, asOf, config)),
        new("alerts", "What was ordered week by week (DEMAND_PULSE); the items ordered far more or far less than in any four weeks of the year before, and whether order history is missing (DEMAND_ALERTS).", (db, asOf, config) =>
        {
            var (pulse, alerts) = DemandAlerts.Update(db, asOf, config.CargoRules);
            return [Replaced(DemandAlerts.Pulse, pulse, "weeks by warehouse and line"), Replaced(DemandAlerts.Name, alerts, "surges, drops, gaps in the data")];
        }),
    ];

    /// <summary>The names of the chain's steps, in the order they run.</summary>
    public static IReadOnlyList<string> Names => [.. Steps.Select(s => s.Name)];

    /// <summary>The whole chain of the settings, in order: consolidate after mrp where they have [consolidation].</summary>
    public static List<ChainStep> Of(QmsConfig file)
    {
        List<ChainStep> chain = [.. Steps];
        if (file.Consolidation != null) chain.Insert(chain.FindIndex(s => s.Name == "mrp") + 1, ConsolidateStep(file.ConsolidationSettings() with { Agreed = Stores.Agreed(file), Freight = Stores.Freight(file), Shipments = Stores.Shipments(file) }));
        return chain;
    }

    /// <summary>The consolidation as a step of `run`: by the settings file's [consolidation], after mrp.</summary>
    private static ChainStep ConsolidateStep(ConsolidationSettings settings) =>
        new("consolidate", "After mrp: the consolidated lines shipped by container or LCL (CONSOLIDATION_ORDERS), with the PO lines not shipped yet (CONSOLIDATION_OPEN_PO).", (db, asOf, config) =>
        {
            var (replaced, open, proposed, lanes, _) = ConsolidationTable.Update(db, asOf, settings);
            return [Replaced(Consolidation.Name, replaced, "PO lines over the horizon"), Replaced(Consolidation.OpenName, open, "PO lines not shipped yet"),
                Replaced(Loading.Lanes, lanes, "vendors' sea charges"), Replaced(ProposedOrders.Name, proposed, "lines for the planners, those replaced with them")];
        });

    private static IEnumerable<Written> Classify(ITableStore db, DateOnly asOf, int horizonWeeks)
    {
        using TableDelta delta = DemandTypeTable.Update(db, asOf, DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified), horizonWeeks: horizonWeeks);
        return [new Written(DemandTypeTable.Name, null, delta.New.Height, delta.Changed.Height, null, $"{delta.Log.Height:N0} changes logged")];
    }

    private static IEnumerable<Written> Inventory(ITableStore db, DateOnly asOf, QmsConfig config)
    {
        InventoryPlanRun run = InventoryPlan.Update(db, asOf, config.ForecastParams, config.CalendarSettings);
        string beyond = run.EtasBeyond == 0 ? "" : $"{run.EtasBeyond:N0} ETAs after the horizon ({run.HorizonEnd:yyyy-MM-dd}, the last {run.LastEta:yyyy-MM-dd}) left out";
        return [Replaced(PlanCalendar.Name, run.Calendar, $"days, partial weeks from {config.CalendarSettings.WeekStart}"), Replaced(InventoryPlan.Name, run.Plan, beyond)];
    }

    public static Written Replaced(string table, TableReplacement replaced, string? rows = null) =>
        new(table, replaced.Rows, replaced.New, replaced.Changed, replaced.Removed, rows);

    /// <summary>Runs <paramref name="steps"/> on the store as of its day and keeps the parameters they took (<see cref="PlanParameters"/>), telling <paramref name="told"/> as each begins and is done.</summary>
    public static List<Written> Run(IReadOnlyList<ChainStep> steps, LakeStore store, QmsConfig file, Action<ChainProgress>? told = null)
    {
        List<Written> written = [];
        foreach (var (step, i) in steps.Select((s, i) => (s, i + 1)))
        {
            told?.Invoke(new(i, steps.Count, step.Name, null, []));
            var started = System.Diagnostics.Stopwatch.StartNew();
            List<Written> rows = [.. step.Work(store, store.AsOf, file)];
            written.AddRange(rows);
            told?.Invoke(new(i, steps.Count, step.Name, started.Elapsed, rows));
        }
        PlanParameters.Record(store, [.. steps.Select(s => s.Name)], file);
        return written;
    }
}
