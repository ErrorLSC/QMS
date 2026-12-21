using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.Fcl;
using QMS.Core.LeadTime;
using QMS.Core.Planning;

namespace QMS.Core.Storage;

/// <summary>A table the chain writes and the lake keeps, with the columns that identify a row.</summary>
public sealed record PlanTable(string Name, IReadOnlyList<string> Key);

/// <summary>
/// The tables the chain writes and the lake keeps (<see cref="PlanLake"/>), in the order the chain writes them. Logs
/// are not among them: the lake's snapshots are the history.
/// </summary>
public static class PlanTables
{
    public static readonly IReadOnlyList<PlanTable> All =
    [
        new(DemandTypeTable.Name, DemandTypeTable.Key),
        new(ForecastTable.Name, ForecastTable.Key),
        new(SafetyTable.Name, SafetyTable.Key),
        .. LeadTimeTables.Keys.Select(k => new PlanTable(k.Key, k.Value)),
        new(EtaTable.Name, EtaTable.Key),
        new(MrpTable.Name, MrpTable.Key),
        new(PlanExceptions.Name, PlanExceptions.Key),
        new(PlanExceptions.Causes, PlanExceptions.CauseKey),
        new(Netting.Name, Netting.Key),
        new(Network.Transfers.Name, Network.Transfers.Key),
        new(Network.Transfers.OpenName, Network.Transfers.OpenKey),
        new(PegChain.Name, PegChain.Key),
        new(StockHealth.Name, StockHealth.Key),
        new(Pegging.Name, Pegging.Key),
        new(ReturnToForecast.Name, ReturnToForecast.Key),
        new(Flights.Name, Flights.Key),
        new(Cargo.Name, Cargo.Key),
        new(Consolidation.Name, ConsolidationTable.Key),
        new(Consolidation.OpenName, ConsolidationTable.OpenKey),
        new(Loading.Lanes, Loading.LaneKey),
        new(ProposedOrders.Name, ProposedOrders.Key),
        new(PlanCalendar.Name, PlanCalendar.Key),
        new(InventoryPlan.Name, InventoryPlan.Key),
        new(DemandAlerts.Pulse, DemandAlerts.PulseKey),
        new(DemandAlerts.Name, DemandAlerts.Key),
        new(Runs.PlanParameters.Name, Runs.PlanParameters.Key),
        new(Freight.FreightUse.Name, Freight.FreightUse.Key),
    ];

    /// <summary>The logs the chain appends to, which the lake keeps whole, not by day.</summary>
    public static readonly IReadOnlyList<string> Logs = [DemandTypeTable.Log];

    /// <summary>The table of that name, or null where the lake does not keep it.</summary>
    public static PlanTable? Of(string name) => All.FirstOrDefault(t => t.Name == name);
}
