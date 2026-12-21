using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.Fcl;
using QMS.Core.LeadTime;
using QMS.Core.Planning;
using Polars.CSharp;
using Pl = Polars.CSharp.Polars;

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

    /// <summary>The places a quantity is kept to: a thousandth of a piece, a gram, a millilitre.</summary>
    public const int QuantityDecimals = 3;

    /// <summary>
    /// The columns of quantities, of goods and of what they weigh and take up, each table's: kept to
    /// <see cref="QuantityDecimals"/> places, so that sums the engine makes in parallel, which differ in their last bits
    /// from run to run, leave every run the same plan. Money, days, rates, deviations, shares and what one piece weighs are
    /// kept as computed.
    /// </summary>
    public static readonly IReadOnlyDictionary<string, string[]> Quantities = new Dictionary<string, string[]>
    {
        [ForecastTable.Name] = ["Forecast_monthly", "Statistic_monthly"],
        [SafetyTable.Name] = ["DynamicSafetyStock", "FinalSafetyStock", "FloorSafetyStock"],
        [LeadTimeTables.Behaviors] = ["TypicalSingleBatchQty", "MaxSingleBatchQty"],
        [LeadTimeTables.Profiles] = ["BatchTriggerQty", "PredictedBatchQty"],
        [EtaTable.Name] = ["InTransitQty"],
        [MrpTable.Name] = ["SafetyStock", "Forecast_within_LT", "NetRequirement"],
        [PlanExceptions.Name] = ["ShortQty"],
        [Netting.Name] = ["Forecast", "Orders", "NetForecast", "PreviousRtf", "ComOrder", "NewOrder", "UnfOrder", "ComFcst", "NewFcst"],
        [Network.Transfers.Name] = ["Kg", "Litres", "WeekKg", "WeekLitres", "TrucksKg", "TrucksLitres"],
        [Network.Transfers.OpenName] = ["Quantity", "Kg", "Litres", "WeekKg"],
        [PegChain.Name] = ["Quantity"],
        [StockHealth.Name] = ["OnHand", "OnOrder", "SafetyStock", "MinLot", "CycleQty", "MaxStock", "OverStock", "MeasuredMaxStock", "MeasuredOverStock"],
        [Pegging.Name] = ["Quantity"],
        [ReturnToForecast.Name] = ["Forecast", "Orders", "NetForecast", "Demand", "OnHand", "PoLine", "Planned", "Future", "Late", "Short", "Rtf", "Gap"],
        [Flights.Name] = ["SafetyStock", "Forecast_within_LT"],
        [Consolidation.Name] = ["Kg", "Litres", "WeekKg"],
        [Consolidation.OpenName] = ["Quantity", "Kg", "Litres", "WeekKg"],
        [ProposedOrders.Name] = ["SafetyStock", "Forecast_within_LT", "NetRequirement", "SailingKg", "ContainerFromKg"],
        [InventoryPlan.Name] = ["QtyChange"],
        [DemandAlerts.Pulse] = ["Pieces"],
        [DemandAlerts.Name] = ["Recent", "Usual", "Most", "Least", "LargestLine", "Available", "OnOrder"],
    };

    /// <summary>
    /// The rows as the lake keeps them: the table's quantities (<see cref="Quantities"/>) to <see cref="QuantityDecimals"/>
    /// places, a negative zero made zero; the rows themselves where it has none. A new frame either way, for the caller to dispose.
    /// </summary>
    public static DataFrame Rounded(string table, DataFrame rows)
    {
        if (!Quantities.TryGetValue(table, out string[]? columns)) return rows.Clone();
        string[] present = [.. columns.Where(rows.Columns.Contains)];
        if (present.Length == 0) return rows.Clone();
        // A zero kept as such: -0.0 rounded is still negative, and a sum's last bits make it -0.0 in one run and 0.0 in the next.
        return rows.WithColumns([.. present.Select(c => Pl.When(Pl.Col(c).Round(QuantityDecimals) == 0).Then(Pl.Lit(0.0)).Otherwise(Pl.Col(c).Round(QuantityDecimals)).Alias(c))]);
    }

    /// <summary>The table of that name, or null where the lake does not keep it.</summary>
    public static PlanTable? Of(string name) => All.FirstOrDefault(t => t.Name == name);
}
