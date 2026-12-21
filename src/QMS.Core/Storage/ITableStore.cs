using Polars.CSharp;
using QMS.Core.Changes;
using QMS.Core.Scenarios;

namespace QMS.Core.Storage;

/// <summary>What <see cref="ITableStore.Replace"/> did: the rows written, and of them those new and changed; the rows gone.</summary>
public sealed record TableReplacement(long Rows, long New, long Changed, long Removed);

/// <summary>
/// Where the chain reads its tables and writes its own, by name: the raw tables of the warehouse and the tables the
/// steps compute. No SQL crosses it: a read is a table and its columns, a write puts rows in place of a table's, merges
/// them, or overwrites it. One step's writes are kept whole or not at all (<see cref="Step"/>).
/// </summary>
public interface ITableStore
{
    /// <summary>A table's rows: every column, or those named, in that order.</summary>
    DataFrame Read(string table, params string[] columns);

    /// <summary>The columns a table has: for a column the ERP may or may not send (<see cref="Storage.Sources.OrderPriorities"/>). By default by reading it.</summary>
    IReadOnlyList<string> ColumnsOf(string table)
    {
        using DataFrame rows = Read(table);
        return [.. rows.Columns];
    }

    /// <summary>Runs one step: what it writes is kept when it returns, and nothing when it throws. Steps do not nest: a step within one is part of it.</summary>
    void Step(Action work);

    /// <summary>Puts <paramref name="rows"/> in place of the table's: a snapshot, the same whatever it held. Counts the difference by <paramref name="rules"/>.</summary>
    TableReplacement Replace(string table, DataFrame rows, DeltaRules rules);

    /// <summary>
    /// Merges <paramref name="incoming"/> into the table: rows new by the key inserted, rows that differ updated, none
    /// deleted; the changes of monitored columns go to <paramref name="logTable"/>.
    /// </summary>
    /// <param name="changedAt">See <see cref="TableDelta.Between"/>.</param>
    TableDelta Update(string table, DataFrame incoming, DeltaRules rules, DateTime changedAt, string changeReason, string? logTable = null);

    /// <summary>Puts <paramref name="rows"/> in place of the table's, counting nothing: for a merge computed before.</summary>
    void Overwrite(string table, DataFrame rows);

    /// <summary>
    /// The cells a run takes before what it measures and what the master data say (the first of the three tiers: manual,
    /// measured, static): a scenario's (<see cref="Overlays.Overriding"/>). None in production: the master data are the ERP's.
    /// </summary>
    IReadOnlyList<ScenarioOverlay> Overrides => [];

    /// <summary>The freight tariffs valid on the run's day, the lanes' transit days of which come before the measured; none by default.</summary>
    Freight.FreightBook Tariffs => Core.Freight.FreightBook.Empty;

    /// <summary>
    /// A table of the chain as the plan before this one was published: the newest day before the as-of, never the as-of's
    /// own, so that a day planned again nets against the same plan. Null where there is none.
    /// </summary>
    DataFrame? Previous(string table) => null;

    /// <summary>The table as last published at or before the run's day, that day's own plan too if it was published already; null where there is none.</summary>
    DataFrame? Published(string table) => null;

    /// <summary>The planners' forecasts in place of the statistical one, those that count first (<see cref="Demand.ForecastAdjustments"/>); none by default.</summary>
    IReadOnlyList<Demand.ForecastAdjustment> ForecastAdjustments => [];

    /// <summary>The route priorities a run ranks routes by (<see cref="Route.RoutePriorities"/>): fed in and kept by the planners; none by default.</summary>
    IReadOnlyList<Route.RoutePriority> Priorities => [];

    /// <summary>The lanes goods are transferred by between the warehouses (SUPPLY_LANE), those in use; none where the ERP has none.</summary>
    IReadOnlyList<Network.SupplyLane> Network => [];

    /// <summary>The customers whose orders are no demand (CUSTOMER_MASTER.IS_DEMAND); none where the ERP says nothing of it.</summary>
    IReadOnlyList<Network.Customer> Internal => [];

    /// <summary>The day an order line's demand counts on ([forecast] demand_date): the day wanted by default.</summary>
    Demand.DemandDate DemandDate => Demand.DemandDate.Requested;
}
