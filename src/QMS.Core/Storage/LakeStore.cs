using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Changes;
using QMS.Core.Decisions;
using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.Fcl;
using QMS.Core.LeadTime;
using QMS.Core.Network;
using QMS.Core.Planning;
using QMS.Core.Route;
using QMS.Core.Scenarios;
using static Polars.CSharp.Polars;

namespace QMS.Core.Storage;

/// <summary>
/// The chain's tables in the lake (<see cref="PlanLake"/>), the warehouse's raw tables read from <paramref name="warehouse"/>:
/// a run as of <paramref name="asOf"/> reads each table as it was on the newest day kept at or before it, and writes its
/// day, all to the draft. The draft is published as a whole at the end of the run (or reviewed first), so a run that
/// fails leaves what is published as it was.
/// </summary>
/// <remarks>
/// A table is read from the draft where there is one, else from what is published; a log (<see cref="PlanTables.Logs"/>)
/// whole, in no particular order (its rows are dated). A merge (<see cref="Update"/>) updates the rows of that day in place and puts the new ones after them, as a
/// database's UPDATE and INSERT leave them; a replacement and an overwrite put their rows in its place. The tables the
/// chain adds to the warehouse's are made by their rows' types the first time; the others must have been seeded
/// (<see cref="PlanLake.Seed"/>). Steps are not transactions here: the draft is.
/// <para>
/// A run may write another <paramref name="branch"/> than the draft (a scenario's): it then reads that branch where a
/// table has it, else what is published (never the draft), and is never published.
/// </para>
/// </remarks>
public sealed class LakeStore(PlanLake lake, ITableStore warehouse, DateOnly asOf, string branch = PlanLake.Draft) : ITableStore
{
    /// <summary>The columns of the tables the chain writes, for a lake that has none yet: a warehouse may bring the older ones, or not.</summary>
    private static readonly IReadOnlyDictionary<string, Func<DataFrame>> Added = new Dictionary<string, Func<DataFrame>>
    {
        [DemandTypeTable.Name] = () => DataFrame.From<DemandClass>([]),
        [ForecastTable.Name] = () => DataFrame.From<ItemForecast>([]),
        [SafetyTable.Name] = () => DataFrame.From<ItemSafety>([]),
        [LeadTimeTables.Transport] = () => DataFrame.From<TransportStats>([]),
        [LeadTimeTables.Prepare] = () => DataFrame.From<PrepareStats>([]),
        [LeadTimeTables.Preferences] = () => DataFrame.From<TransportPreference>([]),
        [LeadTimeTables.Behaviors] = () => DataFrame.From<DeliveryBehavior>([]),
        [LeadTimeTables.Profiles] = () => DataFrame.From<BatchProfile>([]),
        [LeadTimeTables.Smart] = () => DataFrame.From<SmartLeadTime>([]),
        [EtaTable.Name] = () => DataFrame.From<EtaRow>([]),
        [MrpTable.Name] = () => DataFrame.From<SmartOrder>([]),
        [PlanExceptions.Name] = () => DataFrame.From<PlanException>([]),
        [PlanExceptions.Causes] = () => DataFrame.From<ExceptionCause>([]),
        [Transfers.Name] = () => DataFrame.From<PlannedTransfer>([]),
        [Transfers.OpenName] = () => DataFrame.From<OpenTransfer>([]),
        [PegChain.Name] = () => DataFrame.From<PegLink>([]),
        [StockHealth.Name] = () => DataFrame.From<StockLevel>([]),
        [Pegging.Name] = () => DataFrame.From<Peg>([]),
        [Netting.Name] = () => DataFrame.From<NettedWeek>([]),
        [ReturnToForecast.Name] = () => DataFrame.From<RtfWeek>([]),
        [Consolidation.Name] = () => DataFrame.From<ConsolidationLine>([]),
        [Consolidation.OpenName] = () => DataFrame.From<OpenCargoLine>([]),
        [Loading.Lanes] = () => DataFrame.From<LaneRow>([]),
        [Cargo.Name] = () => DataFrame.From<ItemVolume>([]),
        [Flights.Name] = () => DataFrame.From<BlockedFlight>([]),
        [ProposedOrders.Name] = () => DataFrame.From<ProposedOrder>([]),
        [PlanCalendar.Name] = () => DataFrame.From<CalendarDay>([]),
        [InventoryPlan.Name] = () => DataFrame.From<InventoryMove>([]),
        [DemandAlerts.Pulse] = () => DataFrame.From<DemandPulse>([]),
        [DemandAlerts.Name] = () => DataFrame.From<DemandAlert>([]),
        [Runs.PlanParameters.Name] = () => DataFrame.From<Runs.PlanParameter>([]),
        [Freight.FreightUse.Name] = () => DataFrame.From<Freight.FreightTariffRow>([]),
    };

    private readonly Dictionary<string, DateOnly?> _read = [];

    public PlanLake Lake { get; } = lake;

    public DateOnly AsOf { get; } = asOf;

    /// <summary>The branch the run writes: the draft, or a scenario's.</summary>
    public string Branch { get; } = branch == PlanLake.Main
        ? throw new ArgumentException("A run writes a branch of its own, never main: main moves only when a draft is published.", nameof(branch))
        : branch;

    /// <summary>The day each table of the lake was read as of (null: it had none yet), in the order first read.</summary>
    public IReadOnlyDictionary<string, DateOnly?> DaysRead => _read;

    private static bool Kept(string table) => PlanTables.Of(table) != null || PlanTables.Logs.Contains(table);

    public DataFrame Read(string table, params string[] columns)
    {
        if (!Kept(table)) return Raw(table, columns);
        DataFrame rows = Current(table);
        if (columns.Length == 0) return rows;
        using (rows) return rows.Select(columns);
    }

    public IReadOnlyList<string> ColumnsOf(string table)
    {
        if (!Kept(table)) return warehouse.ColumnsOf(table);
        using DataFrame rows = Current(table);
        return [.. rows.Columns];
    }

    public void Step(Action work) => work();

    public TableReplacement Replace(string table, DataFrame computed, DeltaRules rules)
    {
        using DataFrame rows = PlanTables.Rounded(table, computed);
        using DataFrame existing = Current(table, inactive: true); // what was planned of items inactive since counts as removed
        Migrated(table, existing, rows);
        TableReplacement replaced;
        using (TableDelta delta = TableDelta.Between(existing, rows, rules, default, ""))
        {
            using DataFrame keys = rows.Select([.. rules.Key.Select(k => (IntoExprColumn)Col(k))]);
            using DataFrame kept = existing.Join(keys, rules.Key, JoinType.Semi);
            replaced = new(rows.Height, delta.New.Height, delta.Changed.Height, existing.Height - kept.Height);
        }
        Write(table, rows);
        return replaced;
    }

    public TableDelta Update(string table, DataFrame computed, DeltaRules rules, DateTime changedAt, string changeReason, string? logTable = null)
    {
        using DataFrame incoming = PlanTables.Rounded(table, computed);
        using DataFrame existing = Current(table);
        Migrated(table, existing, incoming);
        TableDelta delta = TableDelta.Between(existing, incoming, rules, changedAt, changeReason);
        try
        {
            if (logTable is null && !delta.Log.IsEmpty)
                throw new ArgumentException($"{delta.Log.Height} changes of {table} are to be logged, but no table was named for them.", nameof(logTable));
            // The rows that changed take their new values where they are; the new ones come after, as UPDATE and INSERT leave them.
            using DataFrame changed = PlanLake.Conform(delta.Changed, existing, table);
            using DataFrame updated = existing.Update(changed, rules.Key, JoinType.Left, includeNulls: true);
            using DataFrame added = PlanLake.Conform(delta.New, existing, table);
            using DataFrame all = DataFrame.Concat([updated, added]);
            Write(table, all);
            if (logTable is not null && !Lake.Has(logTable)) Lake.Make(logTable, delta.Log);
            if (logTable is not null && !delta.Log.IsEmpty) Lake.AppendDraft(logTable, delta.Log, Branch);
            return delta;
        }
        catch
        {
            delta.Dispose();
            throw;
        }
    }

    public void Overwrite(string table, DataFrame rows)
    {
        using DataFrame kept = PlanTables.Rounded(table, rows);
        Write(table, kept);
    }

    /// <summary>Refuses rows with columns the table lacks: the lake was written by an earlier QMS.</summary>
    private static void Migrated(string table, DataFrame existing, DataFrame rows)
    {
        string[] extra = [.. rows.Columns.Except(existing.Columns)];
        if (extra.Length > 0)
            throw new InvalidOperationException(
                $"{table} has no column {string.Join(", ", extra)}: the lake was written by an earlier QMS (qms lake migrate brings it up to date).");
    }

    /// <summary>The day an order line's demand counts on ([forecast] demand_date).</summary>
    public DemandDate DemandDate { get; init; } = DemandDate.Requested;

    /// <summary>The items planning leaves out (the planners' file): the run reads no row of them, raw or kept; none by default.</summary>
    public IReadOnlyList<InactiveItem> Inactive { get; init; } = [];

    /// <summary>The raw tables that count an item's stock, demand, orders and deliveries in a warehouse.</summary>
    private static readonly string[] Counted = ["DEMANDHISTORY_RAW", "IWI", "STKOH", "STKOH_IWI_AVAIL", "PO_INTRANSIT_RAW", "PO_DELIVERY_HISTORY_RAW"];

    /// <summary>A raw table without the inactive items' rows: its key is read too, to find them by, where the read did not ask for it.</summary>
    private DataFrame Raw(string table, string[] columns)
    {
        if (Inactive.Count == 0 || !Counted.Contains(table)) return warehouse.Read(table, columns);
        DataFrame rows = Planned(warehouse.Read(table, columns.Length == 0 ? [] : [.. columns.Union(["ITEMNUM", "Warehouse"])]));
        if (columns.Length == 0 || rows.Columns.SequenceEqual(columns)) return rows;
        using (rows) return rows.Select(columns);
    }

    /// <summary>The rows of items that are planned; a table without items as it is.</summary>
    private DataFrame Planned(DataFrame rows)
    {
        if (Inactive.Count == 0 || !rows.Columns.Contains("ITEMNUM") || !rows.Columns.Contains("Warehouse")) return rows;
        using (rows) return InactiveItems.Without(rows, Inactive);
    }

    /// <summary>The route priorities the planners keep (their file), which a run ranks routes by after those fed in.</summary>
    public IReadOnlyList<RoutePriority> Planners { get; init; } = [];

    /// <summary>
    /// The route priorities of the run: the manual ones (<see cref="Manual"/>), those fed in from outside (the lake's
    /// <see cref="RoutePriorities.Table"/>, imported as the warehouse's tables are) and the planners' (<see cref="Planners"/>).
    /// </summary>
    public IReadOnlyList<RoutePriority> Priorities => [.. Manual, .. External(), .. Planners];

    /// <summary>
    /// The manual route priorities, before all others: a scenario's own, and those published scenarios left valid on the
    /// run's day (<see cref="RoutePriorities.Manual"/>); none by default.
    /// </summary>
    public IReadOnlyList<RoutePriority> Manual { get; init; } = [];

    /// <summary>The lanes between the warehouses (SUPPLY_LANE, imported as the warehouse's tables are), those in use.</summary>
    public IReadOnlyList<Network.SupplyLane> Network => _network ??= Lanes();

    private IReadOnlyList<Network.SupplyLane>? _network;

    /// <summary>The customers whose orders are no demand (CUSTOMER_MASTER, imported as the warehouse's tables are).</summary>
    public IReadOnlyList<Network.Customer> Internal => _internal ??= Insiders();

    private IReadOnlyList<Network.Customer>? _internal;

    private List<Network.Customer> Insiders()
    {
        if (!Lake.Has(Customer.Table)) return [];
        using DataFrame rows = warehouse.Read(Customer.Table, "CustomerCode", "IS_DEMAND");
        return rows.AsQueryable<Network.Customer>().Where(c => c.IS_DEMAND == "N").ToList();
    }

    private List<Network.SupplyLane> Lanes()
    {
        if (!Lake.Has(SupplyLanes.Table)) return [];
        using DataFrame rows = warehouse.Read(SupplyLanes.Table, QMS.Core.Network.SupplyLane.Columns);
        return rows.AsQueryable<Network.SupplyLane>().Where(l => l.IS_ACTIVE == "Y").ToList();
    }

    private IEnumerable<RoutePriority> External()
    {
        if (!Lake.Has(RoutePriorities.Table)) yield break;
        using DataFrame rows = warehouse.Read(RoutePriorities.Table, "ITEMNUM", "Warehouse", "VendorCode", "TransportMode", "Priority");
        for (int i = 0; i < rows.Height; i++)
            if (rows.GetValue<long?>(i, "Priority") is long priority)
                yield return new(rows.GetValue<string?>(i, "ITEMNUM"), rows.GetValue<string?>(i, "Warehouse"), rows.GetValue<string?>(i, "VendorCode"),
                    rows.GetValue<string?>(i, "TransportMode"), priority, RoutePriorities.External, "fed in");
    }

    /// <summary>The planners' forecasts: a scenario's own, then those published scenarios left in production; none by default.</summary>
    public IReadOnlyList<ForecastAdjustment> ForecastAdjustments { get; init; } = [];

    /// <summary>
    /// The production overrides valid on the run's day (<see cref="ProductionOverrides.ValidOn"/>), from
    /// published scenarios; none by default.
    /// </summary>
    public IReadOnlyList<ScenarioOverlay> Standing { get; init; } = [];

    /// <summary>The planners' freight tariffs valid on the run's day; none by default.</summary>
    public Core.Freight.FreightBook Tariffs { get; init; } = Core.Freight.FreightBook.Empty;

    /// <summary>
    /// What comes before what is measured: a scenario's own cells (the warehouse's overrides), then the production
    /// overrides of the cells it does not set.
    /// </summary>
    public IReadOnlyList<ScenarioOverlay> Overrides =>
        [.. warehouse.Overrides, .. Standing.Where(s => !warehouse.Overrides.Any(o => o.Cell == s.Cell))];

    private void Write(string table, DataFrame rows)
    {
        using DataFrame? shape = Added.TryGetValue(table, out Func<DataFrame>? make) ? make() : null;
        Lake.WriteDraft(table, rows, AsOf, shape, Branch);
    }

    public DataFrame? Previous(string table) =>
        Lake.Has(table) && Lake.LatestDay(table, AsOf.AddDays(-1), PlanLake.Main) is DateOnly day ? Planned(Lake.ReadDay(table, day, PlanLake.Main)) : null;

    public DataFrame? Published(string table) =>
        Lake.Has(table) && Lake.LatestDay(table, AsOf, PlanLake.Main) is DateOnly day && day != PlanLake.SeedDay ? Planned(Lake.ReadDay(table, day, PlanLake.Main)) : null;

    /// <summary>The table as the run reads it: a log whole, any other on the newest day at or before the as-of.</summary>
    /// <param name="inactive">The rows of the inactive items too (<see cref="Inactive"/>).</param>
    private DataFrame Current(string table, bool inactive = false)
    {
        if (!Lake.Has(table))
        {
            if (Added.TryGetValue(table, out Func<DataFrame>? make)) return make();
            throw new InvalidOperationException($"{table} is not in the lake: import the warehouse into the lake first (qms lake import).");
        }
        string reference = Lake.Current(table, Branch);
        if (PlanTables.Logs.Contains(table)) return Lake.ReadAll(table, reference);
        DateOnly? day = Lake.LatestDay(table, AsOf, reference);
        _read.TryAdd(table, day);
        DataFrame rows = day is DateOnly d ? Lake.ReadDay(table, d, reference) : Lake.Shape(table);
        return inactive ? rows : Planned(rows);
    }

    /// <summary>
    /// Publishes the run: each table and log that has a draft moves forward to it and is tagged with the as-of day.
    /// </summary>
    /// <returns>The tables published.</returns>
    /// <exception cref="InvalidOperationException">The run wrote another branch than the draft: a scenario is not published.</exception>
    public List<string> Publish()
    {
        if (Branch != PlanLake.Draft) throw new InvalidOperationException($"The run wrote {Branch}, not the draft: only a draft is published.");
        List<string> published = [];
        foreach (string table in PlanTables.All.Select(t => t.Name).Concat(PlanTables.Logs).Where(Lake.Has))
            if (Lake.Publish(table, AsOf)) published.Add(table);
        return published;
    }
}
