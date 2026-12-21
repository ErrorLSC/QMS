using System.Globalization;
using Polars.CSharp;
using QMS.Core.Changes;
using QMS.Core.Storage;
using static Polars.CSharp.Polars;

namespace QMS.Core.Scenarios;

/// <summary>
/// A master-data table a scenario may change: the columns that identify a row, and those it may set. Where the master data
/// have no such column (<paramref name="Rows"/> names the table its rows are then found in), its values are whole numbers that
/// come before what is measured only, and say why. A column of
/// <paramref name="Optional"/> narrows a cell where given: an item there is one of the item master's.
/// </summary>
public sealed record OverlayTable(string Name, IReadOnlyList<string> Key, IReadOnlyList<string> Columns, string? Rows = null, IReadOnlyList<string>? Optional = null);

/// <summary>
/// A cell of master data as a scenario sets it: the table, the row by its key (the key columns the table lacks are null),
/// the column and its value, written as text (<see cref="Overlays.Check"/> reads it as the column's type); why, and the
/// reason chosen for it, if one was (<see cref="InputReasons"/>).
/// </summary>
public sealed record ScenarioOverlay(
    string Table, string? ITEMNUM, string? Warehouse, string? VendorCode, string? TransportMode, string Column, string Value, string? Note = null, string? ReasonCode = null)
{
    /// <summary>The value of a key column by name.</summary>
    public string? KeyValue(string column) => column switch
    {
        "ITEMNUM" => ITEMNUM,
        "Warehouse" => Warehouse,
        "VendorCode" => VendorCode,
        "TransportMode" => TransportMode,
        _ => throw new ArgumentOutOfRangeException(nameof(column), column, "Not a key column of an overlay."),
    };

    /// <summary>The cell, as a person reads it: <c>IWI[A1, 1].WSAFE</c>.</summary>
    public string Cell => $"{Table}[{string.Join(", ", new[] { ITEMNUM, Warehouse, VendorCode, TransportMode }.Where(k => k != null))}].{Column}";
}

/// <summary>The overlays of a write that broke the rules: every one, each with what is wrong.</summary>
public sealed class OverlayException(IReadOnlyList<string> problems)
    : ArgumentException(problems.Count == 1 ? problems[0] : $"{problems.Count} changes were rejected:\n  " + string.Join("\n  ", problems))
{
    public IReadOnlyList<string> Problems { get; } = problems;
}

/// <summary>
/// What a what-if scenario may change of the master data, cell by cell, and how it is checked. The master data are the
/// ERP's (the single source of truth): a scenario only lays its cells over them for its own run, never writes them.
/// </summary>
/// <remarks>
/// Only planning's master data: an item's lead time, safety stock set by hand, MOQ and lot size in a warehouse (IWI), its
/// weight (IIM), a vendor's lead time and whether it is active by a mode (VENDOR_MASTER), and the days a vendor takes to have
/// an order ready (<see cref="VendorPrepare"/>, which the ERP does not keep). Never the cost (IIM.ISCST):
/// that is finance's, not a planning what-if.
/// </remarks>
public static class Overlays
{
    public const string ItemWarehouse = "IWI", ItemMaster = "IIM", VendorMaster = "VENDOR_MASTER";

    /// <summary>No table of the ERP's: a vendor's prepare days, for all its items or for one, by every mode, as a planner knows them where the measured lag behind.</summary>
    public const string VendorPrepare = "VENDOR_PREPARE", PrepareDays = "PrepareDays";

    /// <summary>
    /// No table of the ERP's either: an item's target service level in a warehouse, in whole per cent, set by a planner in
    /// place of the one the matrix or the score gives it (<see cref="Demand.SafetyStock.Of"/>), with a reason and an end. To
    /// aim lower or higher than the class says, where the evidence of the item asks for it; a higher safety stock as such is a floor (WSAFE).
    /// </summary>
    public const string ItemService = "ITEM_SERVICE", ServiceLevel = "ServiceLevel";

    /// <summary>The whole per cent an item's target service level may be set to.</summary>
    public const int LeastService = 50, MostService = 99;

    public static readonly IReadOnlyList<OverlayTable> Tables =
    [
        // Not WLEAD: IWI's lead time is no route's, and planning no longer reads it (a lead time is a route's).
        new(ItemWarehouse, ["ITEMNUM", "Warehouse"], ["WSAFE", "MOQ", "WLOTS"]),
        new(ItemMaster, ["ITEMNUM"], ["NETWEIGHT_KG"]),
        new(VendorMaster, ["VendorCode", "TransportMode"], ["TransportLeadTimeDays", "IS_ACTIVE"]),
        new(VendorPrepare, ["VendorCode"], [PrepareDays], Rows: VendorMaster, Optional: ["ITEMNUM"]),
        new(ItemService, ["ITEMNUM", "Warehouse"], [ServiceLevel], Rows: ItemWarehouse),
    ];

    /// <summary>
    /// The cells that come before what the chain measures, not only before what the master data say: a vendor's transport
    /// days by a mode win over the days its shipments took (<see cref="Storage.ITableStore.Overrides"/>), and so do its prepare
    /// days; and a planner's safety stock floor (<see cref="SafetyFloor"/>) wins over the safety stock computed when it is
    /// higher. The other cells have no measured tier and are laid over the master data.
    /// </summary>
    public static readonly IReadOnlyList<(string Table, string Column)> Overriding = [(VendorMaster, "TransportLeadTimeDays"), (VendorPrepare, PrepareDays), (ItemWarehouse, SafetyFloor), (ItemService, ServiceLevel)];

    /// <summary>
    /// IWI's safety stock set by hand, which a planner's cell makes a floor with a reason and an end (a production
    /// override), and asks the ERP to hold as well: WSAFE is the ERP's side of it.
    /// </summary>
    public const string SafetyFloor = "WSAFE";

    /// <summary>Whether the overlay is a planner's safety stock floor.</summary>
    public static bool IsFloor(ScenarioOverlay o) => o.Table == ItemWarehouse && o.Column == SafetyFloor;

    /// <summary>Whether the overlay is an item's target service level.</summary>
    public static bool IsService(ScenarioOverlay o) => o.Table == ItemService && o.Column == ServiceLevel;

    /// <summary>Whether the overlay is one of <see cref="Overriding"/>.</summary>
    public static bool Overrides(ScenarioOverlay o) => Overriding.Contains((o.Table, o.Column));

    /// <summary>The values IS_ACTIVE takes.</summary>
    public static readonly IReadOnlyList<string> Active = ["Y", "N"];

    private static readonly string[] KeyColumns = ["ITEMNUM", "Warehouse", "VendorCode", "TransportMode"];

    /// <summary>The table of that name, or null where a scenario may not change it.</summary>
    public static OverlayTable? Of(string table) => Tables.FirstOrDefault(t => t.Name == table);

    /// <summary>
    /// What is wrong with each overlay, read against the master data of <paramref name="warehouse"/>: the table and the
    /// column are ones a scenario may set, the key is whole and names a row there, the value reads as the column's type and
    /// is not negative (IS_ACTIVE: Y or N), one that comes before the measured says why, and no cell is set twice. Empty where all are right.
    /// </summary>
    public static List<string> Check(IReadOnlyList<ScenarioOverlay> overlays, ITableStore warehouse)
    {
        List<string> problems = [];
        foreach (var twice in overlays.GroupBy(o => o.Cell).Where(g => g.Count() > 1))
            problems.Add($"{twice.Key}: set {twice.Count()} times.");

        List<ScenarioOverlay> keyed = [];
        foreach (ScenarioOverlay o in overlays)
        {
            if (Of(o.Table) is not OverlayTable table)
            {
                problems.Add($"{o.Cell}: a scenario changes only {string.Join(", ", Tables.Select(t => t.Name))}.");
                continue;
            }
            if (!table.Columns.Contains(o.Column))
            {
                problems.Add($"{o.Cell}: of {table.Name}, a scenario sets only {string.Join(", ", table.Columns)}.");
                continue;
            }
            string[] optional = [.. table.Optional ?? []];
            string[] missing = [.. table.Key.Concat(optional.Where(k => o.KeyValue(k) != null)).Where(k => string.IsNullOrWhiteSpace(o.KeyValue(k)))];
            string[] extra = [.. KeyColumns.Except(table.Key).Except(optional).Where(k => o.KeyValue(k) != null)];
            if (missing.Length > 0 || extra.Length > 0)
            {
                problems.Add($"{o.Cell}: a row of {table.Name} is named by {string.Join(", ", table.Key)}" + (optional.Length > 0 ? $" ({string.Join(", ", optional)} too, if of that only)" : "") +
                    (missing.Length > 0 ? $"; {string.Join(", ", missing)} missing" : "") + (extra.Length > 0 ? $"; {string.Join(", ", extra)} not one of them" : "") + ".");
                continue;
            }
            keyed.Add(o);
        }

        foreach (var group in keyed.GroupBy(o => o.Table))
        {
            OverlayTable table = Of(group.Key)!;
            using DataFrame master = warehouse.Read(table.Rows ?? table.Name, [.. table.Key, .. table.Rows == null ? group.Select(o => o.Column).Distinct() : []]);
            using PolarsSchema schema = master.Schema;
            HashSet<ScenarioOverlay> absent = Absent([.. group], table, master), itemless = [];
            if (table.Optional?.Contains("ITEMNUM") == true && group.Where(o => o.ITEMNUM != null).ToArray() is { Length: > 0 } narrowed)
            {
                using DataFrame items = warehouse.Read(ItemMaster, "ITEMNUM");
                itemless = Absent(narrowed, Of(ItemMaster)!, items);
            }
            foreach (ScenarioOverlay o in group)
                if (absent.Contains(o)) problems.Add($"{o.Cell}: {table.Rows ?? table.Name} has no such row.");
                else if (itemless.Contains(o)) problems.Add($"{o.Cell}: {ItemMaster} has no item {o.ITEMNUM}.");
                else if (Problem(o, table.Rows == null ? schema[o.Column] : DataType.Int64) is string wrong) problems.Add($"{o.Cell}: {wrong}");
                else if (Overrides(o) && string.IsNullOrWhiteSpace(o.Note)) problems.Add($"{o.Cell}: a reason is required.");
        }
        return problems;
    }

    /// <summary>The overlays whose key (<paramref name="table"/>'s) names no row of <paramref name="master"/>.</summary>
    private static HashSet<ScenarioOverlay> Absent(IReadOnlyList<ScenarioOverlay> overlays, OverlayTable table, DataFrame master)
    {
        using DataFrame cells = Cells(overlays, table, null);
        using DataFrame keys = master.Select([.. table.Key.Select(k => (IntoExprColumn)Col(k))]);
        using DataFrame unknown = cells.Join(keys, [.. table.Key], JoinType.Anti, maintainOrder: JoinMaintainOrder.Left);
        return [.. Enumerable.Range(0, (int)unknown.Height).Select(i => overlays[(int)unknown.GetValue<long>(i, Row)])];
    }

    private const string Row = nameof(CellRow.OverlayRow), Value = nameof(CellRow.OverlayValue);

    private sealed record CellRow(string? ITEMNUM, string? Warehouse, string? VendorCode, string? TransportMode, string OverlayValue, long OverlayRow);

    /// <summary>The overlays as a frame: their key columns, <see cref="Value"/> cast to <paramref name="type"/> (text: null), and their place.</summary>
    private static DataFrame Cells(IEnumerable<ScenarioOverlay> overlays, OverlayTable table, DataType? type)
    {
        using DataFrame all = DataFrame.From(overlays.Select((o, i) => new CellRow(o.ITEMNUM, o.Warehouse, o.VendorCode, o.TransportMode, o.Value, i)));
        IntoExprColumn value = type == null ? Col(Value) : Col(Value).Cast(type, strict: true);
        return all.Select([.. table.Key.Select(k => (IntoExprColumn)Col(k)), value, Col(Row)]);
    }

    /// <summary>What is wrong with an overlay's value as a value of the column; null where nothing is.</summary>
    private static string? Problem(ScenarioOverlay o, DataType type)
    {
        string value = o.Value.Trim();
        if (o.Column == "IS_ACTIVE")
            return Active.Contains(value) ? null : $"'{o.Value}' is not {string.Join(" or ", Active)}.";
        if (IsService(o))
            return int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out int share) && share is >= LeastService and <= MostService
                ? null : $"A target service level is a whole per cent from {LeastService} to {MostService}, not '{o.Value}'.";
        if (type.IsInteger)
            return long.TryParse(value, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out long whole)
                ? whole < 0 ? $"{whole} is below 0." : null
                : $"'{o.Value}' is not a whole number.";
        if (type.IsFloat)
            return double.TryParse(value, NumberStyles.Float, CultureInfo.InvariantCulture, out double number) && double.IsFinite(number)
                ? number < 0 ? $"{number} is below 0." : null
                : $"'{o.Value}' is not a number.";
        return null;
    }

    /// <summary>
    /// <paramref name="rows"/> (the table's, at least its key columns) with the overlays' values in place of the master
    /// data's in the cells they set: each column a left join by the key, the value cast strictly to the column's type.
    /// </summary>
    public static DataFrame Apply(DataFrame rows, OverlayTable table, IReadOnlyList<ScenarioOverlay> overlays)
    {
        using PolarsSchema schema = rows.Schema;
        DataFrame current = rows.Clone();
        foreach (var column in overlays.Where(o => o.Table == table.Name && rows.Columns.Contains(o.Column) && !Overrides(o)).GroupBy(o => o.Column))
        {
            using DataFrame cells = Cells(column.Select(o => o with { Value = o.Value.Trim() }), table, schema[column.Key]);
            using DataFrame values = cells.Drop(Row);
            using DataFrame joined = current.Join(values, [.. table.Key], JoinType.Left, maintainOrder: JoinMaintainOrder.Left);
            current.Dispose();
            using DataFrame set = joined.WithColumns(Col(Value).FillNull(Col(column.Key)).Alias(column.Key));
            current = set.Drop(Value);
        }
        return current;
    }
}

/// <summary>
/// The warehouse's raw tables with a scenario's overlays laid over them (<see cref="Overlays.Apply"/>): what a scenario's
/// run reads in place of the master data. Read only, as the warehouse is.
/// </summary>
public sealed class ScenarioWarehouse(ITableStore warehouse, IReadOnlyList<ScenarioOverlay> overlays, string? scenario = null) : ITableStore
{
    public IReadOnlyList<ScenarioOverlay> Overlays { get; } = overlays;

    /// <summary>
    /// The overlays that come before what is measured (<see cref="Scenarios.Overlays.Overriding"/>), each noted with why:
    /// <c>scenario 'name': its note</c>, so that what follows from it says so. The master data keep their value for them.
    /// </summary>
    public IReadOnlyList<ScenarioOverlay> Overrides { get; } =
        [.. overlays.Where(Scenarios.Overlays.Overrides).Select(o => o with { Note = $"scenario '{scenario ?? "?"}'" + (string.IsNullOrWhiteSpace(o.Note) ? "" : $": {o.Note.Trim()}") })];

    public DataFrame Read(string table, params string[] columns)
    {
        if (Scenarios.Overlays.Of(table) is not OverlayTable kept) return warehouse.Read(table, columns);
        string[] set = [.. Overlays.Where(o => o.Table == table && !Scenarios.Overlays.Overrides(o)).Select(o => o.Column).Distinct().Where(c => columns.Length == 0 || columns.Contains(c))];
        if (set.Length == 0) return warehouse.Read(table, columns);
        // The key is read too, to find the cells by: a read that did not ask for it does not get it.
        string[] read = columns.Length == 0 ? [] : [.. columns.Union(kept.Key)];
        using DataFrame rows = warehouse.Read(table, read);
        using DataFrame laid = Scenarios.Overlays.Apply(rows, kept, Overlays);
        return laid.Select([.. (columns.Length == 0 ? rows.Columns : columns).Select(c => (IntoExprColumn)Col(c))]);
    }

    public IReadOnlyList<string> ColumnsOf(string table) => warehouse.ColumnsOf(table);

    public void Step(Action work) => work();

    public TableReplacement Replace(string table, DataFrame rows, DeltaRules rules) => throw ReadOnly(table);

    public TableDelta Update(string table, DataFrame incoming, DeltaRules rules, DateTime changedAt, string changeReason, string? logTable = null) =>
        throw ReadOnly(table);

    public void Overwrite(string table, DataFrame rows) => throw ReadOnly(table);

    private static InvalidOperationException ReadOnly(string table) => new($"{table} is the warehouse's: a scenario lays cells over it, never writes it.");
}
