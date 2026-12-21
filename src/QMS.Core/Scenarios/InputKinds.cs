namespace QMS.Core.Scenarios;

/// <summary>
/// What a planner may enter, as the page names it, and the cell it sets (<see cref="Overlays"/>): the fields that name its
/// row, of which <paramref name="Optional"/> may be left empty, though not all. A forecast and a route priority are no cells, but entered alike.
/// </summary>
public sealed record InputKind(string Name, string Table, string Column, string Unit, IReadOnlyList<string> Fields, IReadOnlyList<string>? Optional = null)
{
    /// <summary>The list its reasons are chosen from (<see cref="InputReasons.Uses"/>).</summary>
    public string Reasons => Table == InputKinds.RoutePriority ? InputReasons.Priority : Table == InputKinds.Forecast ? InputReasons.Forecast : InputReasons.UseOf(new(Table, null, null, null, null, Column, ""));

    public bool MayLack(string field) => Optional?.Contains(field) == true;

    public bool Has(string field) => Fields.Contains(field);
}

public static class InputKinds
{
    /// <summary>In the place of a table: a priority of the routes the fields match.</summary>
    public const string RoutePriority = "ROUTE_PRIORITY";

    /// <summary>In the place of a table: the planner's own forecast, from one month to another.</summary>
    public const string Forecast = "FORECAST";

    public const string Item = "ITEMNUM", Warehouse = "Warehouse", Vendor = "VendorCode", Mode = "TransportMode";

    public static readonly IReadOnlyList<InputKind> All =
    [
        new("Forecast", Forecast, "Quantity", "pieces per month", [Item, Warehouse]),
        new("Prepare days", Overlays.VendorPrepare, Overlays.PrepareDays, "days", [Vendor, Item], Optional: [Item]),
        new("Transport days", Overlays.VendorMaster, "TransportLeadTimeDays", "days", [Vendor, Mode]),
        new("Route priority", RoutePriority, "Priority", "priority (1 = highest)", [Vendor, Mode, Item, Warehouse], Optional: [Vendor, Mode, Item, Warehouse]),
        new("Manual safety stock", Overlays.ItemWarehouse, "WSAFE", "pieces", [Item, Warehouse]),
        new("Target service level", Overlays.ItemService, Overlays.ServiceLevel, "%", [Item, Warehouse]),
        new("Minimum order quantity", Overlays.ItemWarehouse, "MOQ", "pieces", [Item, Warehouse]),
        new("Lot size", Overlays.ItemWarehouse, "WLOTS", "pieces", [Item, Warehouse]),
        new("Net weight", Overlays.ItemMaster, "NETWEIGHT_KG", "kg", [Item]),
        new("Vendor active by mode", Overlays.VendorMaster, "IS_ACTIVE", "", [Vendor, Mode]),
    ];

    /// <summary>What a cell is called; a column planning no longer lets a scenario set, by its name.</summary>
    public static string Name(ScenarioOverlay cell) => Of(cell)?.Name ?? $"{cell.Table}.{cell.Column}";

    /// <summary>"240 days".</summary>
    public static string Value(ScenarioOverlay cell) => cell.Column == "IS_ACTIVE" ? cell.Value == "Y" ? "Yes" : "No" : $"{cell.Value} {(cell.Value == "1" ? Of(cell)?.Unit.TrimEnd('s') : Of(cell)?.Unit)}".Trim();

    /// <summary>"F01, item A1": what the cell is of.</summary>
    public static string Subject(ScenarioOverlay cell) => Subject(cell.ITEMNUM, cell.Warehouse, cell.VendorCode, cell.TransportMode);

    public static string Subject(string? item, string? warehouse, string? vendor, string? mode) => string.Join(", ",
        new[] { vendor, mode, item == null ? null : $"item {item}", warehouse == null ? null : $"warehouse {warehouse}" }.Where(p => p != null));

    /// <summary>"2027-01 to 2027-03", "2027-01".</summary>
    public static string Months(DateOnly from, DateOnly to) => (from.Year, from.Month) == (to.Year, to.Month) ? $"{from:yyyy-MM}" : $"{from:yyyy-MM} to {to:yyyy-MM}";

    private static InputKind? Of(ScenarioOverlay cell) => All.FirstOrDefault(k => (k.Table, k.Column) == (cell.Table, cell.Column));
}
