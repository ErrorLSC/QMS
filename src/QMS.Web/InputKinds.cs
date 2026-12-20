using QMS.Core.Scenarios;

namespace QMS.Web;

/// <summary>
/// What a planner may enter, as the page names it, and the cell it sets (<see cref="Overlays"/>): the fields that name its
/// row, of which <paramref name="Optional"/> may be left empty.
/// </summary>
public sealed record InputKind(string Name, string Table, string Column, string Unit, IReadOnlyList<string> Fields, string? Optional = null)
{
    public bool Has(string field) => Fields.Contains(field);
}

public static class InputKinds
{
    public const string Item = "ITEMNUM", Warehouse = "Warehouse", Vendor = "VendorCode", Mode = "TransportMode";

    public static readonly IReadOnlyList<InputKind> All =
    [
        new("Prepare days", Overlays.VendorPrepare, Overlays.PrepareDays, "days", [Vendor, Item], Optional: Item),
        new("Transport days", Overlays.VendorMaster, "TransportLeadTimeDays", "days", [Vendor, Mode]),
        new("Safety stock set by hand", Overlays.ItemWarehouse, "WSAFE", "pieces", [Item, Warehouse]),
        new("Minimum order", Overlays.ItemWarehouse, "MOQ", "pieces", [Item, Warehouse]),
        new("Lot size", Overlays.ItemWarehouse, "WLOTS", "pieces", [Item, Warehouse]),
        new("Net weight", Overlays.ItemMaster, "NETWEIGHT_KG", "kg", [Item]),
        new("Vendor active by a mode", Overlays.VendorMaster, "IS_ACTIVE", "", [Vendor, Mode]),
    ];

    /// <summary>What a cell is called; a column planning no longer lets a scenario set, by its name.</summary>
    public static string Name(ScenarioOverlay cell) => Of(cell)?.Name ?? $"{cell.Table}.{cell.Column}";

    /// <summary>"240 days".</summary>
    public static string Value(ScenarioOverlay cell) => cell.Column == "IS_ACTIVE" ? cell.Value == "Y" ? "yes" : "no" : $"{cell.Value} {Of(cell)?.Unit}".Trim();

    /// <summary>"F01, item A1": what the cell is of.</summary>
    public static string Subject(ScenarioOverlay cell) => Subject(cell.ITEMNUM, cell.Warehouse, cell.VendorCode, cell.TransportMode);

    public static string Subject(string? item, string? warehouse, string? vendor, string? mode) => string.Join(", ",
        new[] { vendor, mode, item == null ? null : $"item {item}", warehouse == null ? null : $"warehouse {warehouse}" }.Where(p => p != null));

    private static InputKind? Of(ScenarioOverlay cell) => All.FirstOrDefault(k => (k.Table, k.Column) == (cell.Table, cell.Column));
}
