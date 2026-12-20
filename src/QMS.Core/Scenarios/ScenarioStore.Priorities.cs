using Microsoft.Data.Sqlite;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Decisions;
using QMS.Core.Route;
using QMS.Core.Storage;

namespace QMS.Core.Scenarios;

// The route priorities of a scenario.
public sealed partial class ScenarioStore
{
    /// <summary>
    /// Sets a route priority in the scenario (again: the new one), of the routes a match names (a key left empty matches
    /// any): in its run it comes before every other (the manual tier). The scenario goes back to draft.
    /// </summary>
    /// <param name="reason">The reason chosen (<see cref="InputReasons.Priority"/>), which gives the note its words.</param>
    /// <param name="masters">The master data the match has to be of: a name mistyped would match no route, and say nothing.</param>
    /// <exception cref="ArgumentException">The match names nothing, or nothing there is; the priority is below 1; or there is no such reason.</exception>
    public void SetPriority(
        long scenario, string? item, string? warehouse, string? vendor, string? mode, long priority, string? note, string setBy, string? reason = null, ITableStore? masters = null)
    {
        if (new[] { item, warehouse, vendor, mode }.All(string.IsNullOrWhiteSpace)) throw new ArgumentException("Specify at least one of item, warehouse, vendor or mode.");
        if (priority < 1) throw new ArgumentException($"The priority must be 1 (highest) or more, not {priority}.", nameof(priority));
        if (string.IsNullOrWhiteSpace(setBy)) throw new ArgumentException("A priority is set by someone.", nameof(setBy));
        Open(scenario);
        note = new InputReasons(Path).Say(InputReasons.Priority, reason, note);
        if (masters != null && Unknown(masters, PlannersSql.Trimmed(item), PlannersSql.Trimmed(warehouse), PlannersSql.Trimmed(vendor), PlannersSql.Trimmed(mode)) is string unknown) throw new ArgumentException(unknown);
        Edit(scenario, connection =>
        {
            RemovePriority(connection, scenario, item, warehouse, vendor, mode);
            connection.Run("""
                INSERT INTO scenario_priority (scenario_id, ITEMNUM, Warehouse, VendorCode, TransportMode, priority, note, set_by, set_at, reason_code)
                VALUES ($id, $item, $warehouse, $vendor, $mode, $priority, $note, $by, $at, $reason)
                """, [("$id", scenario), .. PlannersSql.Match(item, warehouse, vendor, mode), ("$priority", priority), ("$note", PlannersSql.Trimmed(note)), ("$by", setBy), ("$at", PlannersSql.Now()), ("$reason", reason)]);
            return true;
        });
    }

    private sealed record KnownItem(string ITEMNUM);

    private sealed record KnownPlace(string ITEMNUM, string Warehouse);

    private sealed record KnownVendor(string VendorCode, string TransportMode);

    /// <summary>What of a match the master data do not have; null where they have it all.</summary>
    private static string? Unknown(ITableStore masters, string? item, string? warehouse, string? vendor, string? mode)
    {
        if (vendor != null || mode != null)
        {
            using DataFrame vendors = masters.Read("VENDOR_MASTER", "VendorCode", "TransportMode");
            if (!vendors.AsQueryable<KnownVendor>().ToList().Any(v => (vendor == null || v.VendorCode == vendor) && (mode == null || v.TransportMode == mode)))
                return $"VENDOR_MASTER has no {string.Join(" by ", new[] { vendor, mode }.Where(k => k != null))}.";
        }
        if (warehouse != null)
        {
            using DataFrame places = masters.Read("IWI", "ITEMNUM", "Warehouse");
            List<KnownPlace> kept = places.AsQueryable<KnownPlace>().Where(p => p.Warehouse == warehouse).ToList();
            if (kept.Count == 0) return $"Warehouse {warehouse} does not exist.";
            if (item != null && kept.All(p => p.ITEMNUM != item)) return $"Item {item} is not maintained for warehouse {warehouse}.";
        }
        else if (item != null)
        {
            using DataFrame items = masters.Read("IIM", "ITEMNUM");
            if (items.AsQueryable<KnownItem>().Where(i => i.ITEMNUM == item).ToList().Count == 0) return $"Item {item} does not exist in the item master.";
        }
        return null;
    }

    /// <summary>Takes a route priority out of the scenario. False where it had none for that match; else back to draft.</summary>
    public bool UnsetPriority(long scenario, string? item, string? warehouse, string? vendor, string? mode) =>
        Edit(scenario, connection => RemovePriority(connection, scenario, item, warehouse, vendor, mode));

    /// <summary>The scenario's route priorities, of the manual tier, each saying it is the scenario's.</summary>
    public List<RoutePriority> Priorities(long scenario)
    {
        Scenario found = Find(scenario);
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command("SELECT ITEMNUM, Warehouse, VendorCode, TransportMode, priority, note FROM scenario_priority WHERE scenario_id = $id ORDER BY priority, id",
            ("$id", scenario));
        return command.Rows(r => new RoutePriority(r.TextOrNull(0), r.TextOrNull(1), r.TextOrNull(2), r.TextOrNull(3), r.GetInt64(4), RoutePriorities.Manual,
                $"scenario '{found.Name}'" + (r.TextOrNull(5) is string note ? $": {note}" : "")));
    }

    private static bool RemovePriority(SqliteConnection connection, long scenario, string? item, string? warehouse, string? vendor, string? mode) => connection.Run("""
        DELETE FROM scenario_priority WHERE scenario_id = $id AND ITEMNUM IS $item AND Warehouse IS $warehouse AND VendorCode IS $vendor AND TransportMode IS $mode
        """, [("$id", scenario), .. PlannersSql.Match(item, warehouse, vendor, mode)]) > 0;
}
