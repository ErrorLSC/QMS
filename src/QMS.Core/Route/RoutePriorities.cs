using Microsoft.Data.Sqlite;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Decisions;
using QMS.Core.Storage;

namespace QMS.Core.Route;

/// <summary>
/// A priority of routes: those it matches (a key column left null matches any) come before routes of lower priority
/// (1 first) and those with none. <paramref name="Source"/> says where it came from: <see cref="RoutePriorities.Manual"/>
/// (a scenario's, or a published scenario's for a while), <see cref="RoutePriorities.External"/> (fed in by the system of
/// record) or <see cref="RoutePriorities.Internal"/> (kept by the planners), and why.
/// </summary>
public sealed record RoutePriority(string? ITEMNUM, string? Warehouse, string? VendorCode, string? TransportMode, long Priority, string Source, string? Why = null);

/// <summary>A priority the planners keep, as it was set.</summary>
public sealed record KeptPriority(long Id, RoutePriority Priority, string? Note, string SetBy, DateTime SetAt);

/// <summary>The priority a route takes (<see cref="RoutePriorities.Resolve"/>).</summary>
public sealed record RouteRank(string ITEMNUM, string Warehouse, string VendorCode, string TransportMode, long Priority, string Source, string? Why);

/// <summary>
/// Route priorities by tiers: the manual overrides first (a scenario's own, or those a published scenario left for a
/// while), then those fed in from outside (a table of the lake, <see cref="Table"/>, imported with the warehouse), else
/// those kept by the planners (their file, <see cref="RoutePriorities(string)"/>). Of the priorities that match a route,
/// the higher tier's wins, then the most specific (most key columns set), then the lowest number.
/// </summary>
public sealed class RoutePriorities
{
    /// <summary>The lake table an outside system feeds the priorities in by: ITEMNUM, Warehouse, VendorCode, TransportMode (any null), Priority.</summary>
    public const string Table = "ROUTE_PRIORITY";

    public const string Manual = "Manual", External = "External", Internal = "Internal";

    /// <summary>The tiers, the first coming first.</summary>
    public static readonly IReadOnlyList<string> Tiers = [Manual, External, Internal];

    /// <summary>The fifth migration of the planners' file: the priorities they keep.</summary>
    public const string Schema = """
        CREATE TABLE route_priority (
            id INTEGER PRIMARY KEY,
            ITEMNUM TEXT, Warehouse TEXT, VendorCode TEXT, TransportMode TEXT,
            priority INTEGER NOT NULL CHECK (priority >= 1),
            note TEXT,
            set_by TEXT NOT NULL CHECK (set_by <> ''),
            set_at TEXT NOT NULL,
            CHECK (ITEMNUM IS NOT NULL OR Warehouse IS NOT NULL OR VendorCode IS NOT NULL OR TransportMode IS NOT NULL)
        ) STRICT;
        CREATE UNIQUE INDEX route_priority_match ON route_priority (coalesce(ITEMNUM, ''), coalesce(Warehouse, ''), coalesce(VendorCode, ''), coalesce(TransportMode, ''));
        """;

    private readonly OverridesFile _file;

    /// <summary>The priorities the planners keep, in their file.</summary>
    public RoutePriorities(string path) => _file = new OverridesFile(path);

    /// <summary>The planners' priorities, as <see cref="RoutePriority"/> rows of the <see cref="Internal"/> tier.</summary>
    public List<RoutePriority> All() => [.. Kept().Select(k => k.Priority)];

    /// <summary>The same, with who set each, when and why.</summary>
    public List<KeptPriority> Kept()
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command("SELECT ITEMNUM, Warehouse, VendorCode, TransportMode, priority, note, set_by, set_at, id FROM route_priority ORDER BY priority, id");
        return command.Rows(r => new KeptPriority(
            r.GetInt64(8), new(r.TextOrNull(0), r.TextOrNull(1), r.TextOrNull(2), r.TextOrNull(3), r.GetInt64(4), Internal, r.TextOrNull(5) is string note ? $"{r.GetString(6)}: {note}" : r.GetString(6)),
            r.TextOrNull(5), r.GetString(6), PlannersSql.Time(r.GetString(7))));
    }

    /// <summary>What was changed of them, the newest first.</summary>
    public List<ChangeEntry> Events() => ChangeLog.Of(_file, ChangeLog.Priorities);

    /// <summary>Sets the priority of the routes a match names (again: the new priority).</summary>
    /// <param name="masters">The master data the match has to be of: a name mistyped would match no route, and say nothing.</param>
    /// <exception cref="ArgumentException">The match names nothing, or nothing there is, or the priority is below 1.</exception>
    public void Set(string? item, string? warehouse, string? vendor, string? mode, long priority, string? note, string setBy, ITableStore? masters = null)
    {
        if (new[] { item, warehouse, vendor, mode }.All(string.IsNullOrWhiteSpace)) throw new ArgumentException("Specify at least one of item, warehouse, vendor or mode.");
        if (priority < 1) throw new ArgumentException($"The priority must be 1 (highest) or more, not {priority}.", nameof(priority));
        if (masters != null && Unknown(masters, PlannersSql.Trimmed(item), PlannersSql.Trimmed(warehouse), PlannersSql.Trimmed(vendor), PlannersSql.Trimmed(mode)) is string unknown) throw new ArgumentException(unknown);
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        Remove(connection, item, warehouse, vendor, mode);
        connection.Run("""
            INSERT INTO route_priority (ITEMNUM, Warehouse, VendorCode, TransportMode, priority, note, set_by, set_at)
            VALUES ($item, $warehouse, $vendor, $mode, $priority, $note, $by, $at)
            """, [.. PlannersSql.Match(item, warehouse, vendor, mode), ("$priority", priority), ("$note", PlannersSql.Trimmed(note)), ("$by", setBy), ("$at", PlannersSql.Now())]);
        ChangeLog.Note(connection, ChangeLog.Priorities, $"Priority {priority} set for {Say(item, warehouse, vendor, mode)}{(PlannersSql.Trimmed(note) is string why ? ": " + why : "")}", setBy);
        transaction.Commit();
    }

    /// <summary>Removes the priority of a match. False where there was none.</summary>
    public bool Unset(string? item, string? warehouse, string? vendor, string? mode, string by)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        bool removed = Remove(connection, item, warehouse, vendor, mode);
        if (removed) ChangeLog.Note(connection, ChangeLog.Priorities, $"Priority removed for {Say(item, warehouse, vendor, mode)}", by);
        transaction.Commit();
        return removed;
    }

    private static bool Remove(SqliteConnection connection, string? item, string? warehouse, string? vendor, string? mode) =>
        connection.Run("DELETE FROM route_priority WHERE ITEMNUM IS $item AND Warehouse IS $warehouse AND VendorCode IS $vendor AND TransportMode IS $mode",
            PlannersSql.Match(item, warehouse, vendor, mode)) > 0;

    /// <summary>The routes a match names, in words.</summary>
    public static string Say(string? item, string? warehouse, string? vendor, string? mode) => string.Join(", ", new[]
    {
        PlannersSql.Trimmed(vendor) is string v ? $"vendor {v}" : null, PlannersSql.Trimmed(mode), PlannersSql.Trimmed(item) is string i ? $"item {i}" : null,
        PlannersSql.Trimmed(warehouse) is string w ? $"warehouse {w}" : null,
    }.Where(k => k != null));

    private sealed record KnownItem(string ITEMNUM);

    private sealed record KnownPlace(string ITEMNUM, string Warehouse);

    private sealed record KnownVendor(string VendorCode, string TransportMode);

    /// <summary>What of a match the master data do not have; null where they have it all.</summary>
    internal static string? Unknown(ITableStore masters, string? item, string? warehouse, string? vendor, string? mode)
    {
        if (vendor != null || mode != null)
        {
            using DataFrame vendors = masters.Read("VENDOR_MASTER", "VendorCode", "TransportMode");
            if (!vendors.AsQueryable<KnownVendor>().ToList().Any(v => (vendor == null || v.VendorCode == vendor) && (mode == null || v.TransportMode == mode)))
                return vendor == null ? $"No vendor delivers by {mode}." : mode == null ? $"Vendor {vendor} does not exist." : $"Vendor {vendor} does not deliver by {mode}.";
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

    /// <summary>The priorities one of a higher tier for the same routes hides: a manual one hides the others, one fed in the planners'.</summary>
    public static List<RoutePriority> Shadowed(IReadOnlyList<RoutePriority> all) =>
        [.. all.Where(p => all.Any(e => Tier(e.Source) < Tier(p.Source)
            && (e.ITEMNUM, e.Warehouse, e.VendorCode, e.TransportMode) == (p.ITEMNUM, p.Warehouse, p.VendorCode, p.TransportMode)))];

    private static int Tier(string source) => source == Manual ? 0 : source == External ? 1 : 2;

    /// <summary>
    /// The priority each of <paramref name="routes"/> takes from <paramref name="priorities"/>: of those that match it,
    /// the manual tier's first, then the external, then the internal; the most specific; the lowest number. A route none
    /// matches has none.
    /// </summary>
    public static IQueryable<RouteRank> Resolve(IQueryable<VendorRoute> routes, IQueryable<RoutePriority> priorities) =>
        from m in
            from r in routes
            from p in priorities
            where (p.ITEMNUM == null || p.ITEMNUM == r.ITEMNUM) && (p.Warehouse == null || p.Warehouse == r.Warehouse)
                && (p.VendorCode == null || p.VendorCode == r.VendorCode) && (p.TransportMode == null || p.TransportMode == r.TransportMode)
            let set = (p.ITEMNUM != null ? 1 : 0) + (p.Warehouse != null ? 1 : 0) + (p.VendorCode != null ? 1 : 0) + (p.TransportMode != null ? 1 : 0)
            let order = (p.Source == Manual ? "0" : p.Source == External ? "1" : "2") + (9 - set).ToString() + p.Priority.ToString("D9")
            select new { r.ITEMNUM, r.Warehouse, r.VendorCode, r.TransportMode, p.Priority, p.Source, p.Why, order }
        where m.order.Rank(RankMethod.Ordinal).Over(new { m.ITEMNUM, m.Warehouse, m.VendorCode, m.TransportMode }) == 1
        select new RouteRank(m.ITEMNUM, m.Warehouse, m.VendorCode, m.TransportMode, m.Priority, m.Source, m.Why);
}

/// <summary>A route by its key: an item from a vendor to a warehouse by a mode.</summary>
public sealed record VendorRoute(string ITEMNUM, string Warehouse, string VendorCode, string TransportMode);
