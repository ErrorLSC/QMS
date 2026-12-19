using System.Globalization;
using Microsoft.Data.Sqlite;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Decisions;

namespace QMS.Core.Route;

/// <summary>
/// A priority of routes: those it matches (a key column left null matches any) come before routes of lower priority
/// (1 first) and those with none. <paramref name="Source"/> says where it came from: <see cref="RoutePriorities.Manual"/>
/// (a scenario's, or a published scenario's for a while), <see cref="RoutePriorities.External"/> (fed in by the system of
/// record) or <see cref="RoutePriorities.Internal"/> (kept by the planners), and why.
/// </summary>
public sealed record RoutePriority(string? ITEMNUM, string? Warehouse, string? VendorCode, string? TransportMode, long Priority, string Source, string? Why = null);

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
    public List<RoutePriority> All()
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = "SELECT ITEMNUM, Warehouse, VendorCode, TransportMode, priority, note, set_by FROM route_priority ORDER BY priority, id";
        using SqliteDataReader r = command.ExecuteReader();
        List<RoutePriority> found = [];
        string? Text(int i) => r.IsDBNull(i) ? null : r.GetString(i);
        while (r.Read())
            found.Add(new(Text(0), Text(1), Text(2), Text(3), r.GetInt64(4), Internal, Text(5) is string note ? $"{r.GetString(6)}: {note}" : r.GetString(6)));
        return found;
    }

    /// <summary>Sets the priority of the routes a match names (again: the new priority).</summary>
    /// <exception cref="ArgumentException">The match names nothing, or the priority is below 1.</exception>
    public void Set(string? item, string? warehouse, string? vendor, string? mode, long priority, string? note, string setBy)
    {
        if (new[] { item, warehouse, vendor, mode }.All(string.IsNullOrWhiteSpace)) throw new ArgumentException("A priority names the routes it is of: an item, a warehouse, a vendor or a mode.");
        if (priority < 1) throw new ArgumentException($"Priorities count from 1 (first), not {priority}.", nameof(priority));
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        Remove(connection, transaction, item, warehouse, vendor, mode);
        using SqliteCommand insert = connection.CreateCommand();
        insert.Transaction = transaction;
        insert.CommandText = """
            INSERT INTO route_priority (ITEMNUM, Warehouse, VendorCode, TransportMode, priority, note, set_by, set_at)
            VALUES ($item, $warehouse, $vendor, $mode, $priority, $note, $by, $at)
            """;
        Match(insert.Parameters, item, warehouse, vendor, mode);
        insert.Parameters.AddWithValue("$priority", priority);
        insert.Parameters.AddWithValue("$note", string.IsNullOrWhiteSpace(note) ? DBNull.Value : note.Trim());
        insert.Parameters.AddWithValue("$by", setBy);
        insert.Parameters.AddWithValue("$at", DateTime.UtcNow.ToString("yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture));
        insert.ExecuteNonQuery();
        transaction.Commit();
    }

    /// <summary>Removes the priority of a match. False where there was none.</summary>
    public bool Unset(string? item, string? warehouse, string? vendor, string? mode)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        bool removed = Remove(connection, transaction, item, warehouse, vendor, mode);
        transaction.Commit();
        return removed;
    }

    private static bool Remove(SqliteConnection connection, SqliteTransaction transaction, string? item, string? warehouse, string? vendor, string? mode)
    {
        using SqliteCommand remove = connection.CreateCommand();
        remove.Transaction = transaction;
        remove.CommandText = "DELETE FROM route_priority WHERE ITEMNUM IS $item AND Warehouse IS $warehouse AND VendorCode IS $vendor AND TransportMode IS $mode";
        Match(remove.Parameters, item, warehouse, vendor, mode);
        return remove.ExecuteNonQuery() > 0;
    }

    private static void Match(SqliteParameterCollection p, string? item, string? warehouse, string? vendor, string? mode)
    {
        p.AddWithValue("$item", Blank(item));
        p.AddWithValue("$warehouse", Blank(warehouse));
        p.AddWithValue("$vendor", Blank(vendor));
        p.AddWithValue("$mode", Blank(mode));
    }

    private static object Blank(string? value) => string.IsNullOrWhiteSpace(value) ? DBNull.Value : value.Trim();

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
