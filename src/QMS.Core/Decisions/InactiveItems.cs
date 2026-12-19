using System.Globalization;
using Microsoft.Data.Sqlite;
using Polars.CSharp;

namespace QMS.Core.Decisions;

/// <summary>
/// An item planning leaves out, in one warehouse or in all (<paramref name="Warehouse"/> null), as if its master data said
/// IS_ACTIVE = N: why, who said so and when.
/// </summary>
public sealed record InactiveItem(string ITEMNUM, string? Warehouse, string Reason, string SetBy, DateTime SetAt);

/// <summary>
/// The items planning leaves out, in the planners' file: goods that pass through the books but not through the warehouse,
/// such as those a customer has sent to them straight from the maker. The ERP has no such mark, and the lake's copies of
/// its tables are replaced at each import, so it is kept here.
/// </summary>
/// <remarks>
/// A run reads no row of them, neither of the raw tables that count stock, demand, orders and deliveries nor of what
/// earlier runs kept (<see cref="Storage.LakeStore.Inactive"/>); plans kept before stay as they were. One taken back ends,
/// and is never deleted.
/// </remarks>
public sealed class InactiveItems(string path)
{
    /// <summary>The fourteenth migration.</summary>
    public const string Schema = """
        CREATE TABLE inactive_item (
            id INTEGER PRIMARY KEY,
            ITEMNUM TEXT NOT NULL CHECK (ITEMNUM <> ''),
            Warehouse TEXT CHECK (Warehouse <> ''),
            reason TEXT NOT NULL CHECK (trim(reason) <> ''),
            set_by TEXT NOT NULL CHECK (set_by <> ''),
            set_at TEXT NOT NULL,
            ended_by TEXT,
            ended_at TEXT,
            CHECK ((ended_by IS NULL) = (ended_at IS NULL))
        ) STRICT;
        CREATE UNIQUE INDEX inactive_item_now ON inactive_item (ITEMNUM, coalesce(Warehouse, '')) WHERE ended_at IS NULL;
        CREATE TRIGGER inactive_item_no_delete BEFORE DELETE ON inactive_item BEGIN SELECT RAISE(ABORT, 'an inactive item is made active again, not deleted'); END;
        """;

    private const string TimeFormat = "yyyy-MM-dd HH:mm:ss.fff";

    private readonly OverridesFile _file = new(path);

    /// <summary>The items inactive now, by number.</summary>
    public List<InactiveItem> Now()
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = "SELECT ITEMNUM, Warehouse, reason, set_by, set_at FROM inactive_item WHERE ended_at IS NULL ORDER BY ITEMNUM, Warehouse";
        using SqliteDataReader r = command.ExecuteReader();
        List<InactiveItem> found = [];
        while (r.Read())
            found.Add(new(r.GetString(0), r.IsDBNull(1) ? null : r.GetString(1), r.GetString(2), r.GetString(3),
                DateTime.SpecifyKind(DateTime.ParseExact(r.GetString(4), TimeFormat, CultureInfo.InvariantCulture), DateTimeKind.Utc)));
        return found;
    }

    /// <summary>Makes the items inactive, in <paramref name="warehouse"/> or everywhere (null), all or none; those that are already stay as they were set.</summary>
    /// <returns>How many were not inactive before.</returns>
    public int Set(IEnumerable<string> items, string? warehouse, string reason, string by)
    {
        if (string.IsNullOrWhiteSpace(reason)) throw new ArgumentException("Say why the items are left out.", nameof(reason));
        return Each(items, "INSERT INTO inactive_item (ITEMNUM, Warehouse, reason, set_by, set_at) VALUES ($item, $warehouse, $reason, $by, $at) ON CONFLICT DO NOTHING",
            warehouse, by, command => command.Parameters.AddWithValue("$reason", reason.Trim()));
    }

    /// <summary>Makes the items active again, as they were set: in <paramref name="warehouse"/>, or everywhere (null).</summary>
    /// <returns>How many were inactive.</returns>
    public int End(IEnumerable<string> items, string? warehouse, string by) =>
        Each(items, "UPDATE inactive_item SET ended_by = $by, ended_at = $at WHERE ITEMNUM = $item AND Warehouse IS $warehouse AND ended_at IS NULL", warehouse, by);

    private int Each(IEnumerable<string> items, string sql, string? warehouse, string by, Action<SqliteCommand>? more = null)
    {
        string at = DateTime.UtcNow.ToString(TimeFormat, CultureInfo.InvariantCulture);
        int changed = 0;
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        foreach (string item in items.Distinct())
        {
            using SqliteCommand command = connection.CreateCommand();
            command.Transaction = transaction;
            command.CommandText = sql;
            command.Parameters.AddWithValue("$item", item);
            command.Parameters.AddWithValue("$warehouse", (object?)warehouse ?? DBNull.Value);
            command.Parameters.AddWithValue("$by", by);
            command.Parameters.AddWithValue("$at", at);
            more?.Invoke(command);
            changed += command.ExecuteNonQuery();
        }
        transaction.Commit();
        return changed;
    }

    /// <summary><paramref name="rows"/>, of a table with ITEMNUM and Warehouse, without those of the <paramref name="inactive"/> items; in the order they were.</summary>
    public static DataFrame Without(DataFrame rows, IReadOnlyList<InactiveItem> inactive)
    {
        using DataFrame everywhere = DataFrame.From<Item>([.. inactive.Where(i => i.Warehouse == null).Select(i => new Item(i.ITEMNUM)).Distinct()]);
        using DataFrame somewhere = DataFrame.From<Place>([.. inactive.Where(i => i.Warehouse != null).Select(i => new Place(i.ITEMNUM, i.Warehouse!)).Distinct()]);
        using DataFrame left = rows.Join(everywhere, ["ITEMNUM"], JoinType.Anti, maintainOrder: JoinMaintainOrder.Left);
        return left.Join(somewhere, ["ITEMNUM", "Warehouse"], JoinType.Anti, maintainOrder: JoinMaintainOrder.Left);
    }

    private sealed record Item(string ITEMNUM);

    private sealed record Place(string ITEMNUM, string Warehouse);
}
