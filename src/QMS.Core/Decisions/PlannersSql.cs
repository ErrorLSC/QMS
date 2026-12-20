using System.Globalization;
using Microsoft.Data.Sqlite;

namespace QMS.Core.Decisions;

/// <summary>What the stores of the planners' file have in common: a command with its values, its rows read, and how days and times are written.</summary>
internal static class PlannersSql
{
    private const string DateFormat = "yyyy-MM-dd", TimeFormat = "yyyy-MM-dd HH:mm:ss.fff";

    public static string Text(DateOnly day) => day.ToString(DateFormat, CultureInfo.InvariantCulture);

    /// <summary>A time, which is UTC.</summary>
    public static string Text(DateTime at) => at.ToString(TimeFormat, CultureInfo.InvariantCulture);

    public static string Now() => Text(DateTime.UtcNow);

    public static DateOnly Date(string text) => DateOnly.ParseExact(text, DateFormat, CultureInfo.InvariantCulture);

    public static DateTime Time(string text) => DateTime.SpecifyKind(DateTime.ParseExact(text, TimeFormat, CultureInfo.InvariantCulture), DateTimeKind.Utc);

    /// <summary>The text without the blanks around it; null where nothing is left.</summary>
    public static string? Trimmed(string? text) => string.IsNullOrWhiteSpace(text) ? null : text.Trim();

    /// <summary>The values of a match of routes, for IS $item and so on: a key left empty is NULL.</summary>
    public static (string Name, object? Value)[] Match(string? item, string? warehouse, string? vendor, string? mode) =>
        [("$item", Trimmed(item)), ("$warehouse", Trimmed(warehouse)), ("$vendor", Trimmed(vendor)), ("$mode", Trimmed(mode))];

    /// <summary>A command with its values (null: NULL), in the connection's transaction where it has one.</summary>
    public static SqliteCommand Command(this SqliteConnection connection, string sql, params ReadOnlySpan<(string Name, object? Value)> values)
    {
        SqliteCommand command = connection.CreateCommand(); // which takes the connection's transaction
        command.CommandText = sql;
        foreach (var (name, value) in values) command.Parameters.AddWithValue(name, value ?? DBNull.Value);
        return command;
    }

    /// <summary>Runs a command; how many rows it changed.</summary>
    public static int Run(this SqliteConnection connection, string sql, params ReadOnlySpan<(string Name, object? Value)> values)
    {
        using SqliteCommand command = connection.Command(sql, values);
        return command.ExecuteNonQuery();
    }

    /// <summary>Every row a command finds, as <paramref name="read"/> makes it.</summary>
    public static List<T> Rows<T>(this SqliteCommand command, Func<SqliteDataReader, T> read)
    {
        using SqliteDataReader reader = command.ExecuteReader();
        List<T> found = [];
        while (reader.Read()) found.Add(read(reader));
        return found;
    }

    public static string? TextOrNull(this SqliteDataReader reader, int column) => reader.IsDBNull(column) ? null : reader.GetString(column);

    public static long? LongOrNull(this SqliteDataReader reader, int column) => reader.IsDBNull(column) ? null : reader.GetInt64(column);

    public static double? NumberOrNull(this SqliteDataReader reader, int column) => reader.IsDBNull(column) ? null : reader.GetDouble(column);
}
