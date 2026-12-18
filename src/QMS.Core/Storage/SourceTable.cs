using System.Collections.Frozen;
using Microsoft.Data.Sqlite;

namespace QMS.Core.Storage;

/// <summary>The type a column of the warehouse is read as.</summary>
public enum ColumnKind { Varchar, BigInt, Double, Date, Timestamp }

/// <param name="Widened">The source holds dates where a timestamp is to be kept from now on: they become midnights.</param>
public sealed record SourceColumn(string Name, ColumnKind Kind, bool NotNull, string? Default, bool Widened = false);

/// <summary>A table of the SQLite database, with the type each column is read as.</summary>
public sealed record SourceTable(string Name, IReadOnlyList<SourceColumn> Columns, IReadOnlyList<string> PrimaryKey)
{
    /// <summary>
    /// SQLite has no date type: these are the TEXT columns that hold dates. They are named, not guessed from their
    /// content: IIM.IDSCE holds drawing numbers such as 1234-05-00.
    /// </summary>
    private static readonly FrozenSet<string> DateColumns = FrozenSet.Create(StringComparer.Ordinal,
        "LODTE", "LRDTE", "LSDTE", "ClassifyDate", "EvalStart", "EvalEnd", "LastUpdated", "LastUsedDate", "ForecastDate",
        "SafetyCalcDate", "CalcDate", "InvoiceDate", "TRANSFER_DATE");

    /// <summary>Columns whose content is not what the rules say.</summary>
    private static readonly FrozenDictionary<(string Table, string Column), ColumnKind> Exceptions =
        new Dictionary<(string, string), ColumnKind>
        {
            [("FORECAST_EVALUATION", "LastUpdated")] = ColumnKind.Timestamp,
            [("MRP_ORDERS", "NetRequirement")] = ColumnKind.Double, // declared INTEGER, most values have a fraction
        }.ToFrozenDictionary();

    /// <summary>
    /// The change logs. Their key has CHANGE_DATE in it: kept by the day, a second change of a value on one day would
    /// take the place of the first.
    /// </summary>
    private static readonly FrozenSet<string> Logs = FrozenSet.Create(StringComparer.Ordinal,
        "CHANGELOG_IIM", "CHANGELOG_ITEM_DEMANDTYPE", "CHANGELOG_IWI", "DEMANDCHANGELOG");

    public static IReadOnlyList<SourceTable> ReadAll(SqliteConnection source) =>
        [.. Rows(source, "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name", r => r.GetString(0))
            .Select(name => Read(source, name))];

    private static SourceTable Read(SqliteConnection source, string table)
    {
        var columns = Rows(source, $"PRAGMA table_info({Sql.Name(table)})", r => (
            Column: ColumnOf(table, r.GetString(1), r.GetString(2), r.GetBoolean(3), r.IsDBNull(4) ? null : r.GetString(4)),
            KeyPosition: r.GetInt32(5)));
        return new(table, [.. columns.Select(c => c.Column)],
            [.. columns.Where(c => c.KeyPosition > 0).OrderBy(c => c.KeyPosition).Select(c => c.Column.Name)]);
    }

    private static SourceColumn ColumnOf(string table, string column, string declared, bool notNull, string? byDefault)
    {
        bool widened = column == "CHANGE_DATE" && Logs.Contains(table);
        return new(column, widened ? ColumnKind.Timestamp : KindOf(table, column, declared), notNull, byDefault, widened);
    }

    private static ColumnKind KindOf(string table, string column, string declared) =>
        Exceptions.TryGetValue((table, column), out ColumnKind exception) ? exception : declared.ToUpperInvariant() switch
        {
            "DATE" => ColumnKind.Date,
            "TEXT" => DateColumns.Contains(column) ? ColumnKind.Date : ColumnKind.Varchar,
            "INTEGER" => ColumnKind.BigInt,
            "REAL" or "FLOAT" => ColumnKind.Double,
            _ => throw new NotSupportedException($"{table}.{column} is declared {declared}, which has no type here."),
        };

    private static List<T> Rows<T>(SqliteConnection source, string sql, Func<SqliteDataReader, T> map)
    {
        using var command = source.CreateCommand();
        command.CommandText = sql;
        using var reader = command.ExecuteReader();
        List<T> rows = [];
        while (reader.Read()) rows.Add(map(reader));
        return rows;
    }
}

internal static class Sql
{
    /// <summary>An identifier, quoted.</summary>
    public static string Name(string identifier) => $"\"{identifier.Replace("\"", "\"\"")}\"";
}
