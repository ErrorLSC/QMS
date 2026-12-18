using System.Globalization;
using DuckDB.NET.Data;
using Microsoft.Data.Sqlite;
using Polars.CSharp;
using Polars.NET.Core.Exceptions;
using Pl = Polars.CSharp.Polars;

namespace QMS.Core.Storage;

public sealed record ImportedTable(string Name, long Rows, int Columns);

/// <summary>
/// Copies every table of the warehouse's SQLite database, which is only read, into a new DuckDB file with real types.
/// Nothing is converted quietly: a value its column's type cannot hold stops the import, and each cell is compared
/// afterwards. The file appears under its name only when all of that went well. Views are left out: what they compute
/// belongs in Polars.
/// </summary>
public static class SqliteImport
{
    private const string TimestampFormat = "yyyy-MM-dd HH:mm:ss";

    /// <exception cref="IOException"><paramref name="targetPath"/> exists and <paramref name="replace"/> is false.</exception>
    /// <exception cref="InvalidDataException">A value does not fit its column's type, or a cell differs after the copy.</exception>
    public static IReadOnlyList<ImportedTable> Run(string sourcePath, string targetPath, bool replace = false)
    {
        if (File.Exists(targetPath) && !replace)
            throw new IOException($"{targetPath} exists: importing would discard what was written to it since.");

        string draft = targetPath + ".importing";
        DeleteDatabase(draft);
        try
        {
            using SqliteConnection source = Open(sourcePath);

            IReadOnlyList<SourceTable> tables = SourceTable.ReadAll(source);
            using (var target = new DuckDbAdbc(draft))
            {
                foreach (SourceTable table in tables) Copy(source, target, table);
            }

            ImportedTable[] imported = [.. Verify(source, draft, tables)];
            File.Move(draft, targetPath, overwrite: true);
            return imported;
        }
        finally
        {
            DeleteDatabase(draft);
        }
    }

    /// <summary>The warehouse's SQLite database, opened read-only.</summary>
    internal static SqliteConnection Open(string sourcePath)
    {
        SqliteConnection source = new(new SqliteConnectionStringBuilder
        {
            DataSource = sourcePath,
            Mode = SqliteOpenMode.ReadOnly,
            Pooling = false,
        }.ToString());
        source.Open();
        return source;
    }

    private static void Copy(SqliteConnection source, DuckDbAdbc target, SourceTable table)
    {
        target.Execute(CreateTable(table));
        using DataFrame typed = Typed(source, table);
        if (!typed.IsEmpty) target.Append(table.Name, typed);
    }

    /// <summary>A table's rows in their stored order, each column of its type: what is stored checked first, the types after.</summary>
    internal static DataFrame Typed(SqliteConnection source, SourceTable table)
    {
        CheckStorage(source, table);
        using DataFrame raw = Read(source, table);
        DataFrame typed = WithTypes(table, raw);
        try { CheckTypes(table, typed); }
        catch
        {
            typed.Dispose();
            throw;
        }
        return typed;
    }

    /// <summary>
    /// SQLite types values, not columns, while its ADO.NET provider types a column by its first row and then converts:
    /// 2.75 below an integer is read as 2, text as 0. So what is stored is checked before anything is read.
    /// </summary>
    private static void CheckStorage(SqliteConnection source, SourceTable table)
    {
        foreach (SourceColumn column in table.Columns)
        {
            string allowed = column.Kind switch
            {
                ColumnKind.BigInt => "'integer'",
                ColumnKind.Double => "'real', 'integer'",
                _ => "'text'",
            };
            using var command = source.CreateCommand();
            command.CommandText = $"""
                SELECT count(*), min(typeof({Sql.Name(column.Name)})) FROM {Sql.Name(table.Name)}
                WHERE typeof({Sql.Name(column.Name)}) NOT IN ('null', {allowed})
                """;
            using var reader = command.ExecuteReader();
            reader.Read();
            if (reader.GetInt64(0) is var misfits and > 0)
                throw new InvalidDataException($"{table.Name}.{column.Name} is to be {column.Kind}, but {misfits} of its values are stored as {reader.GetString(1)}.");
        }
    }

    /// <summary>
    /// The rows in their stored order. The provider takes a column's type from the first row (a null one leaves an
    /// expression a blob), so a row of the right types goes first and is cut off again.
    /// </summary>
    private static DataFrame Read(SqliteConnection source, SourceTable table)
    {
        using var command = source.CreateCommand();
        command.CommandText = $"""
            SELECT {string.Join(", ", table.Columns.Select(c => $"{Sample(c.Kind)} AS {Sql.Name(c.Name)}"))}
            UNION ALL
            SELECT * FROM (SELECT {string.Join(", ", table.Columns.Select(Selected))} FROM {Sql.Name(table.Name)} ORDER BY rowid)
            """;
        using var reader = command.ExecuteReader();
        using DataFrame rows = DataFrame.ReadDatabase(reader);
        return rows.Slice(1);

        static string Sample(ColumnKind kind) => kind switch
        {
            ColumnKind.BigInt => "0",
            ColumnKind.Double => "0.0",
            _ => "''",
        };

        // Integers stored among reals are read as reals.
        static string Selected(SourceColumn c) => c.Kind is ColumnKind.Double ? $"CAST({Sql.Name(c.Name)} AS REAL)" : Sql.Name(c.Name);
    }

    private static DataFrame WithTypes(SourceTable table, DataFrame raw)
    {
        try { return raw.Select([.. table.Columns.Select(c => (IntoExprColumn)Typed(c))]); }
        catch (PolarsException e) { throw new InvalidDataException($"Table {table.Name}: {e.Message}", e); }
    }

    private static Expr Typed(SourceColumn column) => column.Kind switch
    {
        ColumnKind.Timestamp when column.Widened => Pl.Col(column.Name).Str.ToDate("%Y-%m-%d", strict: true).Cast(DataType.Datetime()),
        ColumnKind.Date => Pl.Col(column.Name).Str.ToDate("%Y-%m-%d", strict: true),
        ColumnKind.Timestamp => Pl.Col(column.Name).Str.ToDatetime("%Y-%m-%d %H:%M:%S", strict: true),
        _ => Pl.Col(column.Name),
    };

    private static void CheckTypes(SourceTable table, DataFrame frame)
    {
        using PolarsSchema schema = frame.Schema;
        foreach (SourceColumn column in table.Columns)
        {
            string expected = column.Kind switch
            {
                ColumnKind.Varchar => "str",
                ColumnKind.BigInt => "i64",
                ColumnKind.Double => "f64",
                ColumnKind.Date => "date",
                _ => "datetime[μs]",
            };
            string actual = schema[column.Name].ToString();
            if (actual != expected) throw new InvalidDataException($"{table.Name}.{column.Name} was read as {actual}, not {expected}.");
        }
    }

    private static string CreateTable(SourceTable table)
    {
        IEnumerable<string> parts = table.Columns.Select(c =>
            $"{Sql.Name(c.Name)} {c.Kind.ToString().ToUpperInvariant()}{(c.NotNull ? " NOT NULL" : "")}{(c.Default is { } value ? $" DEFAULT {value}" : "")}");
        if (table.PrimaryKey.Count > 0) parts = parts.Append($"PRIMARY KEY ({string.Join(", ", table.PrimaryKey.Select(Sql.Name))})");
        return $"CREATE TABLE {Sql.Name(table.Name)} ({string.Join(", ", parts)})";
    }

    /// <summary>Compares every cell of both databases through their ADO.NET providers: neither Polars nor ADBC has a part in it.</summary>
    private static IEnumerable<ImportedTable> Verify(SqliteConnection source, string targetPath, IReadOnlyList<SourceTable> tables)
    {
        using var target = new DuckDBConnection($"Data Source={targetPath};ACCESS_MODE=READ_ONLY");
        target.Open();
        foreach (SourceTable table in tables)
        {
            using var actualCommand = target.CreateCommand();
            actualCommand.CommandText = $"SELECT {string.Join(", ", table.Columns.Select(c => Sql.Name(c.Name)))} FROM {Sql.Name(table.Name)} ORDER BY rowid";
            using var actual = actualCommand.ExecuteReader();
            yield return new(table.Name, Compare(source, table, actual), table.Columns.Count);
        }
    }

    /// <summary>
    /// Compares every cell of a table with <paramref name="actual"/>, which reads its columns in their order and its rows
    /// in the order stored, through the providers' own readers.
    /// </summary>
    /// <returns>The rows compared.</returns>
    /// <exception cref="InvalidDataException">The rows differ in number, or a cell differs.</exception>
    internal static long Compare(SqliteConnection source, SourceTable table, System.Data.Common.DbDataReader actual)
    {
        using var expectedCommand = source.CreateCommand();
        expectedCommand.CommandText = $"SELECT {string.Join(", ", table.Columns.Select(c => Sql.Name(c.Name)))} FROM {Sql.Name(table.Name)} ORDER BY rowid";
        using var expected = expectedCommand.ExecuteReader();

        long row = 0;
        while (true)
        {
            bool more = expected.Read();
            if (more != actual.Read()) throw new InvalidDataException($"{table.Name} has another number of rows than its source, from row {row} on.");
            if (!more) break;
            for (int i = 0; i < table.Columns.Count; i++)
            {
                object was = expected.GetValue(i), now = actual.GetValue(i);
                if (!Same(was, now, table.Columns[i].Widened)) throw new InvalidDataException($"{table.Name}.{table.Columns[i].Name}, row {row}: '{was}' became '{now}'.");
            }
            row++;
        }
        return row;
    }

    private static bool Same(object was, object now, bool widened) => (was, now) switch
    {
        (DBNull, DBNull) => true,
        (string a, string b) => a == b,
        (string a, DateOnly b) => a == b.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture),
        (string a, DateTime b) when !widened && b.TimeOfDay == TimeSpan.Zero && a.Length == 10 => a == b.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture),
        (string a, DateTime b) when widened => $"{a} 00:00:00" == b.ToString(TimestampFormat, CultureInfo.InvariantCulture),
        (string a, DateTime b) => a == b.ToString(TimestampFormat, CultureInfo.InvariantCulture),
        (long a, long b) => a == b,
        (long a, double b) => a == b,
        (double a, double b) => BitConverter.DoubleToInt64Bits(a) == BitConverter.DoubleToInt64Bits(b),
        _ => false,
    };

    private static void DeleteDatabase(string path)
    {
        File.Delete(path);
        File.Delete(path + ".wal");
    }
}
