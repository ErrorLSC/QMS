using Polars.CSharp;
using static Polars.CSharp.Polars;

namespace QMS.Core.Storage;

/// <summary>
/// The plans kept in a local lake: each output table of the chain as an Apache Iceberg table under <see cref="Root"/>,
/// partitioned by the day it was planned as of (<see cref="Day"/>). A day planned again replaces that day's rows; the
/// other days stay, and every write is a snapshot of its own (time travel).
/// </summary>
public sealed class PlanLake(string root)
{
    /// <summary>The column every output table has: the day it was planned as of.</summary>
    public const string Day = "CalcDate";

    public string Root { get; } = Path.GetFullPath(root);

    /// <summary>Where a table of the database lies in the lake: its name in lower case.</summary>
    public string Location(string table) => Path.Combine(Root, table.ToLowerInvariant());

    /// <summary>
    /// Puts <paramref name="rows"/>, all planned as of <paramref name="asOf"/>, in place of that day's rows of the
    /// table, which is made (partitioned by the day) if it is not there. No rows leave the day empty.
    /// </summary>
    /// <returns>The rows written.</returns>
    public long Write(string table, DataFrame rows, DateOnly asOf)
    {
        if (!rows.Columns.Contains(Day))
            throw new ArgumentException($"{table} has no {Day} column: the lake keeps each table by the day it was planned as of.", nameof(rows));
        using DataFrame others = rows.Filter(Col(Day) != Lit(asOf));
        if (others.Height > 0)
            throw new ArgumentException($"{table} has {others.Height} rows not planned as of {asOf:yyyy-MM-dd}.", nameof(rows));

        string location = Location(table);
        if (Directory.Exists(Path.Combine(location, "metadata")))
            rows.WriteIceberg(location, IcebergSaveMode.Overwrite, overwriteWhere: Col(Day) == Lit(asOf));
        else
            rows.WriteIceberg(location, partitionBy: [IcebergPartitionField.Identity(Day)]);
        return rows.Height;
    }

    /// <summary>Copies a table of <paramref name="database"/> to the lake as planned as of <paramref name="asOf"/>.</summary>
    public long Publish(DuckDbAdbc database, string table, DateOnly asOf)
    {
        using DataFrame rows = database.Query($"SELECT * FROM {table}");
        return Write(table, rows, asOf);
    }

    /// <summary>The rows of a table planned as of <paramref name="asOf"/>, as the lake has them now.</summary>
    public DataFrame Read(string table, DateOnly asOf)
    {
        using LazyFrame scan = LazyFrame.ScanIceberg(Location(table));
        return scan.Filter(Col(Day) == Lit(asOf)).Collect();
    }
}
