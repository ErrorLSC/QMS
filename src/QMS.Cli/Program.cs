using System.Globalization;
using QMS.Core.Changes;
using QMS.Core.Demand;
using QMS.Core.Storage;

switch (args)
{
    case ["import", var source, var target, .. var options] when options is [] or ["--replace"]:
        var tables = SqliteImport.Run(source, target, replace: options.Length > 0);
        foreach (var table in tables) Console.WriteLine($"{table.Name,-32}{table.Rows,10:N0} rows{table.Columns,5} columns");
        Console.WriteLine($"{tables.Count} tables, {tables.Sum(t => t.Rows):N0} rows; every cell compared with the source.");
        return 0;
    // The as-of date is asked for, not assumed: with today's, old data would look like months without demand.
    case ["classify", var path, var day] when File.Exists(path) && DateOnly.TryParseExact(day, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out DateOnly asOf):
        using (var database = new DuckDbAdbc(path))
        using (TableDelta delta = DemandTypeTable.Update(database, asOf, DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified)))
            Console.WriteLine($"{DemandTypeTable.Name}: {delta.New.Height:N0} rows new, {delta.Changed.Height:N0} changed; {delta.Log.Height:N0} changes logged.");
        return 0;
    case ["forecast", var path, var day] when File.Exists(path) && DateOnly.TryParseExact(day, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out DateOnly asOf):
        using (var database = new DuckDbAdbc(path))
        {
            var (added, changed) = ForecastTable.Update(database, asOf);
            Console.WriteLine($"{ForecastTable.Name}: {added:N0} rows new, {changed:N0} changed.");
        }
        return 0;
    case ["safety", var path, var day] when File.Exists(path) && DateOnly.TryParseExact(day, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out DateOnly asOf):
        using (var database = new DuckDbAdbc(path))
        {
            var (added, changed) = SafetyTable.Update(database, asOf);
            Console.WriteLine($"{SafetyTable.Name}: {added:N0} rows new, {changed:N0} changed.");
        }
        return 0;
    case ["mrp", var path, var day] when File.Exists(path) && DateOnly.TryParseExact(day, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out DateOnly asOf):
        using (var database = new DuckDbAdbc(path))
            Console.WriteLine($"{MrpTable.Name}: {MrpTable.Update(database, asOf):N0} static orders.");
        return 0;
    default:
        Console.Error.WriteLine("""
            Usage: qms import <source.db> <target.duckdb> [--replace]
                   qms classify <database.duckdb> <as-of date, yyyy-MM-dd>
                   qms forecast <database.duckdb> <as-of date, yyyy-MM-dd>   (by the classification stored)
                   qms safety <database.duckdb> <as-of date, yyyy-MM-dd>     (by the classification stored)
                   qms mrp <database.duckdb> <as-of date, yyyy-MM-dd>        (by the classification and safety stock stored)
            """);
        return 2;
}
