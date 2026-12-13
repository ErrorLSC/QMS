using QMS.Core.Storage;

switch (args)
{
    case ["import", var source, var target, .. var options] when options is [] or ["--replace"]:
        var tables = SqliteImport.Run(source, target, replace: options.Length > 0);
        foreach (var table in tables) Console.WriteLine($"{table.Name,-32}{table.Rows,10:N0} rows{table.Columns,5} columns");
        Console.WriteLine($"{tables.Count} tables, {tables.Sum(t => t.Rows):N0} rows; every cell compared with the source.");
        return 0;
    default:
        Console.Error.WriteLine("Usage: qms import <source.db> <target.duckdb> [--replace]");
        return 2;
}
