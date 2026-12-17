using System.Globalization;
using QMS.Core.Changes;
using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.LeadTime;
using QMS.Core.Route;
using Polars.CSharp.Linq;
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
        {
            var (statics, dynamics) = MrpTable.Update(database, asOf);
            Console.WriteLine($"{MrpTable.Name}: {statics:N0} static orders, {dynamics:N0} dynamic.");
        }
        return 0;
    // Measures the chain at a cut every four weeks from the first, against the data up to the last day. Writes nothing.
    case ["backtest", var path, var first, var last, .. var options] when options is [] or ["--methods"] && File.Exists(path)
        && DateOnly.TryParseExact(first, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out DateOnly firstCut) && firstCut.DayOfWeek == DayOfWeek.Sunday
        && DateOnly.TryParseExact(last, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out DateOnly dataEnd):
        using (var database = new DuckDbAdbc(path))
        {
            using var lines = database.Query(DemandHistory.Lines);
            using var replacements = database.Query("SELECT ITEMNUM_PARENT, ITEMNUM_CHILD, TYPE, USING_EXISTING FROM DPS");
            using var items = database.Query("SELECT ITEMNUM, RPFLAG FROM IIM");
            using var costs = database.Query("SELECT ITEMNUM, ISCST FROM IIM");
            using var warehouseItems = database.Query("SELECT ITEMNUM, Warehouse, WLEAD, WSAFE FROM IWI");
            BacktestData data = new(
                lines.AsQueryable<DemandLine>(), replacements.AsQueryable<Replacement>(), items.AsQueryable<ItemMaster>(), costs.AsQueryable<ItemCost>(),
                warehouseItems.AsQueryable<WarehouseItem>());
            DateOnly[] cuts = [.. Enumerable.Range(0, int.MaxValue).Select(i => firstCut.AddDays(28 * i)).TakeWhile(c => c < dataEnd)];
            if (options is ["--methods"])
            {
                (string, BacktestSettings)[] methods =
                [
                    ("Steady", new() { ForecastMethod = "Steady Demand" }),
                    ("Median", new() { ForecastMethod = "Steady Demand", Forecast = new() { SteadyQuantile = 0.5 } }),
                    ("Croston", new() { ForecastMethod = "Intermittent Demand" }),
                    ("TSB", new() { ForecastMethod = DemandForecast.Tsb, Forecast = new() { TsbBeta = 0.2 } }),
                    ("Burst", new() { ForecastMethod = "Burst Demand" }),
                    ("Trend", new() { ForecastMethod = "Trended Demand" }),
                    ("Season", new() { ForecastMethod = "Seasonal Demand" }),
                    ("Mean", new() { ForecastMethod = "Weighted Mean" }),
                ];
                List<MethodScore> scores = Backtest.CompareMethods(data, cuts, dataEnd, methods);
                string[] names = [.. scores.Select(s => s.Method).Distinct()];
                Console.WriteLine($"{cuts.Length} cuts, {cuts[0]:yyyy-MM-dd} to {cuts[^1]:yyyy-MM-dd}. Each method forecasts every item (Steady: weighted 0.6 quantile; Median: 0.5; TSB: beta 0.2;");
                Console.WriteLine("Mean: weighted mean; Naive: mean of the last 13 weeks). By each item's own type, Dormant and Inactive apart (idle).\n");
                foreach (var (title, measure) in new (string, Func<MethodScore, double?>)[] { ("WAPE", s => s.Wape), ("Bias", s => s.Bias) })
                {
                    Console.WriteLine($"{title,-30}{"Rows",8}{"Actual",9}" + string.Concat(names.Select(n => $"{n,9}")));
                    foreach (var group in scores.GroupBy(s => s.Group).OrderBy(g => g.Key))
                    {
                        MethodScore any = group.First();
                        Console.WriteLine($"{group.Key,-30}{any.Rows,8:N0}{any.Actual,9:N0}"
                            + string.Concat(names.Select(n => $"{(group.FirstOrDefault(s => s.Method == n) is MethodScore score ? measure(score) : null),9:P0}")));
                    }
                    Console.WriteLine();
                }
                return 0;
            }
            using var rows = Backtest.Run(data, cuts, dataEnd);
            Console.WriteLine($"{cuts.Length} cuts, {cuts[0]:yyyy-MM-dd} to {cuts[^1]:yyyy-MM-dd}; {rows.Height:N0} items measured, each over its lead time.");
            Console.WriteLine("Items per cut: " + string.Join(", ", Backtest.PerCut(rows.AsQueryable<BacktestRow>()).Select(c => $"{c.Cut:MM-dd} {c.Rows:N0}")));
            Console.WriteLine("Master data (lead times, costs, replacements) are today's. Errors and stock relative to the actual demand.\n");
            Print("Demand type", Backtest.Summary(rows.AsQueryable<BacktestRow>()));
            Print("Service level", Backtest.ByServiceLevel(rows.AsQueryable<BacktestRow>()));
        }
        return 0;

        static void Print(string title, IEnumerable<BacktestSummary> summary)
        {
            Console.WriteLine($"{title,-22}{"Rows",8}{"Actual",12}{"WAPE",8}{"Bias",8}{"Naive",8}{"Stocked",9}{"Covered",9}{"Target",8}{"Stock",8}");
            foreach (BacktestSummary s in summary)
                Console.WriteLine($"{s.Group,-22}{s.Rows,8:N0}{s.Actual,12:N0}{s.Wape,8:P0}{s.Bias,8:P0}{s.NaiveWape,8:P0}{s.Stocked,9:N0}{s.Coverage,9:P1}{s.TargetService,8:P1}{s.StockToDemand,8:P0}");
            Console.WriteLine();
        }
    case ["eta", var path, var day] when File.Exists(path) && DateOnly.TryParseExact(day, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out DateOnly asOf):
        using (var database = new DuckDbAdbc(path))
        {
            TableReplacement replaced = EtaTable.Update(database, asOf);
            Console.WriteLine($"{EtaTable.Name}: {replaced.Rows:N0} rows, {replaced.New:N0} new, {replaced.Changed:N0} changed; {replaced.Removed:N0} removed.");
        }
        return 0;
    case ["virtual", var path, var day] when File.Exists(path) && DateOnly.TryParseExact(day, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out DateOnly asOf):
        using (var database = new DuckDbAdbc(path))
        {
            TableReplacement replaced = VirtualTransactions.Update(database, asOf);
            Console.WriteLine($"{VirtualTransactions.Name}: {replaced.Rows:N0} rows, {replaced.New:N0} new, {replaced.Changed:N0} changed; {replaced.Removed:N0} removed.");
        }
        return 0;
    case ["route", var path, var day] when File.Exists(path) && DateOnly.TryParseExact(day, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out DateOnly asOf):
        using (var database = new DuckDbAdbc(path))
        {
            TableReplacement replaced = RouteTable.Update(database, asOf);
            Console.WriteLine($"{RouteTable.Name}: {replaced.Rows:N0} rows, {replaced.New:N0} new, {replaced.Changed:N0} changed; {replaced.Removed:N0} removed.");
        }
        return 0;
    // Plays the weeks again with each shipping policy. Writes nothing.
    case ["simulate", var path, var first, var last, .. var options] when options is [] or ["--scale-safety"] && File.Exists(path)
        && DateOnly.TryParseExact(first, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out DateOnly firstCut) && firstCut.DayOfWeek == DayOfWeek.Sunday
        && DateOnly.TryParseExact(last, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out DateOnly dataEnd):
        using (var database = new DuckDbAdbc(path))
        {
            using var lines = database.Query(DemandHistory.Lines);
            using var replacements = database.Query("SELECT ITEMNUM_PARENT, ITEMNUM_CHILD, TYPE, USING_EXISTING FROM DPS");
            using var items = database.Query("SELECT ITEMNUM, RPFLAG FROM IIM");
            using var costs = database.Query("SELECT ITEMNUM, ISCST FROM IIM");
            using var warehouseItems = database.Query("SELECT ITEMNUM, Warehouse, WLEAD, WSAFE FROM IWI");
            using var orderings = database.Query("SELECT ITEMNUM, Warehouse, WLEAD, WSAFE, MOQ, WLOTS FROM IWI");
            using var preferences = database.Query($"SELECT * FROM {LeadTimeTables.Preferences}");
            using var prepare = database.Query($"SELECT * FROM {LeadTimeTables.Prepare}");
            using var weights = database.Query("SELECT ITEMNUM, IVEND, NETWEIGHT_KG FROM IIM");
            using var transport = database.Query($"SELECT * FROM {LeadTimeTables.Transport}");
            using var vendors = database.Query("SELECT VendorCode, TransportMode, TransportLeadTimeDays FROM VENDOR_MASTER WHERE IS_ACTIVE = 'Y'");
            BacktestData data = new(
                lines.AsQueryable<DemandLine>(), replacements.AsQueryable<Replacement>(), items.AsQueryable<ItemMaster>(), costs.AsQueryable<ItemCost>(),
                warehouseItems.AsQueryable<WarehouseItem>());
            RouteMasters masters = new(
                preferences.AsQueryable<TransportPreference>(), weights.AsQueryable<ItemWeight>(), transport.AsQueryable<TransportStats>(),
                vendors.AsQueryable<VendorLeadTime>(), prepare.AsQueryable<PrepareStats>(), warehouseItems.AsQueryable<WarehouseItem>());
            const int warmup = 13;
            List<PolicyOutcome> outcomes = RouteSimulation.Run(data, masters, orderings.AsQueryable<WarehouseOrdering>(), firstCut, dataEnd, warmup, cut => Console.Error.Write($"\r{cut:yyyy-MM-dd}"), scaleSafety: options is ["--scale-safety"]);
            Console.Error.WriteLine();
            Console.WriteLine($"{outcomes[0].Items:N0} items with a sea route and another; {outcomes[0].Weeks} weeks measured after {warmup} of warm-up.");
            Console.WriteLine("Forecast: forecast at some cut; on demand: never, ordered as customers order.");
            Console.WriteLine("Lead times and freight are today's tables'; orders arrive at the 60th percentile.");
            Console.WriteLine(options is ["--scale-safety"] ? "Safety stock for each policy's planning lead time (x sqrt of its weeks over IWI's).\n" : "Safety stock for IWI's lead time.\n");
            Console.WriteLine($"{"Items",-20}{"Policy",-10}{"Fill",8}{"Short",10}{"On hand",10}{"Sea",7}{"Other",7}{"Sea kg",9}{"Freight/kg",13}{"Base",12}{"Unknown",9}");
            foreach (PolicyOutcome o in outcomes)
                Console.WriteLine($"{$"{o.Group} ({o.Items:N0})",-20}{o.Policy,-10}{o.FillRate,8:P1}{o.ShortUnitWeeks,10:N0}{o.OnHandUnitWeeks / Math.Max(o.Weeks, 1),10:N0}{o.SeaShipments,7:N0}{o.FastShipments,7:N0}{o.SeaShare,9:P0}{o.FreightPerKg,13:N0}{o.FreightBase,12:N0}{o.UnknownFreight,9:N0}");
        }
        return 0;
    case ["leadtime", var path, var day] when File.Exists(path) && DateOnly.TryParseExact(day, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out DateOnly asOf):
        using (var database = new DuckDbAdbc(path))
            foreach (var (name, replaced) in LeadTimeTables.Update(database, asOf).Tables)
                Console.WriteLine($"{name}: {replaced.Rows:N0} rows, {replaced.New:N0} new, {replaced.Changed:N0} changed; {replaced.Removed:N0} removed.");
        return 0;
    default:
        Console.Error.WriteLine("""
            Usage: qms import <source.db> <target.duckdb> [--replace]
                   qms classify <database.duckdb> <as-of date, yyyy-MM-dd>
                   qms forecast <database.duckdb> <as-of date, yyyy-MM-dd>   (by the classification stored)
                   qms safety <database.duckdb> <as-of date, yyyy-MM-dd>     (by the classification stored)
                   qms leadtime <database.duckdb> <as-of date, yyyy-MM-dd>   (from the deliveries)
                   qms mrp <database.duckdb> <as-of date, yyyy-MM-dd>        (by the classification, safety stock and lead times stored)
                   qms eta <database.duckdb> <as-of date, yyyy-MM-dd>        (the open PO lines, by the lead times stored)
                   qms virtual <database.duckdb> <as-of date, yyyy-MM-dd>    (the ETAs and the forecast, week by week)
                   qms route <database.duckdb> <as-of date, yyyy-MM-dd>      (the routes of the static MRP orders, by the movements stored)
                   qms simulate <database.duckdb> <first cut, a Sunday> <last day of the data> [--scale-safety]   (each shipping policy played again; writes nothing)
                   qms backtest <database.duckdb> <first cut, a Sunday> <last day of the data> [--methods]   (a cut every four weeks; writes nothing)
            """);
        return 2;
}
