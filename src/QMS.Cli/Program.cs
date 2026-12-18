using System.Globalization;
using QMS.Core.Changes;
using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.LeadTime;
using QMS.Core.Route;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Storage;
using Spectre.Console;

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
            TableReplacement replaced = MrpTable.Update(database, asOf);
            Console.WriteLine($"{MrpTable.Name}: {replaced.Rows:N0} PO lines, {replaced.New:N0} new, {replaced.Changed:N0} changed; {replaced.Removed:N0} removed.");
        }
        return 0;
    // Measures the chain at a cut every four weeks from the first, against the data up to the last day. Writes nothing.
    case ["backtest", var path, var first, var last, .. var options] when options is [] or ["--methods"] or ["--ml"] or ["--safety"] && File.Exists(path)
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
            if (options is ["--safety"])
            {
                // Forecast mixes by type, each with the formula's safety stock scaled by type: fitted on the early cuts, judged on the late.
                const string steady = "Steady Demand", intermittent = "Intermittent Demand", mean = DemandForecast.WeightedMean;
                ForecastParams own = new() { MethodsByType = new Dictionary<string, string>() };
                SafetyParams formula = new() { Scale = 1 }; // measured from the formula as it is, whatever the default scale
                (string Name, string Note, BacktestSettings Settings)[] mixes =
                [
                    ("Own", "each type's own (as Python)", new() { Forecast = own, Safety = formula }),
                    ("#20", "all active types the weighted mean", new() { MethodsByType = new[] { steady, intermittent, "Seasonal Demand", "Trended Demand", "Burst Demand" }.ToDictionary(t => t, _ => mean), Forecast = own, Safety = formula }),
                    ("S", "steady the weighted mean, the rest their own (intermittent: Croston); the default", new() { Safety = formula }),
                    ("S+TSB", "as S, intermittent TSB (beta 0.1)", new() { MethodsByType = new Dictionary<string, string> { [intermittent] = DemandForecast.Tsb }, Safety = formula }),
                    ("S+TSB.2", "as S+TSB, beta 0.2", new() { MethodsByType = new Dictionary<string, string> { [intermittent] = DemandForecast.Tsb }, Forecast = new() { TsbBeta = 0.2 }, Safety = formula }),
                ];
                DateOnly split = cuts[cuts.Length / 2];
                List<(string Name, DataFrame Rows, Dictionary<string, double> Scales, DataFrame Scaled, double One, DataFrame ScaledOnce)> runs = [];
                try
                {
                    foreach (var (name, note, settings) in mixes)
                    {
                        DataFrame mixRows = AnsiConsole.Status().Start($"{name}: {note}…", _ => Backtest.Run(data, cuts, dataEnd, settings));
                        Dictionary<string, double> scales = Backtest.ScalesByType(mixRows.AsQueryable<BacktestRow>().Where(r => r.Cut < split));
                        double one = Backtest.ScaleFor(mixRows.AsQueryable<BacktestRow>().Where(r => r.Cut < split)) ?? 1;
                        if (name == "S") AnsiConsole.MarkupLine($"[grey]S, one scale fitted on all {cuts.Length} cuts: ×{Backtest.ScaleFor(mixRows.AsQueryable<BacktestRow>()):0.00}[/]");
                        runs.Add((name, mixRows, scales, Backtest.ScaledByType(mixRows.AsQueryable<BacktestRow>(), scales).ToDataFrame(),
                            one, Backtest.Scaled(mixRows.AsQueryable<BacktestRow>(), one).ToDataFrame()));
                    }
                    ShowSafety(cuts, split, mixes.Select(m => (m.Name, m.Note)).ToArray(), runs.Select(r => (r.Name, r.Rows.AsQueryable<BacktestRow>(), r.Scales, r.Scaled.AsQueryable<BacktestRow>(), r.One, r.ScaledOnce.AsQueryable<BacktestRow>())).ToArray());
                }
                finally
                {
                    foreach (var run in runs) { run.Rows.Dispose(); run.Scaled.Dispose(); run.ScaledOnce.Dispose(); }
                }
                return 0;
            }
            if (options is ["--ml"])
            {
                // Feature sets of the learnt forecast against the weighted mean, each on the active types only (cold starts 0).
                string[] drift = ["Cost", "Size", "Age", "Busy52"];
                (string, BacktestSettings)[] learnt =
                [
                    ("Mean0", new() { ForecastMethod = "Weighted Mean", ColdStartZero = true }),
                    ("ML0", new() { ForecastMethod = MlForecast.Method, ColdStartZero = true }),
                    ("ML0-2", new() { ForecastMethod = MlForecast.Method, ColdStartZero = true, Ml = new() { Without = drift[..2] } }),
                    ("ML0-4", new() { ForecastMethod = MlForecast.Method, ColdStartZero = true, Ml = new() { Without = drift } }),
                    ("ML0-4/8", new() { ForecastMethod = MlForecast.Method, ColdStartZero = true, Ml = new() { Without = drift, LabelWeeks = 8 } }),
                ];
                Console.WriteLine($"{cuts.Length} cuts, {cuts[0]:yyyy-MM-dd} to {cuts[^1]:yyyy-MM-dd}. Each method on the active types; Single, New, Dormant and Inactive items 0 (…0).");
                Console.WriteLine("Mean0: weighted mean; ML0: all features; -2: without Cost, Size; -4: also without Age, Busy52; /8: learns the next 8 weeks, not 4.\n");
                PrintScores(Backtest.CompareMethods(data, cuts, dataEnd, learnt));
                return 0;
            }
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
                    ("ML", new() { ForecastMethod = MlForecast.Method }),
                ];
                List<MethodScore> scores = Backtest.CompareMethods(data, cuts, dataEnd, methods);
                Console.WriteLine($"{cuts.Length} cuts, {cuts[0]:yyyy-MM-dd} to {cuts[^1]:yyyy-MM-dd}. Each method forecasts every item (Steady: weighted 0.6 quantile; Median: 0.5; TSB: beta 0.2;");
                Console.WriteLine("Mean: weighted mean; Naive: mean of the last 13 weeks; ML: ML.NET FastTree (Tweedie), one model for all items, trained at each cut).");
                Console.WriteLine("By each item's own type, Dormant and Inactive apart (idle).\n");
                PrintScores(scores);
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

        static void ShowSafety(DateOnly[] cuts, DateOnly split, (string Name, string Note)[] mixes,
            (string Name, IQueryable<BacktestRow> Rows, Dictionary<string, double> Scales, IQueryable<BacktestRow> Scaled, double One, IQueryable<BacktestRow> ScaledOnce)[] runs)
        {
            string[] types = ["Intermittent Demand", "Steady Demand", "Seasonal Demand", "Trended Demand"];
            AnsiConsole.Write(new Panel(new Markup(
                    $"{cuts.Length} cuts from {cuts[0]:yyyy-MM-dd}; the safety stock of each type scaled by the least factor that meets its aim on the "
                    + $"[bold]early[/] cuts (to {cuts[cuts.Length / 2 - 1]:yyyy-MM-dd}), judged on the [bold]late[/] ones (from {split:yyyy-MM-dd}).\n"
                    + string.Join("\n", mixes.Select(m => $"[bold]{m.Name}[/]: {Markup.Escape(m.Note)}")) + "\n"
                    + "Items with a safety stock. [bold]Covered[/]: the demand over the lead time stayed within forecast and stock, against the [bold]aim[/], "
                    + "their mean service level. [bold]F+S[/]: forecast and stock against that demand: what the cover costs."))
                .Header("[bold cyan] Forecast and safety stock: what the backtest says [/]").Border(BoxBorder.Rounded));

            Table scales = new Table().Border(TableBorder.Rounded).Title("[bold]Scales fitted on the early cuts[/]").AddColumn("[bold]Mix[/]")
                .AddColumn(new TableColumn("[bold]One for all[/]").RightAligned());
            foreach (string type in types) scales.AddColumn(new TableColumn($"[bold]{type.Replace(" Demand", "")}[/]").RightAligned());
            foreach (var run in runs) scales.AddRow([run.Name, $"×{run.One:0.00}", .. types.Select(t => run.Scales.TryGetValue(t, out double k) ? $"×{k:0.00}" : "-")]);
            AnsiConsole.Write(scales);

            foreach (string kind in (string[])["All", .. types])
            {
                Table table = new Table().Border(TableBorder.Rounded).Title($"[bold]{kind}, late cuts[/]").AddColumn("[bold]Mix[/]")
                    .AddColumn(new TableColumn("[bold]Aim[/]").RightAligned());
                foreach (string what in new[] { "unscaled", "one scale", "by type" })
                    foreach (string column in new[] { "covered", "F+S" })
                        table.AddColumn(new TableColumn($"[bold]{what}[/]\n{column}").RightAligned());
                foreach (var run in runs)
                {
                    List<string> cells = [run.Name];
                    bool first = true;
                    foreach (IQueryable<BacktestRow> measured in new[] { run.Rows, run.ScaledOnce, run.Scaled })
                    {
                        var x = (
                            from r in measured
                            where r.Cut >= split && r.ServiceLevel != null && (kind == "All" || r.DemandType == kind)
                            group r by 1 into g
                            let actual = g.Sum(r => r.Actual)
                            select new
                            {
                                Covered = g.Average(r => r.Covered ? 1.0 : 0.0),
                                Aim = g.Average(r => r.ServiceLevel!.Value),
                                Cover = actual > 0 ? (g.Sum(r => r.Forecast) + g.Sum(r => r.SafetyStock)) / actual : (double?)null,
                            }).ToList().FirstOrDefault();
                        if (first) cells.Add($"{x?.Aim:P1}");
                        first = false;
                        string colour = x == null ? "grey" : x.Covered >= x.Aim ? "green" : x.Covered >= x.Aim - 0.03 ? "yellow" : "red";
                        cells.AddRange([$"[{colour}]{x?.Covered:P1}[/]", $"{x?.Cover:P0}"]);
                    }
                    table.AddRow([.. cells]);
                }
                AnsiConsole.Write(table);
            }

            // The cost of covering as often, each mix's stock scaled to it on the late cuts: described, not fitted.
            double[] aims = [0.80, 0.85, 0.90];
            Table price = new Table().Border(TableBorder.Rounded).Title("[bold]F+S the late cuts needed for a coverage, the stock scaled[/]").AddColumn("[bold]Mix[/]");
            foreach (string kind in new[] { "All", "Intermittent Demand", "Steady Demand" })
                foreach (double aim in aims) price.AddColumn(new TableColumn($"[bold]{kind.Replace(" Demand", "")}[/]\n{aim:P0}").RightAligned());
            foreach (var run in runs)
            {
                List<string> cells = [run.Name];
                foreach (string kind in new[] { "All", "Intermittent Demand", "Steady Demand" })
                    foreach (double aim in aims)
                    {
                        IQueryable<BacktestRow> late = run.Rows.Where(r => r.Cut >= split && (kind == "All" || r.DemandType == kind));
                        double? scale = Backtest.ScaleFor(late, aim);
                        var cost = scale == null ? null : Backtest.Scaled(late, scale.Value).Where(r => r.ServiceLevel != null)
                            .GroupBy(r => 1).Select(g => new { Cover = (g.Sum(r => r.Forecast) + g.Sum(r => r.SafetyStock)) / g.Sum(r => r.Actual) }).Single();
                        cells.Add(cost == null ? "-" : $"{cost.Cover:P0}");
                    }
                price.AddRow([.. cells]);
            }
            AnsiConsole.Write(price);
        }

        static void PrintScores(List<MethodScore> scores)
        {
            string[] names = [.. scores.Select(s => s.Method).Distinct()];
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
        }

        static void Print(string title, IEnumerable<BacktestSummary> summary)
        {
            Console.WriteLine($"{title,-22}{"Rows",8}{"Actual",12}{"WAPE",8}{"Bias",8}{"Naive",8}{"Stocked",9}{"Covered",9}{"Target",8}{"Stock",8}");
            foreach (BacktestSummary s in summary)
                Console.WriteLine($"{s.Group,-22}{s.Rows,8:N0}{s.Actual,12:N0}{s.Wape,8:P0}{s.Bias,8:P0}{s.NaiveWape,8:P0}{s.Stocked,9:N0}{s.Coverage,9:P1}{s.TargetService,8:P1}{s.StockToDemand,8:P0}");
            Console.WriteLine();
        }
    // What the learnt forecast's features do: trained at the cut, tested on the weeks after it. Writes nothing.
    case ["explain", var path, var first, var last] when File.Exists(path)
        && DateOnly.TryParseExact(first, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out DateOnly cut) && cut.DayOfWeek == DayOfWeek.Sunday
        && DateOnly.TryParseExact(last, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out DateOnly dataEnd):
        using (var database = new DuckDbAdbc(path))
        {
            using var lines = database.Query(DemandHistory.Lines);
            using var replacements = database.Query("SELECT ITEMNUM_PARENT, ITEMNUM_CHILD, TYPE, USING_EXISTING FROM DPS");
            using var costs = database.Query("SELECT ITEMNUM, ISCST FROM IIM");
            MlExplanation explained = AnsiConsole.Status().Start("Training at the cut and shuffling each feature…", _ => MlForecast.Explain(
                lines.AsQueryable<DemandLine>(), replacements.AsQueryable<Replacement>(), costs.AsQueryable<ItemCost>(), cut, dataEnd));
            ShowExplanation(explained);
        }
        return 0;

        static void ShowExplanation(MlExplanation e)
        {
            Dictionary<string, string> meaning = new()
            {
                ["Sum1"] = "demand, last week",
                ["Sum4"] = "demand, 4 weeks",
                ["Sum13"] = "demand, 13 weeks",
                ["Sum26"] = "demand, 26 weeks",
                ["Busy13"] = "weeks ordered, /13",
                ["Busy52"] = "weeks ordered, /52",
                ["Age"] = "weeks since first",
                ["Idle"] = "weeks since last",
                ["Size"] = "mean order week",
                ["Weighted"] = "weighted mean",
                ["Cost"] = "unit cost",
            };
            AnsiConsole.Write(new Panel(new Markup(
                    $"Trained at [bold]{e.Cut:yyyy-MM-dd}[/] on [bold]{e.TrainingRows:N0}[/] samples; tested on [bold]{e.TestRows:N0}[/] after it, up to {e.Until:yyyy-MM-dd}.\n"
                    + $"Mean weekly demand {e.MeanLabel:0.000}. RMSE [bold]{e.Rmse:0.000}[/] (forecasting 0: {e.ZeroRmse:0.000}), "
                    + $"MAE [bold]{e.Mae:0.000}[/] (forecasting 0: {e.MeanLabel:0.000}).\n"
                    + "[grey]Each feature shuffled 3 times: the rise of the error is its importance. The model forecasts the mean, which RMSE "
                    + "scores; MAE rewards the median, 0 for most items. Gain: the trees' own share, learnt in training.[/]"))
                .Header("[bold cyan] ML forecast: what each feature does [/]").Border(BoxBorder.Rounded));

            Table table = new Table().Border(TableBorder.Rounded)
                .AddColumn(new TableColumn("[bold]#[/]").RightAligned())
                .AddColumn("[bold]Feature[/]")
                .AddColumn(new TableColumn("[bold]RMSE +[/]").RightAligned())
                .AddColumn("[bold]by RMSE[/]")
                .AddColumn(new TableColumn("[bold]MAE +[/]").RightAligned())
                .AddColumn(new TableColumn("[bold]Gain[/]").RightAligned());
            double top = Math.Max(e.Features.Max(f => f.RmseIncrease), 1e-12);
            foreach (var (f, rank) in e.Features.Select((f, i) => (f, i + 1)))
            {
                double rmse = f.RmseIncrease / e.Rmse, mae = f.MaeIncrease / e.Mae;
                string Colour(double share) => share >= 0.05 ? "green" : share >= 0.005 ? "yellow" : share > -0.005 ? "grey" : "red";
                int width = (int)Math.Round(Math.Max(f.RmseIncrease, 0) / top * 16);
                string name = meaning.GetValueOrDefault(f.Feature, f.Feature.StartsWith("Place") ? "warehouse " + f.Feature[6..] : "");
                table.AddRow(
                    $"{rank}",
                    $"[{Colour(rmse)}]{Markup.Escape(f.Feature),-8}[/] [grey]{Markup.Escape(name)}[/]",
                    $"[{Colour(rmse)}]{rmse:+0.0%;-0.0%}[/]",
                    $"[{Colour(rmse)}]{new string('█', width)}[/]",
                    $"[{Colour(mae)}]{mae:+0.0%;-0.0%}[/]",
                    $"{f.GainShare:0.0%}");
            }
            AnsiConsole.Write(table);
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
                   qms mrp <database.duckdb> <as-of date, yyyy-MM-dd>        (SmartMRP: by the classification, safety stock, ETAs and lead times stored)
                   qms eta <database.duckdb> <as-of date, yyyy-MM-dd>        (the open PO lines, by the lead times stored)
                   qms virtual <database.duckdb> <as-of date, yyyy-MM-dd>    (the ETAs and the forecast, week by week)
                   qms simulate <database.duckdb> <first cut, a Sunday> <last day of the data> [--scale-safety]   (each shipping policy played again; writes nothing)
                   qms explain <database.duckdb> <cut, a Sunday> <last day of the data>   (the learnt forecast's features; writes nothing)
                   qms backtest <database.duckdb> <first cut, a Sunday> <last day of the data> [--methods | --ml | --safety]   (a cut every four weeks; writes nothing)
            """);
        return 2;
}
