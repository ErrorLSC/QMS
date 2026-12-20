using QMS.Core.Runs;
using System.CommandLine;
using System.Globalization;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.LeadTime;
using QMS.Core.Route;
using Spectre.Console;

namespace QMS.Cli.Commands;

/// <summary>qms backtest: the chain at cuts of the past, set against the demand that came, and what its methods compare as.</summary>
internal static class BacktestCommand
{
    public static Command Create()
    {
        Argument<DateOnly> first = Cli.Date("first-cut", "the first cut; then one every four weeks", sunday: true);
        Argument<DateOnly> last = Cli.Date("data-end", "the last day of the data");
        Option<string> compare = new("--compare", "-c")
        {
            Description = "methods: every forecast method on every item; ml: the learnt forecast's feature sets; "
                + "safety: forecast mixes and safety-stock scales, fitted on the early cuts and judged on the late; "
                + "trended: forecasts and safety-stock formulas for trended demand; "
                + "netting: the forecast as it is, and consumed by the orders known at the cut (the net forecast and those orders)",
            HelpName = "what",
        };
        compare.AcceptOnlyFromAmong("methods", "ml", "safety", "trended", "netting");
        Option<string> lead = new("--lead")
        {
            Description = "route: each item over the lead time of the route it is planned by at the cut (from the deliveries up to it); iwi: IWI's, as it was then",
            DefaultValueFactory = _ => "route",
        };
        lead.AcceptOnlyFromAmong("route", "iwi");
        Option<string?> demandDate = new("--demand-date")
        {
            Description = "the day the history counts demand on: ordered (LODTE) or requested (LRDTE); else the settings' ([forecast] demand_date). "
                + "Either is measured against the demand by the day wanted",
            HelpName = "day",
        };
        demandDate.AcceptOnlyFromAmong("ordered", "requested");
        Option<FileInfo?> config = Cli.Config();
        Command command = new("backtest", "Runs the chain at each cut on the data up to it, and sets forecast and safety stock against the demand that came.")
        {
            first, last, compare, lead, demandDate, config,
        };
        command.SetAction(parsed =>
        {
            QmsConfig file = QmsConfig.Find(parsed.GetValue(config));
            DateOnly firstCut = parsed.GetValue(first), dataEnd = parsed.GetValue(last);
            DateOnly[] cuts = [.. Enumerable.Range(0, int.MaxValue).Select(i => firstCut.AddDays(28 * i)).TakeWhile(c => c < dataEnd)];
            string? what = parsed.GetValue(compare);
            bool iwi = parsed.GetValue(lead) == "iwi";
            DemandDate? day = parsed.GetValue(demandDate) switch { "ordered" => DemandDate.Ordered, "requested" => DemandDate.Requested, _ => null };
            DemandDate basis = day ?? file.DemandDate;
            Cli.Title($"qms backtest{(what == null ? "" : " --compare " + what)}",
                $"{cuts.Length} cuts, {cuts[0]:yyyy-MM-dd} to {cuts[^1]:yyyy-MM-dd}, data to {dataEnd:yyyy-MM-dd}, lead times {(iwi ? "IWI's" : "the routes'")}, "
                + $"history by the day {(basis == DemandDate.Requested ? "wanted" : "ordered")}");
            using Inputs inputs = Cli.Spin("Reading the orders and master data…", () => new Inputs(file, iwi, basis));
            switch (what)
            {
                case "methods": Methods(inputs.Data, cuts, dataEnd); break;
                case "ml": Learnt(inputs.Data, cuts, dataEnd); break;
                case "safety": Safety(inputs.Data, cuts, dataEnd); break;
                case "trended": Trended(inputs.Data, cuts, dataEnd); break;
                case "netting": Netting(inputs.Data, cuts, dataEnd, file.ForecastParams); break;
                default: Chain(inputs.Data, cuts, dataEnd); break;
            }
            return 0;
        });
        return command;
    }

    private static void Chain(BacktestData data, DateOnly[] cuts, DateOnly dataEnd)
    {
        using DataFrame rows = Cli.Spin($"The chain at {cuts.Length} cuts…", () => Backtest.Run(data, cuts, dataEnd));
        IQueryable<BacktestRow> measured = rows.AsQueryable<BacktestRow>();
        AnsiConsole.MarkupLine($"[bold]{rows.Height:N0}[/] items measured, each over its lead time. Items per cut: [grey]"
            + string.Join(", ", Backtest.PerCut(measured).Select(c => $"{c.Cut:MM-dd} {c.Rows:N0}")) + "[/]");
        Cli.Note("Master data (lead times, costs, replacements) are today's. Errors and stock relative to the actual demand, by the day wanted.");
        AnsiConsole.MarkupLine("Of the actual demand, on order at the cut already (known orders, which forecast consumption will count): [grey]"
            + string.Join(", ", Backtest.KnownPerCut(measured).Select(c => $"{c.Cut:MM-dd} {c.Share:P1}")) + "[/]");
        Summary("By demand type", Backtest.Summary(measured));
        Summary("By service level aimed at", Backtest.ByServiceLevel(measured));
    }

    private static void Netting(BacktestData data, DateOnly[] cuts, DateOnly dataEnd, ForecastParams forecast)
    {
        foreach (var (name, consume) in new[] { ("The forecast as it is", false), ("Consumed by the known orders", true) })
        {
            using DataFrame rows = Cli.Spin($"{name}, {cuts.Length} cuts…", () => Backtest.Run(data, cuts, dataEnd, new() { Forecast = forecast, ConsumeForecast = consume }));
            Summary(name, Backtest.Summary(rows.AsQueryable<BacktestRow>()));
        }
        Cli.Note($"Consumed: what is planned over the lead time is the net forecast and the orders known at the cut wanted in it; "
            + $"{forecast.ConsumeBackwardWeeks} weeks back, {forecast.ConsumeForwardWeeks} forward"
            + (forecast.ConsumeOutlierShare is double share ? $", at most {share:P0} of a week by one order." : ", no limit to one order."));
    }

    private static void Summary(string title, IEnumerable<BacktestSummary> summary)
    {
        Table table = Cli.Table(title, "Group", "Rows", "Actual", "WAPE", "Bias", "Naive", "Stocked", "Covered", "Aim", "Stock");
        foreach (BacktestSummary s in summary)
        {
            string covered = s.Coverage == null ? "[grey]-[/]"
                : $"[{(s.Coverage >= s.TargetService ? "green" : s.Coverage >= s.TargetService - 0.03 ? "yellow" : "red")}]{s.Coverage:P1}[/]";
            string wape = s.Wape == null ? "[grey]-[/]" : $"[{(s.Wape <= s.NaiveWape ? "green" : "red")}]{s.Wape:P0}[/]";
            table.AddRow(
                s.Group == "All" ? "[bold]All[/]" : Markup.Escape(s.Group), $"{s.Rows:N0}", $"{s.Actual:N0}", wape, Cli.Percent(s.Bias), Cli.Percent(s.NaiveWape),
                $"{s.Stocked:N0}", covered, Cli.Percent(s.TargetService, "P1"), Cli.Percent(s.StockToDemand));
        }
        AnsiConsole.Write(table);
        Cli.Note("WAPE green where it beats the naive forecast (the mean of the last 13 weeks); covered green where it meets the aim.");
    }

    private static void Methods(BacktestData data, DateOnly[] cuts, DateOnly dataEnd)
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
            ("Mean", new() { ForecastMethod = DemandForecast.WeightedMean }),
            ("ML", new() { ForecastMethod = MlForecast.Method }),
        ];
        List<MethodScore> scores = Cli.Spin($"Every method at {cuts.Length} cuts…", () => Backtest.CompareMethods(data, cuts, dataEnd, methods));
        Cli.Note("Each method forecasts every item (Steady: weighted 0.6 quantile; Median: 0.5; TSB: beta 0.2; Mean: weighted mean; Naive: mean of the "
            + "last 13 weeks; ML: ML.NET FastTree (Tweedie), one model for all items, trained at each cut). By each item's own type, Dormant and Inactive apart (idle).");
        Scores(scores);
    }

    private static void Learnt(BacktestData data, DateOnly[] cuts, DateOnly dataEnd)
    {
        // Feature sets of the learnt forecast against the weighted mean, each on the active types only (cold starts 0).
        string[] drift = ["Cost", "Size", "Age", "Busy52"];
        (string, BacktestSettings)[] learnt =
        [
            ("Mean0", new() { ForecastMethod = DemandForecast.WeightedMean, ColdStartZero = true }),
            ("ML0", new() { ForecastMethod = MlForecast.Method, ColdStartZero = true }),
            ("ML0-2", new() { ForecastMethod = MlForecast.Method, ColdStartZero = true, Ml = new() { Without = drift[..2] } }),
            ("ML0-4", new() { ForecastMethod = MlForecast.Method, ColdStartZero = true, Ml = new() { Without = drift } }),
            ("ML0-4/8", new() { ForecastMethod = MlForecast.Method, ColdStartZero = true, Ml = new() { Without = drift, LabelWeeks = 8 } }),
        ];
        List<MethodScore> scores = Cli.Spin($"The learnt forecast at {cuts.Length} cuts, a model at each…", () => Backtest.CompareMethods(data, cuts, dataEnd, learnt));
        Cli.Note("Each method on the active types; Single, New, Dormant and Inactive items 0 (…0). Mean0: weighted mean; ML0: all features; "
            + "-2: without Cost, Size; -4: also without Age, Busy52; /8: learns the next 8 weeks, not 4.");
        Scores(scores);
    }

    /// <summary>The WAPE and bias of each method by group, the best WAPE of a row in green.</summary>
    private static void Scores(List<MethodScore> scores)
    {
        string[] names = [.. scores.Select(s => s.Method).Distinct()];
        foreach (var (title, measure) in new (string, Func<MethodScore, double?>)[] { ("WAPE", s => s.Wape), ("Bias", s => s.Bias) })
        {
            Table table = Cli.Table(title, ["Group", "Rows", "Actual", .. names]);
            foreach (var group in scores.GroupBy(s => s.Group).OrderBy(g => g.Key))
            {
                MethodScore any = group.First();
                double?[] values = [.. names.Select(n => group.FirstOrDefault(s => s.Method == n) is MethodScore score ? measure(score) : null)];
                double? best = title == "WAPE" ? values.Where(v => v != null).Min() : values.Where(v => v != null).MinBy(v => Math.Abs(v!.Value));
                table.AddRow([
                    group.Key.StartsWith("All") ? $"[bold]{Markup.Escape(group.Key)}[/]" : Markup.Escape(group.Key), $"{any.Rows:N0}", $"{any.Actual:N0}",
                    .. values.Select(v => v == null ? "[grey]-[/]" : v == best ? $"[bold green]{v:P0}[/]" : $"{v:P0}")]);
            }
            AnsiConsole.Write(table);
        }
        Cli.Note("Green: the row's best (WAPE the least, bias the nearest 0).");
    }

    private static void Safety(BacktestData data, DateOnly[] cuts, DateOnly dataEnd)
    {
        // Forecast mixes by type, each with the formula's safety stock scaled: fitted on the early cuts, judged on the late.
        const string steady = "Steady Demand", intermittent = "Intermittent Demand", mean = DemandForecast.WeightedMean;
        ForecastParams own = new() { MethodsByType = new Dictionary<string, string>() };
        SafetyParams formula = new() { Scale = 1 }; // measured from the formula as it is, whatever the default scale
        SafetyParams sizes = formula with { MethodsByType = new Dictionary<string, string> { ["Trended Demand"] = steady } }; // intermittent stock by its own formula
        SafetyParams python = formula with { MethodsByType = new Dictionary<string, string>() }; // each type its own formula
        (string Name, string Note, BacktestSettings Settings)[] mixes =
        [
            ("Own", "each type's own (as Python)", new() { Forecast = own, Safety = python }),
            ("#20", "all active types the weighted mean", new() { MethodsByType = new[] { steady, intermittent, "Seasonal Demand", "Trended Demand", "Burst Demand" }.ToDictionary(t => t, _ => mean), Forecast = own, Safety = python }),
            ("S", "steady and trended the weighted mean (trended stock by steady's formula), the rest their own (intermittent: Croston, stock by the demands' sizes); the default before W", new() { Safety = sizes }),
            ("W", "as S, intermittent stock by steady's formula too, the deviation of the weeks; the default", new() { Safety = formula }),
            ("W+TSB", "as W, intermittent TSB (beta 0.1)", new() { MethodsByType = new Dictionary<string, string> { [intermittent] = DemandForecast.Tsb }, Safety = formula }),
            ("W+TSB.2", "as W+TSB, beta 0.2", new() { MethodsByType = new Dictionary<string, string> { [intermittent] = DemandForecast.Tsb }, Forecast = new() { TsbBeta = 0.2 }, Safety = formula }),
        ];
        DateOnly split = cuts[cuts.Length / 2];
        List<(string Name, DataFrame Rows, Dictionary<string, double> Scales, DataFrame Scaled, double One, DataFrame ScaledOnce)> runs = [];
        try
        {
            foreach (var (name, note, settings) in mixes)
            {
                DataFrame mixRows = Cli.Spin($"{name}: {note}…", () => Backtest.Run(data, cuts, dataEnd, settings));
                Dictionary<string, double> scales = Backtest.ScalesByType(mixRows.AsQueryable<BacktestRow>().Where(r => r.Cut < split));
                double one = Backtest.ScaleFor(mixRows.AsQueryable<BacktestRow>().Where(r => r.Cut < split)) ?? 1;
                if (name == "W") Cli.Note($"W, one scale fitted on all {cuts.Length} cuts: ×{Backtest.ScaleFor(mixRows.AsQueryable<BacktestRow>()):0.00} (the default: ×{new SafetyParams().Scale:0.00})");
                runs.Add((name, mixRows, scales, Backtest.ScaledByType(mixRows.AsQueryable<BacktestRow>(), scales).ToDataFrame(),
                    one, Backtest.Scaled(mixRows.AsQueryable<BacktestRow>(), one).ToDataFrame()));
            }
            ShowSafety(cuts, split, [.. mixes.Select(m => (m.Name, m.Note))],
                [.. runs.Select(r => (r.Name, r.Rows.AsQueryable<BacktestRow>(), r.Scales, r.Scaled.AsQueryable<BacktestRow>(), r.One, r.ScaledOnce.AsQueryable<BacktestRow>()))]);
        }
        finally
        {
            foreach (var run in runs) { run.Rows.Dispose(); run.Scaled.Dispose(); run.ScaledOnce.Dispose(); }
        }
    }

    private static void Trended(BacktestData data, DateOnly[] cuts, DateOnly dataEnd)
    {
        // Each forecast with each safety-stock formula, on the items classified Trended at a cut; the formula unscaled.
        const string trended = "Trended Demand";
        (string Name, string? Method)[] forecasts = [("Line", null), ("Mean", DemandForecast.WeightedMean), ("Croston", "Intermittent Demand")];
        (string Name, string? Method)[] formulas = [("Trend", null), ("Steady", "Steady Demand"), ("Intermittent", "Intermittent Demand")];
        double[] aims = [0.80, 0.85, 0.90];
        Table table = Cli.Table("Trended demand, all cuts: forecast × safety stock", "Forecast", "Safety stock", "Rows", "WAPE", "Bias", "Covered", "Aim", "Stock", "F+S");
        table.Columns[1].LeftAligned();
        foreach (double aim in aims) table.AddColumn(new TableColumn($"[bold]F+S at[/]\n{aim:P0}").RightAligned());
        foreach (var (forecastName, forecastMethod) in forecasts)
            foreach (var (formulaName, formulaMethod) in formulas)
            {
                BacktestSettings settings = new()
                {
                    MethodsByType = forecastMethod == null ? null : new Dictionary<string, string> { [trended] = forecastMethod },
                    Safety = new() { Scale = 1, MethodsByType = formulaMethod == null ? new Dictionary<string, string>() : new Dictionary<string, string> { [trended] = formulaMethod } },
                };
                using DataFrame rows = Cli.Spin($"{forecastName} forecast, {formulaName} safety stock…", () => Backtest.Run(data, cuts, dataEnd, settings));
                IQueryable<BacktestRow> mine = rows.AsQueryable<BacktestRow>().Where(r => r.DemandType == trended);
                var x = (
                    from r in mine
                    group r by 1 into g
                    let actual = g.Sum(r => r.Actual)
                    select new
                    {
                        Rows = g.Count(),
                        Wape = g.Sum(r => Math.Abs(r.Forecast - r.Actual)) / actual,
                        Bias = g.Sum(r => r.Forecast - r.Actual) / actual,
                        Covered = g.Average(r => r.Covered ? 1.0 : 0.0),
                        Aim = g.Average(r => r.ServiceLevel ?? 0),
                        Stock = g.Sum(r => r.SafetyStock) / actual,
                        Cover = (g.Sum(r => r.Forecast) + g.Sum(r => r.SafetyStock)) / actual,
                    }).Single();
                List<string> cells = [forecastName, formulaName, $"{x.Rows}", $"{x.Wape:P0}", $"{x.Bias:P0}",
                    $"[{(x.Covered >= x.Aim ? "green" : x.Covered >= x.Aim - 0.03 ? "yellow" : "red")}]{x.Covered:P1}[/]", $"{x.Aim:P1}", $"{x.Stock:P0}", $"{x.Cover:P0}"];
                foreach (double aim in aims)
                {
                    double? scale = Backtest.ScaleFor(mine, aim);
                    var cost = scale == null ? null : Backtest.Scaled(mine, scale.Value)
                        .GroupBy(r => 1).Select(g => new { Cover = (g.Sum(r => r.Forecast) + g.Sum(r => r.SafetyStock)) / g.Sum(r => r.Actual) }).Single();
                    cells.Add(cost == null ? "-" : $"{cost.Cover:P0} [grey]×{scale:0.00}[/]");
                }
                table.AddRow([.. cells]);
            }
        AnsiConsole.Write(table);
        Cli.Note("All cuts together: too few rows to split. F+S at a coverage: the stock scaled until the rows are covered that often (described, not fitted).");
    }

    private static void ShowSafety(DateOnly[] cuts, DateOnly split, (string Name, string Note)[] mixes,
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

        Cli.Note("By the routes' lead times, an early cut judges few items: those whose deliveries had begun. Judge the scales with --lead iwi too.");
        Table scales = Cli.Table("Scales fitted on the early cuts", ["Mix", "One for all", .. types.Select(t => t.Replace(" Demand", ""))]);
        foreach (var run in runs) scales.AddRow([run.Name, $"×{run.One:0.00}", .. types.Select(t => run.Scales.TryGetValue(t, out double k) ? $"×{k:0.00}" : "-")]);
        AnsiConsole.Write(scales);

        foreach (string kind in (string[])["All", .. types])
        {
            Table table = Cli.Table($"{kind}, late cuts", "Mix", "Aim");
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
        Table price = Cli.Table("F+S the late cuts needed for a coverage, the stock scaled", "Mix");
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
}
