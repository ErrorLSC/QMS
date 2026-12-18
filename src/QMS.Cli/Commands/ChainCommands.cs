using System.CommandLine;
using QMS.Core.Changes;
using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.Fcl;
using QMS.Core.LeadTime;
using QMS.Core.Storage;
using Spectre.Console;

namespace QMS.Cli.Commands;

/// <summary>What a step wrote to a table: its rows (where it replaces the table), and those new, changed and removed.</summary>
internal sealed record Written(string Table, long? Rows, long New, long Changed, long? Removed, string? Note = null);

/// <summary>The import and the chain: each step writes its tables, and `run` does them all in order.</summary>
internal static class ChainCommands
{
    private sealed record Step(string Name, string Description, Func<ITableStore, DateOnly, QmsConfig, IEnumerable<Written>> Work);

    private static readonly Step[] Steps =
    [
        new("classify", "Classifies each item's weekly demand and how active it is (ITEM_DEMAND_TYPE, its changes logged).", (db, asOf, _) => Classify(db, asOf)),
        new("forecast", "Forecasts each item by the method of its demand type (ITEM_FORECAST).", (db, asOf, config) =>
        {
            var (added, changed) = ForecastTable.Update(db, asOf, config.ForecastParams);
            return [new Written(ForecastTable.Name, null, added, changed, null)];
        }),
        new("safety", "Sets each item's safety stock by its type and service level (ITEM_SAFETY).", (db, asOf, config) =>
        {
            var (added, changed) = SafetyTable.Update(db, asOf, config.SafetyParams, config.ForecastParams);
            return [new Written(SafetyTable.Name, null, added, changed, null)];
        }),
        new("leadtime", "Measures lead times from the deliveries: transport, prepare, modes, preferences, behaviour, freight (six tables).", (db, asOf, _) =>
            LeadTimeTables.Update(db, asOf).Tables.Select(t => Replaced(t.Table, t.Replaced))),
        new("eta", "Predicts when each open PO line arrives, by the lead times stored (PO_ETA_RECOMMENDATION).", (db, asOf, _) =>
            [Replaced(EtaTable.Name, EtaTable.Update(db, asOf))]),
        new("mrp", "SmartMRP: what to order, from whom, by sea or by air (SMART_MRP_ORDERS, one PO line a row).", (db, asOf, config) =>
            [Replaced(MrpTable.Name, MrpTable.Update(db, asOf, config.MrpParams, config.ForecastParams, config.CargoRules), "PO lines")]),
        new("virtual", "The ETAs coming in and the forecast going out, week by week (VIRTUAL_STOCK_TRANSACTION).", (db, asOf, config) =>
            [Replaced(VirtualTransactions.Name, VirtualTransactions.Update(db, asOf, config.ForecastParams))]),
    ];

    /// <summary>The names of the chain's steps, in the order they run.</summary>
    public static IReadOnlyList<string> Names => [.. Steps.Select(s => s.Name)];

    public static IEnumerable<Command> All()
    {
        yield return Import();
        foreach (Step step in Steps)
        {
            Argument<FileInfo> database = Cli.Database();
            Argument<DateOnly> asOf = Cli.AsOf();
            Option<FileInfo?> config = Cli.Config();
            Command command = new(step.Name, step.Description) { database, asOf, config };
            command.SetAction(parsed =>
            {
                FileInfo path = parsed.GetRequiredValue(database);
                DateOnly day = parsed.GetValue(asOf);
                QmsConfig file = QmsConfig.Find(parsed.GetValue(config));
                Cli.Title($"qms {step.Name}", $"{path.Name}, as of {day:yyyy-MM-dd}");
                using DuckDbStore db = new(path.FullName);
                ITableStore store = Store(db, file, day);
                Show(Cli.Spin($"{step.Name}…", () => WithLake(step.Work(store, day, file).ToList(), file, store, day)));
                Finish(store);
                return 0;
            });
            yield return command;
        }
        yield return Consolidate();
        yield return Run();
    }

    private static Command Consolidate()
    {
        Argument<FileInfo> database = Cli.Database();
        Argument<DateOnly> asOf = Cli.AsOf();
        Option<string?> hub = new("--hub") { Description = "the vendor every sea-only item ships through (its lane for all); else each item's own best", HelpName = "vendor" };
        Option<double?> box = new("--box-price") { Description = "yen a 20GP box; else what 7.5 t cost by the lane's LCL", HelpName = "yen" };
        Option<double?> domestic = new("--domestic") { Description = "yen a shipment for customs clearance and delivery in Japan (default 35,000)", HelpName = "yen" };
        Option<int?> horizon = new("--horizon") { Description = "weeks looked ahead (default 8)", HelpName = "weeks" };
        Option<double?> safety = new("--safety-scale") { Description = "the consolidated items' safety stock as a share of ITEM_SAFETY's (default 1)", HelpName = "x" };
        Option<FileInfo?> config = Cli.Config();
        Command command = new(
            "consolidate",
            $"After mrp: the sea-only lines MRP orders now and would order in the coming weeks, shipped by 20GP box or LCL, lines due later brought now to fill a box ({Consolidation.Name}).")
        {
            database, asOf, hub, box, domestic, horizon, safety, config,
        };
        command.SetAction(parsed =>
        {
            FileInfo path = parsed.GetRequiredValue(database);
            DateOnly day = parsed.GetValue(asOf);
            QmsConfig file = QmsConfig.Find(parsed.GetValue(config));
            ConsolidationSettings settings = file.ConsolidationSettings(
                parsed.GetValue(hub), parsed.GetValue(box), parsed.GetValue(domestic), parsed.GetValue(horizon), parsed.GetValue(safety));
            Cli.Title("qms consolidate", $"{path.Name}, as of {day:yyyy-MM-dd}{(settings.Hub == null ? "" : ", all through " + settings.Hub)}");
            if (file.Source != null) Cli.Note($"Settings from {file.Source}.");
            using DuckDbStore db = new(path.FullName);
            ITableStore store = Store(db, file, day);
            TableReplacement replaced;
            List<ConsolidationLine> lines;
            try { (replaced, lines) = Cli.Spin("Projecting MRP and sizing the lots…", () => ConsolidationTable.Update(store, day, settings)); }
            catch (ArgumentException e)
            {
                AnsiConsole.MarkupLine($"[red]{Markup.Escape(e.Message)}[/]");
                return 1;
            }
            ShowShipments(lines);
            Show(WithLake([Replaced(Consolidation.Name, replaced, "PO lines over the horizon")], file, store, day));
            Finish(store);
            return 0;
        });
        return command;
    }

    private static void ShowShipments(List<ConsolidationLine> lines)
    {
        Table table = Cli.Table("Shipments", "Vendor", "Week", "Lines", "Pulled", "t", "Boxes", "Freight");
        foreach (var g in lines.GroupBy(l => (l.VendorCode, l.ShipWeek)))
            table.AddRow(
                Markup.Escape(g.Key.VendorCode), g.Key.ShipWeek == 0 ? "[bold green]now[/]" : $"+{g.Key.ShipWeek}", $"{g.Count():N0}",
                $"{g.Count(l => l.Plan == Consolidation.Pulled):N0}", $"{g.Sum(l => l.Kg) / 1000:N1}", $"{g.First().WeekBoxes:N0}",
                g.First().WeekFreight is double f ? $"{f:N0}" : "[grey]-[/]");
        AnsiConsole.Write(table);
        Cli.Note("Only the week marked now is to be ordered; the rest is planned again next week.");
    }

    /// <summary>The consolidation as a step of `run`: by the settings file's [consolidation], after mrp.</summary>
    private static Step ConsolidateStep(ConsolidationSettings settings) =>
        new("consolidate", "After mrp: the consolidated lines shipped by box or LCL (CONSOLIDATION_ORDERS).", (db, asOf, config) =>
            [Replaced(Consolidation.Name, ConsolidationTable.Update(db, asOf, settings).Replaced, "PO lines over the horizon")]);

    /// <summary>
    /// What a step wrote, each table the lake keeps (<see cref="PlanTables"/>) copied to the settings' lake after it, its
    /// day replaced (to the draft under review); as it is without [lake].
    /// </summary>
    private static List<Written> WithLake(List<Written> written, QmsConfig config, ITableStore db, DateOnly asOf)
    {
        if (config.PlanLake is not PlanLake lake || db is LakeStore) return written;
        List<Written> all = [];
        foreach (Written w in written)
        {
            all.Add(w);
            if (PlanTables.Of(w.Table) == null) continue;
            long rows = lake.Copy(db, w.Table, asOf);
            all.Add(new Written($"lake/{w.Table.ToLowerInvariant()}", rows, 0, 0, null, $"Iceberg{(lake.Review ? " draft" : "")}, {asOf:yyyy-MM-dd} replaced"));
        }
        return all;
    }

    private static Command Import()
    {
        Argument<FileInfo> source = new Argument<FileInfo>("source") { Description = "the SQLite database to import, opened read-only", HelpName = "WHMaster.db" }.AcceptExistingOnly();
        Argument<FileInfo> target = new("target") { Description = "the DuckDB database to write", HelpName = "qms.duckdb" };
        Option<bool> replace = new("--replace") { Description = "replace the tables that are there already" };
        Command command = new("import", "Imports the SQLite source into DuckDB, every cell compared with the source.") { source, target, replace };
        command.SetAction(parsed =>
        {
            FileInfo from = parsed.GetRequiredValue(source), to = parsed.GetRequiredValue(target);
            Cli.Title("qms import", $"{from.Name} → {to.Name}");
            var tables = Cli.Spin("Importing and comparing every cell…", () => SqliteImport.Run(from.FullName, to.FullName, replace: parsed.GetValue(replace)));
            Table table = Cli.Table(null, "Table", "Rows", "Columns");
            foreach (var t in tables) table.AddRow(Markup.Escape(t.Name), $"{t.Rows:N0}", $"{t.Columns}");
            table.AddRow("[bold]All[/]", $"[bold]{tables.Sum(t => t.Rows):N0}[/]", "");
            AnsiConsole.Write(table);
            AnsiConsole.MarkupLine($"[green]✔[/] {tables.Count} tables; every cell compared with the source.");
            return 0;
        });
        return command;
    }

    private static Command Run()
    {
        Argument<FileInfo> database = Cli.Database();
        Argument<DateOnly> asOf = Cli.AsOf();
        Option<string> from = new("--from") { Description = "start at this step, the ones before as they are" };
        from.AcceptOnlyFromAmong([.. Steps.Select(s => s.Name), "consolidate"]);
        Option<FileInfo?> config = Cli.Config();
        Command command = new(
            "run",
            $"Runs the chain in order ({string.Join(", ", Steps.Select(s => s.Name))}), writing each step's tables; consolidate after mrp where the settings have [consolidation].")
        {
            database, asOf, from, config,
        };
        command.SetAction(parsed =>
        {
            FileInfo path = parsed.GetRequiredValue(database);
            DateOnly day = parsed.GetValue(asOf);
            string? start = parsed.GetValue(from);
            QmsConfig file = QmsConfig.Find(parsed.GetValue(config));
            List<Step> chain = [.. Steps];
            if (file.Consolidation != null) chain.Insert(chain.FindIndex(s => s.Name == "mrp") + 1, ConsolidateStep(file.ConsolidationSettings()));
            Step[] steps = [.. chain.SkipWhile(s => start != null && s.Name != start)];
            Cli.Title("qms run", $"{path.Name}, as of {day:yyyy-MM-dd}, {steps.Length} steps");
            Cli.Note(file.Source == null
                ? $"No settings file: consolidate does not run (copy qms.sample.toml to {QmsConfig.DefaultFile})."
                : $"Settings from {file.Source}{(file.Consolidation == null ? "; no [consolidation]: consolidate does not run" : "")}.");
            using DuckDbStore db = new(path.FullName);
            ITableStore store = Store(db, file, day);
            List<Written> written = [];
            AnsiConsole.Status().Spinner(Spinner.Known.Dots).SpinnerStyle(Style.Parse("cyan")).Start("Starting…", context =>
            {
                foreach (var (step, i) in steps.Select((s, i) => (s, i + 1)))
                {
                    context.Status($"[cyan]{i}/{steps.Length}[/] {step.Name}…");
                    var started = System.Diagnostics.Stopwatch.StartNew();
                    List<Written> rows = WithLake([.. step.Work(store, day, file)], file, store, day);
                    written.AddRange(rows);
                    AnsiConsole.MarkupLine($"[green]✔[/] {step.Name,-9}[grey]{started.Elapsed.TotalSeconds,6:0.0} s  {Markup.Escape(string.Join(", ", rows.Select(r => r.Table)))}[/]");
                }
            });
            Show(written);
            Finish(store);
            return 0;
        });
        return command;
    }

    /// <summary>
    /// Where a run reads and writes: the lake where the settings make it the plans' store ([lake] primary), the
    /// database's raw tables beside it; else the database.
    /// </summary>
    private static ITableStore Store(DuckDbStore db, QmsConfig config, DateOnly asOf) =>
        config.Lake?.Primary == true && config.PlanLake is PlanLake lake ? new LakeStore(lake, db, asOf) : db;

    /// <summary>After a run on the lake: the days it read, and its draft published unless plans are reviewed.</summary>
    private static void Finish(ITableStore store)
    {
        if (store is not LakeStore lake) return;
        if (lake.DaysRead.Count > 0)
            Cli.Note("Read from the lake as of " + string.Join(", ", lake.DaysRead
                .GroupBy(d => d.Value)
                .Select(g => $"{(g.Key is DateOnly d ? d == PlanLake.SeedDay ? "the seed" : d.ToString("yyyy-MM-dd") : "nothing yet")}: {string.Join(", ", g.Select(t => t.Key.ToLowerInvariant()))}")) + ".");
        if (lake.Lake.Review)
        {
            Cli.Note($"The plans wait in the draft: qms lake diff {lake.AsOf:yyyy-MM-dd}, then publish or discard.");
            return;
        }
        List<string> published = lake.Publish();
        Cli.Note($"Published {published.Count} tables of the lake, tagged {PlanLake.Tag(lake.AsOf)}.");
    }

    private static IEnumerable<Written> Classify(ITableStore db, DateOnly asOf)
    {
        using TableDelta delta = DemandTypeTable.Update(db, asOf, DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified));
        return [new Written(DemandTypeTable.Name, null, delta.New.Height, delta.Changed.Height, null, $"{delta.Log.Height:N0} changes logged")];
    }

    private static Written Replaced(string table, TableReplacement replaced, string? rows = null) =>
        new(table, replaced.Rows, replaced.New, replaced.Changed, replaced.Removed, rows);

    /// <summary>The tables written, with what changed: rows new in green, changed in yellow, removed in red.</summary>
    public static void Show(IEnumerable<Written> written)
    {
        Table table = Cli.Table(null, "Table", "Rows", "New", "Changed", "Removed", "");
        table.Columns[^1].LeftAligned();
        foreach (Written w in written)
            table.AddRow(
                Markup.Escape(w.Table),
                w.Rows == null ? "[grey]merged[/]" : $"{w.Rows:N0}",
                w.New == 0 ? "[grey]0[/]" : $"[green]{w.New:N0}[/]",
                w.Changed == 0 ? "[grey]0[/]" : $"[yellow]{w.Changed:N0}[/]",
                w.Removed == null ? "" : w.Removed == 0 ? "[grey]0[/]" : $"[red]{w.Removed:N0}[/]",
                $"[grey]{Markup.Escape(w.Note ?? "")}[/]");
        AnsiConsole.Write(table);
    }
}
