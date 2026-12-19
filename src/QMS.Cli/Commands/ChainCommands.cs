using System.CommandLine;
using QMS.Core.Changes;
using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.Fcl;
using QMS.Core.Planning;
using QMS.Core.LeadTime;
using QMS.Core.Storage;
using Spectre.Console;

namespace QMS.Cli.Commands;

/// <summary>What a step wrote to a table: its rows (where it replaces the table), and those new, changed and removed.</summary>
internal sealed record Written(string Table, long? Rows, long New, long Changed, long? Removed, string? Note = null);

/// <summary>The import and the chain: each step writes its tables, and `run` does them all in order.</summary>
internal static class ChainCommands
{
    internal sealed record Step(string Name, string Description, Func<ITableStore, DateOnly, QmsConfig, IEnumerable<Written>> Work);

    private static readonly Step[] Steps =
    [
        new("classify", "Classifies each item's weekly demand and how active it is (ITEM_DEMAND_TYPE, its changes logged).", (db, asOf, _) => Classify(db, asOf)),
        new("forecast", "Forecasts each item by the method of its demand type (ITEM_FORECAST).", (db, asOf, config) =>
        {
            var (added, changed) = ForecastTable.Update(db, asOf, config.ForecastParams);
            return [new Written(ForecastTable.Name, null, added, changed, null)];
        }),
        new("leadtime", "Measures lead times from the deliveries: transport, prepare, modes, preferences, behaviour, freight (six tables).", (db, asOf, _) =>
            LeadTimeTables.Update(db, asOf).Tables.Select(t => Replaced(t.Table, t.Replaced))),
        new("safety", "Sets each item's safety stock by its type and service level, over the lead time of the route it is planned by (ITEM_SAFETY).", (db, asOf, config) =>
        {
            var (added, changed) = SafetyTable.Update(db, asOf, config.SafetyParams, config.ForecastParams, config.CargoRules);
            return [new Written(SafetyTable.Name, null, added, changed, null)];
        }),
        new("eta", "Predicts when each open PO line arrives, by the lead times stored (PO_ETA_RECOMMENDATION).", (db, asOf, _) =>
            [Replaced(EtaTable.Name, EtaTable.Update(db, asOf))]),
        new("mrp", "SmartMRP: what to order, from whom, by sea or by air (SMART_MRP_ORDERS, one PO line a row); what cannot be bought or comes late, and why (PLAN_EXCEPTIONS, PLAN_EXCEPTION_CAUSES); the demand by what the plan before committed (DEMAND_NETTING); which supply meets which demand (PEGGING); what supply commits to the forecast, week by week (RETURN_TO_FORECAST); the orders proposed to the planners (PROPOSED_ORDERS); the flights of goods that never fly, for someone to approve (BLOCKED_FLIGHTS); what a piece of each item weighs and takes up (ITEM_CARGO).", (db, asOf, config) =>
        {
            MrpRun run = MrpTable.Update(db, asOf, config.MrpParams, config.ForecastParams, config.CargoRules, config.RtfParams, config.NettingParams, config.Fleet);
            return [Replaced(MrpTable.Name, run.Orders, "PO lines"), Replaced(PlanExceptions.Name, run.Exceptions, "symptoms"), Replaced(PlanExceptions.Causes, run.Causes, "their causes"),
                Replaced(Netting.Name, run.Netted, "item weeks"), Replaced(Pegging.Name, run.Pegs, "pegs"), Replaced(ReturnToForecast.Name, run.Rtf, "item weeks"),
                Replaced(ProposedOrders.Name, run.Proposed, "lines for the planners"), Replaced(Flights.Name, run.Flights, "flights only an approval can order"), Replaced(Cargo.Name, run.Cargo, "items' weights and volumes"),
                Replaced(QMS.Core.Network.Transfers.Name, run.Transfers, "lines from warehouse to warehouse")];
        }),
        new("inventory", "The plan's calendar, and the ETAs coming in and the forecast going out over the planning horizon, by its buckets (PLAN_CALENDAR, INVENTORY_PLAN).", (db, asOf, config) =>
            Inventory(db, asOf, config)),
        new("alerts", "What was ordered week by week (DEMAND_PULSE); the items ordered far more or far less than in any four weeks of the year before, and whether order history is missing (DEMAND_ALERTS).", (db, asOf, config) =>
        {
            var (pulse, alerts) = DemandAlerts.Update(db, asOf, config.CargoRules);
            return [Replaced(DemandAlerts.Pulse, pulse, "weeks by warehouse and line"), Replaced(DemandAlerts.Name, alerts, "surges, drops, gaps in the data")];
        }),
    ];

    /// <summary>The names of the chain's steps, in the order they run.</summary>
    public static IReadOnlyList<string> Names => [.. Steps.Select(s => s.Name)];

    public static IEnumerable<Command> All()
    {
        foreach (Step step in Steps)
        {
            Argument<DateOnly> asOf = Cli.AsOf();
            Option<FileInfo?> config = Cli.Config();
            Command command = new(step.Name, step.Description) { asOf, config };
            command.SetAction(parsed =>
            {
                DateOnly day = parsed.GetValue(asOf);
                QmsConfig file = QmsConfig.Find(parsed.GetValue(config));
                Cli.Title($"qms {step.Name}", $"as of {day:yyyy-MM-dd}");
                LakeStore store = Stores.Open(file, day);
                Show(Cli.Spin($"{step.Name}…", () => step.Work(store, day, file).ToList()));
                return Finish(store, file);
            });
            yield return command;
        }
        yield return Consolidate();
        yield return Run();
    }

    private static Command Consolidate()
    {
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
            asOf, hub, box, domestic, horizon, safety, config,
        };
        command.SetAction(parsed =>
        {
            DateOnly day = parsed.GetValue(asOf);
            QmsConfig file = QmsConfig.Find(parsed.GetValue(config));
            ConsolidationSettings settings = file.ConsolidationSettings(
                parsed.GetValue(hub), parsed.GetValue(box), parsed.GetValue(domestic), parsed.GetValue(horizon), parsed.GetValue(safety)) with { Agreed = Stores.Agreed(file) };
            Cli.Title("qms consolidate", $"as of {day:yyyy-MM-dd}{(settings.Hub == null ? "" : ", all through " + settings.Hub)}");
            if (file.Source != null) Cli.Note($"Settings from {file.Source}.");
            LakeStore store = Stores.Open(file, day);
            TableReplacement replaced, open, proposed, lanes;
            ConsolidationPlan plan;
            try { (replaced, open, proposed, lanes, plan) = Cli.Spin("Projecting MRP and sizing the lots…", () => ConsolidationTable.Update(store, day, settings)); }
            catch (ArgumentException e)
            {
                AnsiConsole.MarkupLine($"[red]{Markup.Escape(e.Message)}[/]");
                return 1;
            }
            ShowShipments(plan);
            Show([Replaced(Consolidation.Name, replaced, "PO lines over the horizon"), Replaced(Consolidation.OpenName, open, "PO lines not shipped yet"),
                Replaced(Loading.Lanes, lanes, "vendors' sea charges"), Replaced(ProposedOrders.Name, proposed, "lines for the planners, those replaced with them")]);
            return Finish(store, file);
        });
        return command;
    }

    private static void ShowShipments(ConsolidationPlan plan)
    {
        Table table = Cli.Table("Sailings", "Vendor", "Week of", "Open PO t", "New t", "of it early", "ordered now", "Boxes", "Freight");
        var sailings = plan.Lines.Select(l => (l.VendorCode, l.ShipWeekStart, l.WeekBoxes, l.WeekFreight))
            .Concat(plan.Open.Where(o => o.ShipWeekStart != null).Select(o => (o.VendorCode, ShipWeekStart: o.ShipWeekStart!.Value, o.WeekBoxes, o.WeekFreight)))
            .DistinctBy(w => (w.VendorCode, w.ShipWeekStart)).OrderBy(w => w.VendorCode, StringComparer.Ordinal).ThenBy(w => w.ShipWeekStart);
        static string Tonnes(double kg) => kg == 0 ? "" : $"{kg / 1000:N1}";
        foreach (var w in sailings)
        {
            List<ConsolidationLine> lines = [.. plan.Lines.Where(l => l.VendorCode == w.VendorCode && l.ShipWeekStart == w.ShipWeekStart)];
            table.AddRow(
                Markup.Escape(w.VendorCode), $"{w.ShipWeekStart:yyyy-MM-dd}", Tonnes(plan.Open.Where(o => o.VendorCode == w.VendorCode && o.ShipWeekStart == w.ShipWeekStart).Sum(o => o.Kg)),
                Tonnes(lines.Sum(l => l.Kg)), Tonnes(lines.Where(l => l.Plan == Consolidation.Pulled).Sum(l => l.Kg)),
                Tonnes(lines.Where(l => l.OrderWeek == 0).Sum(l => l.Kg)), $"{w.WeekBoxes:N0}", w.WeekFreight is double f ? $"{f:N0}" : "[grey]-[/]");
        }
        AnsiConsole.Write(table);
        Cli.Note("Only what is ordered now is to be ordered; the rest is planned again next week. Ready dates are estimates: the vendor confirms what shares a box.");
        List<OpenCargoLine> stuck = [.. plan.Open.Where(o => o.State == Consolidation.Stuck)];
        foreach (OpenCargoLine o in stuck)
            AnsiConsole.MarkupLine(
                $"[yellow]Not counted on: PO {Markup.Escape(o.PONUM)} line {Markup.Escape(o.POLINE)}, {o.Quantity:N0} of {Markup.Escape(o.ITEMNUM)} ({o.Kg:N0} kg), ordered {o.POEntryDate:yyyy-MM-dd}, should have been ready {o.ReadyDate:yyyy-MM-dd}: ask the vendor.[/]");
    }

    /// <summary>The consolidation as a step of `run`: by the settings file's [consolidation], after mrp.</summary>
    private static Step ConsolidateStep(ConsolidationSettings settings) =>
        new("consolidate", "After mrp: the consolidated lines shipped by box or LCL (CONSOLIDATION_ORDERS), with the PO lines not shipped yet (CONSOLIDATION_OPEN_PO).", (db, asOf, config) =>
        {
            var (replaced, open, proposed, lanes, _) = ConsolidationTable.Update(db, asOf, settings);
            return [Replaced(Consolidation.Name, replaced, "PO lines over the horizon"), Replaced(Consolidation.OpenName, open, "PO lines not shipped yet"),
                Replaced(Loading.Lanes, lanes, "vendors' sea charges"), Replaced(ProposedOrders.Name, proposed, "lines for the planners, those replaced with them")];
        });

    private static Command Run()
    {
        Argument<DateOnly> asOf = Cli.AsOf();
        Option<string> from = new("--from") { Description = "start at this step, the ones before as they are" };
        from.AcceptOnlyFromAmong([.. Steps.Select(s => s.Name), "consolidate"]);
        Option<FileInfo?> config = Cli.Config();
        Command command = new(
            "run",
            $"Runs the chain in order ({string.Join(", ", Steps.Select(s => s.Name))}), writing each step's tables; consolidate after mrp where the settings have [consolidation].")
        {
            asOf, from, config,
        };
        command.SetAction(parsed =>
        {
            DateOnly day = parsed.GetValue(asOf);
            string? start = parsed.GetValue(from);
            QmsConfig file = QmsConfig.Find(parsed.GetValue(config));
            Step[] steps = [.. Chain(file).SkipWhile(s => start != null && s.Name != start)];
            Cli.Title("qms run", $"as of {day:yyyy-MM-dd}, {steps.Length} steps");
            Cli.Note(file.Source == null
                ? $"No settings file: consolidate does not run (copy qms.sample.toml to {QmsConfig.DefaultFile})."
                : $"Settings from {file.Source}{(file.Consolidation == null ? "; no [consolidation]: consolidate does not run" : "")}.");
            LakeStore store = Stores.Open(file, day);
            if (store.Inactive.Count > 0) Cli.Note($"{store.Inactive.Count} inactive items are left out (qms item list).");
            Show(RunSteps(steps, store, file));
            int done = Finish(store, file);
            Stores.WarnPending(file);
            Stores.WarnEnding(file, day);
            return done;
        });
        return command;
    }

    /// <summary>The whole chain of the settings, in order: consolidate after mrp where they have [consolidation].</summary>
    internal static List<Step> Chain(QmsConfig file)
    {
        List<Step> chain = [.. Steps];
        if (file.Consolidation != null) chain.Insert(chain.FindIndex(s => s.Name == "mrp") + 1, ConsolidateStep(file.ConsolidationSettings() with { Agreed = Stores.Agreed(file) }));
        return chain;
    }

    /// <summary>Runs <paramref name="steps"/> on the store as of its day, a line a step as each is done.</summary>
    internal static List<Written> RunSteps(IReadOnlyList<Step> steps, LakeStore store, QmsConfig file)
    {
        List<Written> written = [];
        AnsiConsole.Status().Spinner(Spinner.Known.Dots).SpinnerStyle(Style.Parse("cyan")).Start("Starting…", context =>
        {
            foreach (var (step, i) in steps.Select((s, i) => (s, i + 1)))
            {
                context.Status($"[cyan]{i}/{steps.Count}[/] {step.Name}…");
                var started = System.Diagnostics.Stopwatch.StartNew();
                List<Written> rows = [.. step.Work(store, store.AsOf, file)];
                written.AddRange(rows);
                AnsiConsole.MarkupLine($"[green]✔[/] {step.Name,-9}[grey]{started.Elapsed.TotalSeconds,6:0.0} s  {Markup.Escape(string.Join(", ", rows.Select(r => r.Table)))}[/]");
            }
        });
        return written;
    }

    /// <summary>After a run on the lake: the days it read, and its draft published unless plans are reviewed, or its history is in doubt.</summary>
    /// <returns>The exit code: 1 where the plan was to be published and is held.</returns>
    private static int Finish(LakeStore lake, QmsConfig file)
    {
        if (lake.DaysRead.Count > 0)
            Cli.Note("Read from the lake as of " + string.Join(", ", lake.DaysRead
                .GroupBy(d => d.Value)
                .Select(g => $"{(g.Key is DateOnly d ? d == PlanLake.SeedDay ? "the seed" : d.ToString("yyyy-MM-dd") : "nothing yet")}: {string.Join(", ", g.Select(t => t.Key.ToLowerInvariant()))}")) + ".");
        bool held = ReleaseCommands.Held(lake, file);
        if (lake.Lake.Review)
        {
            Cli.Note($"The plans wait in the draft: qms lake diff {lake.AsOf:yyyy-MM-dd}, then publish or discard.");
            return 0;
        }
        if (held) return 1;
        List<string> published = lake.Publish();
        Cli.Note($"Published {published.Count} tables of the lake, tagged {PlanLake.Tag(lake.AsOf)}.");
        return 0;
    }

    private static IEnumerable<Written> Classify(ITableStore db, DateOnly asOf)
    {
        using TableDelta delta = DemandTypeTable.Update(db, asOf, DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified));
        return [new Written(DemandTypeTable.Name, null, delta.New.Height, delta.Changed.Height, null, $"{delta.Log.Height:N0} changes logged")];
    }

    private static IEnumerable<Written> Inventory(ITableStore db, DateOnly asOf, QmsConfig config)
    {
        InventoryPlanRun run = InventoryPlan.Update(db, asOf, config.ForecastParams, config.CalendarSettings);
        string beyond = run.EtasBeyond == 0 ? "" : $"{run.EtasBeyond:N0} ETAs after the horizon ({run.HorizonEnd:yyyy-MM-dd}, the last {run.LastEta:yyyy-MM-dd}) left out";
        return [Replaced(PlanCalendar.Name, run.Calendar, $"days, partial weeks from {config.CalendarSettings.WeekStart}"), Replaced(InventoryPlan.Name, run.Plan, beyond)];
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
