using QMS.Core.Runs;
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

/// <summary>The import and the chain: each step writes its tables, and `run` does them all in order.</summary>
internal static class ChainCommands
{
    public static IEnumerable<Command> All()
    {
        foreach (ChainStep step in Chain.Steps)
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
                return LakeTurn.Take(file, LakeJobs.Plan, $"{day:yyyy-MM-dd}, {step.Name}", _ =>
                {
                    Show(Cli.Spin($"{step.Name}…", () => step.Work(store, day, file).ToList()));
                    PlanParameters.Record(store, [step.Name], file);
                    return Finish(store, file);
                }, day);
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
        Option<double?> container = new("--container-price") { Description = "yen a 20GP container; else what 7.5 t cost by the lane's LCL", HelpName = "yen" };
        Option<double?> domestic = new("--domestic") { Description = "yen a shipment for customs clearance and delivery in Japan (default 35,000)", HelpName = "yen" };
        Option<int?> horizon = new("--horizon") { Description = "weeks looked ahead (default 8)", HelpName = "weeks" };
        Option<double?> safety = new("--safety-scale") { Description = "the consolidated items' safety stock as a share of ITEM_SAFETY's (default 1)", HelpName = "x" };
        Option<FileInfo?> config = Cli.Config();
        Command command = new(
            "consolidate",
            $"After mrp: the sea-only lines MRP orders now and would order in the coming weeks, shipped by 20GP container or LCL, lines due later brought now to fill a container ({Consolidation.Name}).")
        {
            asOf, hub, container, domestic, horizon, safety, config,
        };
        command.SetAction(parsed =>
        {
            DateOnly day = parsed.GetValue(asOf);
            QmsConfig file = QmsConfig.Find(parsed.GetValue(config));
            ConsolidationSettings settings = file.ConsolidationSettings(
                parsed.GetValue(hub), parsed.GetValue(container), parsed.GetValue(domestic), parsed.GetValue(horizon), parsed.GetValue(safety)) with { Agreed = Stores.Agreed(file) };
            Cli.Title("qms consolidate", $"as of {day:yyyy-MM-dd}{(settings.Hub == null ? "" : ", all through " + settings.Hub)}");
            if (file.Source != null) Cli.Note($"Settings from {file.Source}.");
            LakeStore store = Stores.Open(file, day);
            return LakeTurn.Take(file, LakeJobs.Plan, $"{day:yyyy-MM-dd}, consolidate", job =>
            {
                TableReplacement replaced, open, proposed, lanes;
                ConsolidationPlan plan;
                try { (replaced, open, proposed, lanes, plan) = Cli.Spin("Projecting MRP and sizing the lots…", () => ConsolidationTable.Update(store, day, settings)); }
                catch (ArgumentException e)
                {
                    AnsiConsole.MarkupLine($"[red]{Markup.Escape(e.Message)}[/]");
                    job.End(e.Message);
                    return 1;
                }
                // The options given count as the file's: what the step took is kept, not what the file says.
                PlanParameters.Record(store, ["consolidate"], file with
                {
                    Consolidation = new(settings.Hub, settings.ContainerPrice, settings.Domestic, settings.Horizon, settings.SafetyScale, settings.MaxWait, settings.StuckDays),
                });
                ShowShipments(plan);
                Show([Chain.Replaced(Consolidation.Name, replaced, "PO lines over the horizon"), Chain.Replaced(Consolidation.OpenName, open, "PO lines not shipped yet"),
                    Chain.Replaced(Loading.Lanes, lanes, "vendors' sea charges"), Chain.Replaced(ProposedOrders.Name, proposed, "lines for the planners, those replaced with them")]);
                return Finish(store, file);
            }, day);
        });
        return command;
    }

    private static void ShowShipments(ConsolidationPlan plan)
    {
        Table table = Cli.Table("Sailings", "Vendor", "Week of", "Open PO t", "New t", "of it early", "ordered now", "Containers", "Freight");
        var sailings = plan.Lines.Select(l => (l.VendorCode, l.ShipWeekStart, l.WeekContainers, l.WeekFreight))
            .Concat(plan.Open.Where(o => o.ShipWeekStart != null).Select(o => (o.VendorCode, ShipWeekStart: o.ShipWeekStart!.Value, o.WeekContainers, o.WeekFreight)))
            .DistinctBy(w => (w.VendorCode, w.ShipWeekStart)).OrderBy(w => w.VendorCode, StringComparer.Ordinal).ThenBy(w => w.ShipWeekStart);
        static string Tonnes(double kg) => kg == 0 ? "" : $"{kg / 1000:N1}";
        foreach (var w in sailings)
        {
            List<ConsolidationLine> lines = [.. plan.Lines.Where(l => l.VendorCode == w.VendorCode && l.ShipWeekStart == w.ShipWeekStart)];
            table.AddRow(
                Markup.Escape(w.VendorCode), $"{w.ShipWeekStart:yyyy-MM-dd}", Tonnes(plan.Open.Where(o => o.VendorCode == w.VendorCode && o.ShipWeekStart == w.ShipWeekStart).Sum(o => o.Kg)),
                Tonnes(lines.Sum(l => l.Kg)), Tonnes(lines.Where(l => l.Plan == Consolidation.Pulled).Sum(l => l.Kg)),
                Tonnes(lines.Where(l => l.OrderWeek == 0).Sum(l => l.Kg)), $"{w.WeekContainers:N0}", w.WeekFreight is double f ? $"{f:N0}" : "[grey]-[/]");
        }
        AnsiConsole.Write(table);
        Cli.Note("Only what is ordered now is to be ordered; the rest is planned again next week. Ready dates are estimates: the vendor confirms what shares a container.");
        List<OpenCargoLine> stuck = [.. plan.Open.Where(o => o.State == Consolidation.Stuck)];
        foreach (OpenCargoLine o in stuck)
            AnsiConsole.MarkupLine(
                $"[yellow]Not counted on: PO {Markup.Escape(o.PONUM)} line {Markup.Escape(o.POLINE)}, {o.Quantity:N0} of {Markup.Escape(o.ITEMNUM)} ({o.Kg:N0} kg), ordered {o.POEntryDate:yyyy-MM-dd}, should have been ready {o.ReadyDate:yyyy-MM-dd}: ask the vendor.[/]");
    }

    private static Command Run()
    {
        Argument<DateOnly> asOf = Cli.AsOf();
        Option<string> from = new("--from") { Description = "start at this step, the ones before as they are" };
        from.AcceptOnlyFromAmong([.. Chain.Steps.Select(s => s.Name), "consolidate"]);
        Option<FileInfo?> config = Cli.Config();
        Command command = new(
            "run",
            $"Runs the chain in order ({string.Join(", ", Chain.Steps.Select(s => s.Name))}), writing each step's tables; consolidate after mrp where the settings have [consolidation].")
        {
            asOf, from, config,
        };
        command.SetAction(parsed =>
        {
            DateOnly day = parsed.GetValue(asOf);
            string? start = parsed.GetValue(from);
            QmsConfig file = QmsConfig.Find(parsed.GetValue(config));
            ChainStep[] steps = [.. Chain.Of(file).SkipWhile(s => start != null && s.Name != start)];
            Cli.Title("qms run", $"as of {day:yyyy-MM-dd}, {steps.Length} steps");
            Cli.Note(file.Source == null
                ? $"No settings file: consolidate does not run (copy qms.sample.toml to {QmsConfig.DefaultFile})."
                : $"Settings from {file.Source}{(file.Consolidation == null ? "; no [consolidation]: consolidate does not run" : "")}.");
            LakeStore store = Stores.Open(file, day);
            if (store.Inactive.Count > 0) Cli.Note($"{store.Inactive.Count} inactive items are left out (qms item list).");
            int done = LakeTurn.Take(file, LakeJobs.Plan, $"{day:yyyy-MM-dd}{(start == null ? "" : $", from {start}")}", job =>
            {
                Show(Told(told => Chain.Run(steps, store, file, p => { job.Step(p); told(p); })));
                return Finish(store, file);
            }, day);
            Warnings.Pending(file);
            Warnings.Ending(file, day);
            return done;
        });
        return command;
    }

    /// <summary>Runs <paramref name="work"/>, which tells how far it is, a line a step as each is done.</summary>
    internal static T Told<T>(Func<Action<ChainProgress>, T> work) =>
        AnsiConsole.Status().Spinner(Spinner.Known.Dots).SpinnerStyle(Style.Parse("cyan")).Start("Starting…", context => work(p =>
        {
            if (p.Took is not TimeSpan took) context.Status($"[cyan]{p.Number}/{p.Of}[/] {p.Step}…");
            else AnsiConsole.MarkupLine($"[green]✔[/] {p.Step,-9}[grey]{took.TotalSeconds,6:0.0} s  {Markup.Escape(string.Join(", ", p.Tables.Select(r => r.Table)))}[/]");
        }));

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
