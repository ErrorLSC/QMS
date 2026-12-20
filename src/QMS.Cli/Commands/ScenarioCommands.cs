using QMS.Core.Demand;
using QMS.Core.Route;
using QMS.Core.Runs;
using System.CommandLine;
using System.Globalization;
using Polars.CSharp;
using QMS.Core.Scenarios;
using QMS.Core.Storage;
using Spectre.Console;

namespace QMS.Cli.Commands;

/// <summary>
/// `qms scenario`: what-if scenarios, master-data cells laid over the ERP's, each run on a lake branch of its own against
/// the published plan and compared with it. Nothing of a scenario reaches the master data or what is published.
/// </summary>
internal static class ScenarioCommands
{
    public static Command Scenario() => new("scenario", "What-if scenarios: master-data cells (IWI, IIM weight, VENDOR_MASTER, a vendor's prepare days) changed for a run of their own, compared with the published plan.")
    {
        Create(), Set(), Unset(), Import(), Prioritize(), Unprioritize(), Forecast(), Unforecast(), Show(), List(), Run(), Diff(), Publish(), Discard(),
    };

    private static Argument<string> Which() => new("scenario") { Description = "the scenario's id or name" };

    /// <summary>A command on the settings' lake and planners' file, the scenario named by its first argument where it has one.</summary>
    private static Command On(string name, string description, Argument[] arguments, Option[] options, Func<ParseResult, QmsConfig, PlanLake, ScenarioStore, int> work)
    {
        Option<FileInfo?> config = Cli.Config();
        Command command = new(name, description);
        foreach (Argument a in arguments) command.Arguments.Add(a);
        foreach (Option o in options) command.Options.Add(o);
        command.Options.Add(config);
        command.SetAction(parsed =>
        {
            QmsConfig file = QmsConfig.Find(parsed.GetValue(config));
            LakeStore lake = Stores.Reading(file);
            ScenarioStore store = new(Stores.Overrides(file));
            Cli.Title($"qms scenario {name}");
            try { return work(parsed, file, lake.Lake, store); }
            catch (Exception e) when (e is ArgumentException or InvalidOperationException)
            {
                string message = e is ArgumentException { ParamName: string p } ? e.Message.Replace($" (Parameter '{p}')", "") : e.Message;
                AnsiConsole.MarkupLine($"[red]✖[/] {Markup.Escape(message)}");
                return 1;
            }
        });
        return command;
    }

    private static Scenario Find(ScenarioStore store, string which) =>
        store.Find(which) ?? throw new ArgumentException($"There is no scenario {which}: qms scenario list shows them.");

    private static Command Create()
    {
        Argument<string> name = new("name") { Description = "what the scenario is called (words, not a number)" };
        Option<string?> note = new("--note") { Description = "what it asks" };
        return On("create", "A new scenario, in draft, with no cells set.", [name], [note], (parsed, _, _, store) =>
        {
            Scenario made = store.Create(parsed.GetRequiredValue(name), parsed.GetValue(note), Environment.UserName);
            AnsiConsole.MarkupLine($"[green]✔[/] Scenario {made.Id}: {Markup.Escape(made.Name)}. Set its cells with qms scenario set {made.Id} …");
            return 0;
        });
    }

    private sealed record CellOptions(Option<string?> Item, Option<string?> Warehouse, Option<string?> Vendor, Option<string?> Mode)
    {
        public Option[] All => [Item, Warehouse, Vendor, Mode];

        public static CellOptions Make() => new(
            new("--item") { Description = "the item (IWI, IIM; VENDOR_PREPARE: for this item only)", HelpName = "ITEMNUM" },
            new("--warehouse") { Description = "the warehouse (IWI)" },
            new("--vendor") { Description = "the vendor (VENDOR_MASTER, VENDOR_PREPARE)", HelpName = "code" },
            new("--mode") { Description = "the transport mode (VENDOR_MASTER)", HelpName = "Vessel|Air|…" });

        public ScenarioOverlay Cell(ParseResult parsed, string table, string column, string value, string? note, string? reason = null) =>
            new(table, parsed.GetValue(Item), parsed.GetValue(Warehouse), parsed.GetValue(Vendor), parsed.GetValue(Mode), column, value, note, reason);
    }

    private static Argument<string> TableArgument() =>
        new Argument<string>("table") { Description = "the master-data table" }.AcceptOnlyFromAmong([.. Overlays.Tables.Select(t => t.Name)]);

    private static Argument<string> ColumnArgument() =>
        new("column") { Description = string.Join("; ", Overlays.Tables.Select(t => $"{t.Name}: {string.Join(", ", t.Columns)}")) };

    private static Command Set()
    {
        Argument<string> which = Which(), table = TableArgument(), column = ColumnArgument();
        Argument<string> value = new("value") { Description = "the value the scenario gives the cell" };
        Option<string?> note = new("--note") { Description = "why: days that come before the measured (prepare, transport) must say, by this or by --reason" };
        Option<string?> reason = new("--reason") { Description = "why, chosen from the list (qms reason list --for prepare|transport|master)", HelpName = "code" };
        CellOptions cell = CellOptions.Make();
        return On("set", "Sets a cell of the master data in the scenario (again: the new value); the row is named by its key options. The scenario goes back to draft.",
            [which, table, column, value], [.. cell.All, reason, note], (parsed, _, lake, store) =>
            {
                Scenario scenario = Find(store, parsed.GetRequiredValue(which));
                ScenarioOverlay overlay = cell.Cell(parsed, parsed.GetRequiredValue(table), parsed.GetRequiredValue(column), parsed.GetRequiredValue(value), parsed.GetValue(note), parsed.GetValue(reason));
                int added = store.Set(scenario.Id, [overlay], new LakeWarehouse(lake), Environment.UserName);
                AnsiConsole.MarkupLine($"[green]✔[/] {Markup.Escape(overlay.Cell)} = {Markup.Escape(overlay.Value.Trim())} {(added == 1 ? "set" : "set again")} in {Markup.Escape(scenario.Name)}.");
                return 0;
            });
    }

    private static Command Unset()
    {
        Argument<string> which = Which(), table = TableArgument(), column = ColumnArgument();
        CellOptions cell = CellOptions.Make();
        return On("unset", "Takes a cell out of the scenario: the master data's value again. The scenario goes back to draft.",
            [which, table, column], cell.All, (parsed, _, _, store) =>
            {
                Scenario scenario = Find(store, parsed.GetRequiredValue(which));
                ScenarioOverlay overlay = cell.Cell(parsed, parsed.GetRequiredValue(table), parsed.GetRequiredValue(column), "", null);
                int removed = store.Remove(scenario.Id, [overlay]);
                AnsiConsole.MarkupLine(removed == 0 ? $"[yellow]{Markup.Escape(overlay.Cell)} was not set in {Markup.Escape(scenario.Name)}.[/]" : $"[green]✔[/] {Markup.Escape(overlay.Cell)} unset.");
                return 0;
            });
    }

    private static Command Import()
    {
        Argument<string> which = Which();
        Argument<FileInfo> csv = new Argument<FileInfo>("csv")
        {
            Description = "a CSV with a header: Table, Column, Value, and the key columns ITEMNUM, Warehouse, VendorCode, TransportMode as the table needs; Note if wanted",
        }.AcceptExistingOnly();
        return On("import", "Sets many cells from a CSV, all or none: every row that breaks a rule is named.", [which, csv], [], (parsed, _, lake, store) =>
        {
            Scenario scenario = Find(store, parsed.GetRequiredValue(which));
            List<ScenarioOverlay> overlays = ReadCsv(parsed.GetRequiredValue(csv).FullName);
            int added = Cli.Spin($"Checking {overlays.Count:N0} cells against the master data…", () => store.Set(scenario.Id, overlays, new LakeWarehouse(lake), Environment.UserName));
            AnsiConsole.MarkupLine($"[green]✔[/] {overlays.Count:N0} cells set in {Markup.Escape(scenario.Name)} ({added:N0} new, {overlays.Count - added:N0} set again).");
            return 0;
        });
    }

    /// <summary>The overlays of a CSV, every column read as text; Table, Column and Value must be there, the others may be.</summary>
    internal static List<ScenarioOverlay> ReadCsv(string path)
    {
        using DataFrame rows = DataFrame.ReadCsv(path, inferSchemaLength: 0, tryParseDates: false);
        string[] needed = ["Table", "Column", "Value"], known = [.. needed, "ITEMNUM", "Warehouse", "VendorCode", "TransportMode", "Note"];
        string[] missing = [.. needed.Except(rows.Columns)], unknown = [.. rows.Columns.Except(known)];
        if (missing.Length > 0 || unknown.Length > 0)
            throw new ArgumentException($"{Path.GetFileName(path)}: " + string.Join("; ",
                new[] { missing.Length > 0 ? $"no column {string.Join(", ", missing)}" : null, unknown.Length > 0 ? $"no such column as {string.Join(", ", unknown)} ({string.Join(", ", known)})" : null }
                .Where(m => m != null)) + ".");
        string? Text(int row, string column) => rows.Columns.Contains(column) && rows.GetValue<string?>(row, column) is string v && v.Trim() != "" ? v.Trim() : null;
        List<ScenarioOverlay> overlays = [];
        for (int r = 0; r < rows.Height; r++)
            overlays.Add(new(Text(r, "Table") ?? "", Text(r, "ITEMNUM"), Text(r, "Warehouse"), Text(r, "VendorCode"), Text(r, "TransportMode"),
                Text(r, "Column") ?? "", Text(r, "Value") ?? "", Text(r, "Note")));
        return overlays;
    }

    private static Command Prioritize()
    {
        Argument<string> which = Which();
        Argument<long> number = new("priority") { Description = "1 first: in the scenario's run it comes before every other priority" };
        Option<string?> note = new("--note") { Description = "why" };
        Option<string?> reason = new("--reason") { Description = "why, chosen from the list (qms reason list --for priority)", HelpName = "code" };
        CellOptions match = CellOptions.Make();
        return On("prioritize", "Sets a route priority in the scenario (again: the new one) for the routes the options name (one left out: any). The scenario goes back to draft.",
            [which, number], [.. match.All, reason, note], (parsed, _, lake, store) =>
            {
                Scenario scenario = Find(store, parsed.GetRequiredValue(which));
                store.SetPriority(scenario.Id, parsed.GetValue(match.Item), parsed.GetValue(match.Warehouse), parsed.GetValue(match.Vendor), parsed.GetValue(match.Mode),
                    parsed.GetValue(number), parsed.GetValue(note), Environment.UserName, parsed.GetValue(reason), new LakeWarehouse(lake));
                AnsiConsole.MarkupLine($"[green]✔[/] priority {parsed.GetValue(number)} set in {Markup.Escape(scenario.Name)}.");
                return 0;
            });
    }

    private static Command Unprioritize()
    {
        Argument<string> which = Which();
        CellOptions match = CellOptions.Make();
        return On("unprioritize", "Takes a route priority out of the scenario: the routes the options name are ranked as in production again. The scenario goes back to draft.",
            [which], match.All, (parsed, _, _, store) =>
            {
                Scenario scenario = Find(store, parsed.GetRequiredValue(which));
                bool removed = store.UnsetPriority(scenario.Id, parsed.GetValue(match.Item), parsed.GetValue(match.Warehouse), parsed.GetValue(match.Vendor), parsed.GetValue(match.Mode));
                AnsiConsole.MarkupLine(removed ? "[green]✔[/] priority taken out." : $"[yellow]{Markup.Escape(scenario.Name)} had no priority for those routes.[/]");
                return 0;
            });
    }

    private static Option<DateOnly> Month(string name, string description) => new(name)
    {
        Description = description, HelpName = "yyyy-MM", Required = true,
        CustomParser = result =>
        {
            if (DateOnly.TryParseExact(result.Tokens[0].Value + "-01", "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out DateOnly month)) return month;
            result.AddError($"{name}: '{result.Tokens[0].Value}' is not a month written yyyy-MM.");
            return default;
        },
    };

    private static Command Forecast()
    {
        Argument<string> which = Which();
        Argument<double> pieces = new("pieces") { Description = "how many a month, in each of the months" };
        Option<string> item = new("--item") { Description = "the item", HelpName = "ITEMNUM", Required = true }, warehouse = new("--warehouse") { Description = "the warehouse", Required = true };
        Option<DateOnly> from = Month("--from", "the first month"), to = Month("--to", "the last month");
        Option<string?> reason = new("--reason") { Description = "why, chosen from the list (qms reason list --for forecast)", HelpName = "code" }, note = new("--note") { Description = "why, by this or by --reason" };
        return On("forecast", "Sets the planner's own forecast of an item in the scenario, pieces a month, in place of the statistical one (the same months again: the new one). The scenario goes back to draft.",
            [which, pieces], [item, warehouse, from, to, reason, note], (parsed, _, lake, store) =>
            {
                Scenario scenario = Find(store, parsed.GetRequiredValue(which));
                store.SetForecast(scenario.Id, parsed.GetRequiredValue(item), parsed.GetRequiredValue(warehouse), parsed.GetValue(from), parsed.GetValue(to), parsed.GetValue(pieces),
                    parsed.GetValue(note), Environment.UserName, parsed.GetValue(reason), lake);
                AnsiConsole.MarkupLine($"[green]✔[/] {parsed.GetValue(pieces)} a month, {parsed.GetValue(from):yyyy-MM} to {parsed.GetValue(to):yyyy-MM}, set in {Markup.Escape(scenario.Name)}.");
                return 0;
            });
    }

    private static Command Unforecast()
    {
        Argument<string> which = Which();
        Option<string> item = new("--item") { Description = "the item", HelpName = "ITEMNUM", Required = true }, warehouse = new("--warehouse") { Description = "the warehouse", Required = true };
        Option<DateOnly> from = Month("--from", "the first month"), to = Month("--to", "the last month");
        return On("unforecast", "Takes the planner's own forecast of those months out of the scenario: the statistical one again. The scenario goes back to draft.",
            [which], [item, warehouse, from, to], (parsed, _, _, store) =>
            {
                Scenario scenario = Find(store, parsed.GetRequiredValue(which));
                bool removed = store.UnsetForecast(scenario.Id, parsed.GetRequiredValue(item), parsed.GetRequiredValue(warehouse), parsed.GetValue(from), parsed.GetValue(to));
                AnsiConsole.MarkupLine(removed ? "[green]✔[/] forecast taken out." : $"[yellow]{Markup.Escape(scenario.Name)} had no forecast of those months.[/]");
                return 0;
            });
    }

    private static Command Show()
    {
        Argument<string> which = Which();
        return On("show", "A scenario: its cells, and its run.", [which], [], (parsed, _, lake, store) =>
        {
            Scenario scenario = Find(store, parsed.GetRequiredValue(which));
            AnsiConsole.MarkupLine($"[bold]{scenario.Id}: {Markup.Escape(scenario.Name)}[/] [grey]({State(scenario.State)}, by {Markup.Escape(scenario.CreatedBy)} {scenario.CreatedAt.ToLocalTime():yyyy-MM-dd HH:mm})[/]");
            if (scenario.Note != null) Cli.Note(scenario.Note);
            List<KeptOverlay> overlays = store.Overlays(scenario.Id);
            Table cells = Cli.Table($"{overlays.Count} cells", "Cell", "Value", "Note", "Set by");
            cells.Columns[2].LeftAligned();
            foreach (KeptOverlay o in overlays)
                cells.AddRow(Markup.Escape(o.Overlay.Cell), Markup.Escape(o.Overlay.Value), Markup.Escape(o.Overlay.Note ?? ""), $"{Markup.Escape(o.SetBy)} {o.SetAt.ToLocalTime():yyyy-MM-dd HH:mm}");
            AnsiConsole.Write(cells);
            List<RoutePriority> priorities = store.Priorities(scenario.Id);
            if (priorities.Count > 0)
            {
                Table ranked = Cli.Table($"{priorities.Count} route priorities (before every other)", "Priority", "Item", "Warehouse", "Vendor", "Mode", "Why");
                foreach (RoutePriority p in priorities)
                    ranked.AddRow($"{p.Priority}", Markup.Escape(p.ITEMNUM ?? "*"), Markup.Escape(p.Warehouse ?? "*"), Markup.Escape(p.VendorCode ?? "*"), Markup.Escape(p.TransportMode ?? "*"), Markup.Escape(p.Why ?? ""));
                AnsiConsole.Write(ranked);
            }
            if (store.Forecasts(scenario.Id) is { Count: > 0 } forecasts)
            {
                Table own = Cli.Table($"{forecasts.Count} forecasts in place of the statistical", "Item", "Warehouse", "Months", "A month", "Safety stock", "Why");
                foreach (ForecastAdjustment f in forecasts)
                    own.AddRow(Markup.Escape(f.ITEMNUM), Markup.Escape(f.Warehouse), $"{f.From:yyyy-MM} to {f.To:yyyy-MM}", $"{f.Quantity:#,0.##}", f.Safety == null ? "" : $"{f.Safety:#,0.##}",
                        Markup.Escape(f.Why + (f.Basis == null ? "" : $" ({f.Basis.Said})")));
                AnsiConsole.Write(own);
            }
            RunNote(lake, store.LastRun(scenario.Id));
            return 0;
        });
    }

    private static string State(string state) => state switch
    {
        ScenarioStore.Computed => "[green]computed[/]",
        ScenarioStore.Discarded => "[grey]discarded[/]",
        ScenarioStore.PublishedState => "[blue]published[/]",
        _ => "[yellow]draft[/]",
    };

    private static void RunNote(PlanLake lake, ScenarioRun? run)
    {
        if (run == null)
        {
            Cli.Note("Not run yet: qms scenario run.");
            return;
        }
        Cli.Note($"Run {run.RunAt.ToLocalTime():yyyy-MM-dd HH:mm} by {run.RunBy}, as of {run.BaseDay:yyyy-MM-dd} against the plan then published.");
        if (ScenarioLake.Moved(lake, run) is { Count: > 0 } moved)
            AnsiConsole.MarkupLine($"[yellow]What is published has moved since ({Markup.Escape(string.Join(", ", moved.Select(t => t.ToLowerInvariant())))}): run the scenario again to compare with it.[/]");
    }

    private static Command List()
    {
        Option<bool> all = new("--all") { Description = "the discarded too" };
        return On("list", "The scenarios, newest first.", [], [all], (parsed, _, _, store) =>
        {
            List<Scenario> scenarios = store.List(parsed.GetValue(all));
            if (scenarios.Count == 0)
            {
                Cli.Note("No scenarios yet: qms scenario create <name>.");
                return 0;
            }
            Table shown = Cli.Table(null, "Id", "Name", "State", "Cells", "Run as of", "Changed");
            shown.Columns[1].LeftAligned();
            foreach (Scenario s in scenarios)
                shown.AddRow($"{s.Id}", Markup.Escape(s.Name), State(s.State), $"{store.Overlays(s.Id).Count:N0}",
                    store.LastRun(s.Id) is ScenarioRun r ? $"{r.BaseDay:yyyy-MM-dd}" : "[grey]-[/]", $"{s.ChangedAt.ToLocalTime():yyyy-MM-dd HH:mm}");
            AnsiConsole.Write(shown);
            return 0;
        });
    }

    private static Command Run()
    {
        Argument<string> which = Which();
        return On("run", "Runs the whole chain for the scenario on its own branch, as of the newest published day, its cells laid over the master data. Never published.",
            [which], [], (parsed, file, lake, store) =>
            {
                Scenario scenario = Find(store, parsed.GetRequiredValue(which));
                List<Written> written = LakeTurn.Take(file, LakeJobs.Scenario, scenario.Name, job => ChainCommands.Told(told => ScenarioRuns.Run(file, lake, store, scenario.Id, Environment.UserName,
                    (s, cells, run) => Cli.Note($"{s.Name}: {cells} cells, as of {run.BaseDay:yyyy-MM-dd} (the newest published day), on branch {s.Branch}."), p => { job.Step(p); told(p); })), scenario: scenario.Id);
                ChainCommands.Show(written);
                AnsiConsole.MarkupLine($"[green]✔[/] Run kept on {scenario.Branch}: qms scenario diff {scenario.Id} compares it with what is published.");
                return 0;
            });
    }

    private static Command Diff()
    {
        Argument<string> which = Which();
        Option<int> show = new("--lines") { Description = "lines shown of each kind (new, changed, gone)", DefaultValueFactory = _ => 10, HelpName = "n" };
        return On("diff", "The scenario's run against the published plan of its day: each table's lines new, changed and gone, and the figures side by side.",
            [which], [show], (parsed, file, lake, store) =>
            {
                Scenario scenario = Find(store, parsed.GetRequiredValue(which));
                ScenarioRun run = store.LastRun(scenario.Id) ?? throw new InvalidOperationException($"Scenario {scenario.Name} has not run: qms scenario run {scenario.Id}.");
                if (scenario.State == ScenarioStore.Draft) AnsiConsole.MarkupLine("[yellow]Its cells changed since it ran, or its last run did not finish: what is shown is not its cells' run (qms scenario run).[/]");
                RunNote(lake, run);
                int most = parsed.GetValue(show);
                Table summary = Cli.Table(null, "Table", "Published", "Scenario", "New", "Changed", "Gone");
                List<(string Table, string Kind, string Line)> lines = [];
                foreach (PlanTable table in PlanTables.All.Where(t => lake.Has(t.Name)))
                {
                    using LakeDiff diff = ScenarioLake.Diff(lake, scenario, table, run.BaseDay);
                    summary.AddRow(table.Name.ToLowerInvariant(), $"{diff.Published:N0}", $"{diff.Drafted:N0}", Count(diff.New.Height, "green"),
                        Count(diff.Changed.Height, "yellow"), Count(diff.Removed.Height, "red"));
                    foreach (var (kind, frame) in new[] { ("[green]new[/]", diff.New), ("[yellow]changed[/]", diff.Changed), ("[red]gone[/]", diff.Removed) })
                        for (int i = 0; i < Math.Min(frame.Height, most); i++)
                            lines.Add((table.Name.ToLowerInvariant(), kind, string.Join("  ", table.Key.Select(k => $"{frame[k][i]}"))));
                }
                AnsiConsole.Write(summary);
                if (lines.Count > 0)
                {
                    Table shown = Cli.Table($"Lines (the first {most} of each kind)", "Table", "", "Line");
                    shown.Columns[^1].LeftAligned();
                    foreach (var (table, kind, line) in lines) shown.AddRow(table, kind, Markup.Escape(line));
                    AnsiConsole.Write(shown);
                }

                List<KpiComparison> kpis = Cli.Spin("The figures…", () => ScenarioRuns.Figures(lake, scenario, run.BaseDay));
                Table figures = Cli.Table($"Figures as of {run.BaseDay:yyyy-MM-dd}", "Figure", "Part", "Published", "Scenario", "Change");
                figures.Columns[1].LeftAligned();
                foreach (KpiComparison k in kpis)
                    figures.AddRow(Markup.Escape(k.Kpi), Markup.Escape(k.Part), $"{k.Main:N0}", $"{k.Scenario:N0}",
                        Math.Abs(k.Change) < 0.5 ? "[grey]0[/]" : k.Change > 0 ? $"[yellow]+{k.Change:N0}[/]" : $"[cyan]{k.Change:N0}[/]");
                AnsiConsole.Write(figures);
                Cli.Note("Yen at the item's cost (IIM.ISCST), which a scenario never changes; kg by each side's weights; projected stock: available now, the inventory plan's moves and the planned orders arrived by then.");
                return 0;
            });

        static string Count(long n, string colour) => n == 0 ? "[grey]0[/]" : $"[{colour}]{n:N0}[/]";
    }

    private static Command Publish()
    {
        Argument<string> which = Which();
        Option<int> validDays = new("--valid-days")
        {
            Description = $"how many days (of the runs' as-of) the cells that compete with the measured come before it, from the scenario's day; then the statistics again",
            DefaultValueFactory = _ => ProductionOverrides.DefaultDays,
            HelpName = "days",
        };
        return On("publish", "Publishes the scenario's run as the official plan of its day: what is published moves to it, the day is tagged; the scenario is kept as a record.",
            [which], [validDays], (parsed, file, lake, store) =>
            {
                int days = parsed.GetValue(validDays);
                if (days < 1) throw new ArgumentException($"--valid-days is {days}: an override is valid a day at least.");
                long id = Find(store, parsed.GetRequiredValue(which)).Id;
                ScenarioPublication done = Cli.Spin("Looking whether the order history is whole, and publishing…", () => LakeTurn.Take(file, LakeJobs.PublishScenario, Find(store, $"{id}").Name, _ => ScenarioRuns.Publish(file, lake, store, id, days, Environment.UserName), scenario: id));
                if (ReleaseCommands.Refused(done.Release)) return 1;
                (Scenario scenario, DateOnly day, IReadOnlyList<string> moved) = (done.Scenario, done.Day, done.Moved);
                AnsiConsole.MarkupLine($"[green]✔[/] {Markup.Escape(scenario.Name)} published as the plan of {day:yyyy-MM-dd} (tag {PlanLake.Tag(day)}): "
                    + $"{moved.Count} tables moved.");
                Cli.Note("Decisions taken on the plan of that day before are stale now (the worklist shows them so). The draft starts from the new plan.");

                // Its master-data cells go to the ERP as change requests: the plans to come read the ERP's values only.
                IReadOnlyList<ChangeRequest> requests = done.Requests;
                if (requests.Count > 0)
                {
                    Table shown = Cli.Table($"Change requests for the ERP ({requests.Count(r => r.State == ChangeRequests.Pending)} pending)", "Id", "Cell", "ERP now", "Requested", "State");
                    shown.Columns[1].LeftAligned();
                    foreach (ChangeRequest r in requests)
                        shown.AddRow($"{r.Id}", Markup.Escape(r.Cell.Cell), Markup.Escape(r.Before ?? "-"), Markup.Escape(r.Requested), r.State == ChangeRequests.Pending ? "[yellow]pending[/]" : "[green]held already[/]");
                    AnsiConsole.Write(shown);
                    Cli.Note("Until the ERP holds them, later runs plan without them and say so: qms request export for the mass update; qms lake import settles them.");
                }
                // Its cells that compete with the measured come before it in production for a while.
                IReadOnlyList<ProductionOverride> overrides = done.Overrides;
                if (overrides.Count > 0)
                {
                    Table shown = Cli.Table("Production overrides (before the measured, then the statistics again)", "Id", "Cell", "Value", "Valid");
                    shown.Columns[1].LeftAligned();
                    foreach (ProductionOverride o in overrides)
                        shown.AddRow($"{o.Id}", Markup.Escape(o.Cell.Cell), Markup.Escape(o.Cell.Value), $"{o.From:yyyy-MM-dd} to {o.Until:yyyy-MM-dd}");
                    AnsiConsole.Write(shown);
                    Cli.Note("Runs as of those days take them, saying so (LeadTimeSource); qms override end <id> ends one early.");
                }
                // Its route priorities too, before those fed in and the planners'.
                IReadOnlyList<ProductionPriority> priorities = done.Priorities;
                if (priorities.Count > 0)
                {
                    Table shown = Cli.Table("Route priorities in production (before all others, then as before)", "Id", "Priority", "Routes", "Valid");
                    foreach (ProductionPriority p in priorities)
                        shown.AddRow($"{p.Id}", $"{p.Priority.Priority}", Markup.Escape(string.Join(" ", new[] { p.Priority.ITEMNUM, p.Priority.Warehouse, p.Priority.VendorCode, p.Priority.TransportMode }.Select(k => k ?? "*"))),
                            $"{p.From:yyyy-MM-dd} to {p.Until:yyyy-MM-dd}");
                    AnsiConsole.Write(shown);
                    Cli.Note("qms override end <id> --priority ends one early.");
                }
                if (done.Forecasts.Count > 0)
                    Cli.Note($"{done.Forecasts.Count} forecasts of its own stay in production until their last month is over: qms override list; qms override end <id> --forecast ends one early.");
                return 0;
            });
    }

    private static Command Discard()
    {
        Argument<string> which = Which();
        return On("discard", "Gives a scenario up: its branch dropped from the lake, the scenario and its cells kept as a record.", [which], [], (parsed, file, lake, store) =>
        {
            Scenario scenario = Find(store, parsed.GetRequiredValue(which));
            int dropped = LakeTurn.Take(file, LakeJobs.DiscardScenario, scenario.Name, _ =>
            {
                store.Discard(scenario.Id);
                return ScenarioLake.Drop(lake, scenario);
            }, scenario: scenario.Id);
            AnsiConsole.MarkupLine($"[green]✔[/] {Markup.Escape(scenario.Name)} discarded; its branch dropped from {dropped} tables.");
            return 0;
        });
    }
}
