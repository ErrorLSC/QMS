using QMS.Core.Runs;
using System.CommandLine;
using QMS.Core.Route;
using QMS.Core.Storage;
using Spectre.Console;

namespace QMS.Cli.Commands;

/// <summary>
/// `qms priority`: the route priorities the planners keep ([overrides] file); those fed in from outside (the lake's
/// ROUTE_PRIORITY) come first. A priority names its routes by any of item, warehouse, vendor and mode.
/// </summary>
internal static class PriorityCommands
{
    private sealed record Match(Option<string?> Item, Option<string?> Warehouse, Option<string?> Vendor, Option<string?> Mode)
    {
        public Option[] All => [Item, Warehouse, Vendor, Mode];

        public static Match Make() => new(
            new("--item") { Description = "the item (default: any)", HelpName = "ITEMNUM" },
            new("--warehouse") { Description = "the warehouse (default: any)" },
            new("--vendor") { Description = "the vendor (default: any)", HelpName = "code" },
            new("--mode") { Description = "the transport mode (default: any)", HelpName = "Vessel|Air|…" });
    }

    public static Command Priority()
    {
        Option<FileInfo?> listConfig = Cli.Config();
        Command list = new("list", "Lists the route priorities maintained in the ERP, then those maintained in QMS.") { listConfig };
        list.SetAction(parsed =>
        {
            QmsConfig file = QmsConfig.Find(parsed.GetValue(listConfig));
            Cli.Title("qms priority list");
            LakeStore store = Stores.Reading(file);
            List<RoutePriority> all = [.. store.Priorities];
            Table shown = Cli.Table(null, "Priority", "Item", "Warehouse", "Vendor", "Mode", "Source", "Reason");
            shown.Columns[^1].LeftAligned();
            foreach (RoutePriority p in all.OrderBy(p => p.Source == RoutePriorities.External ? 0 : 1).ThenBy(p => p.Priority))
                shown.AddRow($"{p.Priority}", Any(p.ITEMNUM), Any(p.Warehouse), Any(p.VendorCode), Any(p.TransportMode), p.Source, Markup.Escape(p.Why ?? ""));
            AnsiConsole.Write(shown);
            foreach (RoutePriority hidden in RoutePriorities.Shadowed(all))
                AnsiConsole.MarkupLine($"[yellow]Priority {hidden.Priority} for {Markup.Escape(string.Join(" ", new[] { hidden.ITEMNUM, hidden.Warehouse, hidden.VendorCode, hidden.TransportMode }.Select(k => k ?? "*")))} is not effective: the ERP priority for the same routes takes precedence.[/]");
            return 0;
        });

        Argument<long> number = new("priority") { Description = "1 = highest; routes without a priority rank last" };
        Option<string?> note = new("--note") { Description = "the reason" };
        Match setMatch = Match.Make();
        Option<FileInfo?> setConfig = Cli.Config();
        Command set = new("set", "Sets the priority of the routes selected by the options, replacing an existing one.") { number };
        foreach (Option o in setMatch.All) set.Options.Add(o);
        set.Options.Add(note);
        set.Options.Add(setConfig);
        set.SetAction(parsed =>
        {
            QmsConfig file = QmsConfig.Find(parsed.GetValue(setConfig));
            RoutePriorities kept = new(Stores.Overrides(file));
            Cli.Title("qms priority set");
            try
            {
                kept.Set(parsed.GetValue(setMatch.Item), parsed.GetValue(setMatch.Warehouse), parsed.GetValue(setMatch.Vendor), parsed.GetValue(setMatch.Mode),
                    parsed.GetValue(number), parsed.GetValue(note), Environment.UserName, file.PlanLake is PlanLake lake ? new LakeWarehouse(lake) : null);
                AnsiConsole.MarkupLine($"[green]✔[/] Priority {parsed.GetValue(number)} was set and takes effect from the next planning run.");
                return 0;
            }
            catch (ArgumentException e)
            {
                AnsiConsole.MarkupLine($"[red]✖[/] {Markup.Escape(e.ParamName is string p ? e.Message.Replace($" (Parameter '{p}')", "") : e.Message)}");
                return 1;
            }
        });

        Match unsetMatch = Match.Make();
        Option<FileInfo?> unsetConfig = Cli.Config();
        Command unset = new("unset", "Removes the priority of the routes selected by the options.");
        foreach (Option o in unsetMatch.All) unset.Options.Add(o);
        unset.Options.Add(unsetConfig);
        unset.SetAction(parsed =>
        {
            RoutePriorities kept = new(Stores.Overrides(QmsConfig.Find(parsed.GetValue(unsetConfig))));
            Cli.Title("qms priority unset");
            bool removed = kept.Unset(parsed.GetValue(unsetMatch.Item), parsed.GetValue(unsetMatch.Warehouse), parsed.GetValue(unsetMatch.Vendor), parsed.GetValue(unsetMatch.Mode), Environment.UserName);
            AnsiConsole.MarkupLine(removed ? "[green]✔[/] The priority was removed." : "[yellow]No such route priority exists.[/]");
            return 0;
        });
        return new("priority", "Permanent route priorities, which rank before cost and speed: list, set, unset.") { list, set, unset };
    }

    private static string Any(string? key) => key == null ? "[grey]*[/]" : Markup.Escape(key);
}
