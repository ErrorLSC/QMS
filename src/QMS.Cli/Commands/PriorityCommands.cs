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
            new("--item") { Description = "the item (else any)", HelpName = "ITEMNUM" },
            new("--warehouse") { Description = "the warehouse (else any)" },
            new("--vendor") { Description = "the vendor (else any)", HelpName = "code" },
            new("--mode") { Description = "the transport mode (else any)", HelpName = "Vessel|Air|…" });
    }

    public static Command Priority()
    {
        Option<FileInfo?> listConfig = Cli.Config();
        Command list = new("list", "The route priorities: those fed in from outside, then the planners'.") { listConfig };
        list.SetAction(parsed =>
        {
            QmsConfig file = QmsConfig.Find(parsed.GetValue(listConfig));
            Cli.Title("qms priority list");
            LakeStore store = Stores.Reading(file);
            List<RoutePriority> all = [.. store.Priorities];
            Table shown = Cli.Table(null, "Priority", "Item", "Warehouse", "Vendor", "Mode", "Tier", "Why");
            shown.Columns[^1].LeftAligned();
            foreach (RoutePriority p in all.OrderBy(p => p.Source == RoutePriorities.External ? 0 : 1).ThenBy(p => p.Priority))
                shown.AddRow($"{p.Priority}", Any(p.ITEMNUM), Any(p.Warehouse), Any(p.VendorCode), Any(p.TransportMode), p.Source, Markup.Escape(p.Why ?? ""));
            AnsiConsole.Write(shown);
            foreach (RoutePriority hidden in RoutePriorities.Shadowed(all))
                AnsiConsole.MarkupLine($"[yellow]The planners' priority {hidden.Priority} of {Markup.Escape(string.Join(" ", new[] { hidden.ITEMNUM, hidden.Warehouse, hidden.VendorCode, hidden.TransportMode }.Select(k => k ?? "*")))} is hidden by the one fed in.[/]");
            return 0;
        });

        Argument<long> number = new("priority") { Description = "1 first; routes without one come after those with" };
        Option<string?> note = new("--note") { Description = "why" };
        Match setMatch = Match.Make();
        Option<FileInfo?> setConfig = Cli.Config();
        Command set = new("set", "Sets the priority of the routes a match names (again: the new one).") { number };
        foreach (Option o in setMatch.All) set.Options.Add(o);
        set.Options.Add(note);
        set.Options.Add(setConfig);
        set.SetAction(parsed =>
        {
            RoutePriorities kept = new(Stores.Overrides(QmsConfig.Find(parsed.GetValue(setConfig))));
            Cli.Title("qms priority set");
            try
            {
                kept.Set(parsed.GetValue(setMatch.Item), parsed.GetValue(setMatch.Warehouse), parsed.GetValue(setMatch.Vendor), parsed.GetValue(setMatch.Mode),
                    parsed.GetValue(number), parsed.GetValue(note), Environment.UserName);
                AnsiConsole.MarkupLine($"[green]✔[/] priority {parsed.GetValue(number)} set.");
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
        Command unset = new("unset", "Removes the planners' priority of a match.");
        foreach (Option o in unsetMatch.All) unset.Options.Add(o);
        unset.Options.Add(unsetConfig);
        unset.SetAction(parsed =>
        {
            RoutePriorities kept = new(Stores.Overrides(QmsConfig.Find(parsed.GetValue(unsetConfig))));
            Cli.Title("qms priority unset");
            bool removed = kept.Unset(parsed.GetValue(unsetMatch.Item), parsed.GetValue(unsetMatch.Warehouse), parsed.GetValue(unsetMatch.Vendor), parsed.GetValue(unsetMatch.Mode));
            AnsiConsole.MarkupLine(removed ? "[green]✔[/] removed." : "[yellow]No such priority was set.[/]");
            return 0;
        });
        return new("priority", "Route priorities: ranked before cost and speed; fed in from outside, or kept by the planners.") { list, set, unset };
    }

    private static string Any(string? key) => key == null ? "[grey]*[/]" : Markup.Escape(key);
}
