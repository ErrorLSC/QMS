using QMS.Core.Runs;
using System.CommandLine;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Decisions;
using QMS.Core.Storage;
using Spectre.Console;

namespace QMS.Cli.Commands;

/// <summary>`qms item`: the items planning leaves out, as if IS_ACTIVE were N, kept in the planners' file.</summary>
internal static class ItemCommands
{
    private sealed record Master(string ITEMNUM, string? IDESC);

    public static Command Item() => new("item", "The items planning leaves out, as if IS_ACTIVE were N ([overrides] file): list, make inactive, make active again.")
    {
        List(), Deactivate(), Activate(),
    };

    private static Command List()
    {
        Option<FileInfo?> config = Cli.Config();
        Command command = new("list", "The items left out, and why.") { config };
        command.SetAction(parsed =>
        {
            QmsConfig file = QmsConfig.Find(parsed.GetValue(config));
            Cli.Title("qms item list");
            List<InactiveItem> now = new InactiveItems(Stores.Overrides(file)).Now();
            if (now.Count == 0) Cli.Note("Every item is planned: none is inactive.");
            else Show(now, Descriptions(file));
            return 0;
        });
        return command;
    }

    private static Command Deactivate()
    {
        Argument<string[]> items = Items();
        Option<FileInfo?> from = From();
        Option<string?> warehouse = In();
        Option<string> reason = new("--reason") { Description = "why planning leaves them out", Required = true };
        Option<FileInfo?> config = Cli.Config();
        Command command = new("deactivate", "Leaves items out of every run from now on: their stock, demand, orders and deliveries are not read. Plans kept stay as they were.")
        {
            items, from, warehouse, reason, config,
        };
        command.SetAction(parsed =>
        {
            QmsConfig file = QmsConfig.Find(parsed.GetValue(config));
            Cli.Title("qms item deactivate");
            List<string> chosen = Chosen(parsed.GetValue(items), parsed.GetValue(from));
            Dictionary<string, string?> known = Descriptions(file);
            string[] unknown = [.. chosen.Where(i => !known.ContainsKey(i))];
            if (chosen.Count == 0 || unknown.Length > 0)
            {
                AnsiConsole.MarkupLine(chosen.Count == 0 ? "[red]✖[/] Name the items, or a file of them (--from)." : $"[red]✖[/] Not in the item master: {Markup.Escape(string.Join(", ", unknown))}. Nothing is changed.");
                return 1;
            }
            int changed = new InactiveItems(Stores.Overrides(file)).Set(chosen, parsed.GetValue(warehouse), parsed.GetRequiredValue(reason), Environment.UserName);
            AnsiConsole.MarkupLine($"[green]✔[/] {changed} made inactive{(changed < chosen.Count ? $", {chosen.Count - changed} were already" : "")}: the next run leaves them out.");
            return 0;
        });
        return command;
    }

    private static Command Activate()
    {
        Argument<string[]> items = Items();
        Option<FileInfo?> from = From();
        Option<string?> warehouse = In();
        Option<FileInfo?> config = Cli.Config();
        Command command = new("activate", "Plans items again from the next run on, as they were left out: in the warehouse given, or everywhere.") { items, from, warehouse, config };
        command.SetAction(parsed =>
        {
            QmsConfig file = QmsConfig.Find(parsed.GetValue(config));
            Cli.Title("qms item activate");
            List<string> chosen = Chosen(parsed.GetValue(items), parsed.GetValue(from));
            int changed = new InactiveItems(Stores.Overrides(file)).End(chosen, parsed.GetValue(warehouse), Environment.UserName);
            AnsiConsole.MarkupLine($"[green]✔[/] {changed} of {chosen.Count} made active again.");
            return 0;
        });
        return command;
    }

    private static Argument<string[]> Items() => new("item") { Description = "item numbers", Arity = ArgumentArity.ZeroOrMore };

    private static Option<FileInfo?> From() => new("--from") { Description = "a text file of item numbers, one a line", HelpName = "items.txt" };

    private static Option<string?> In() => new("--warehouse") { Description = "in this warehouse only; else in every one", HelpName = "warehouse" };

    private static List<string> Chosen(string[]? items, FileInfo? from) =>
        [.. (items ?? []).Concat(from == null ? [] : File.ReadLines(from.FullName)).Select(i => i.Trim()).Where(i => i.Length > 0).Distinct()];

    private static Dictionary<string, string?> Descriptions(QmsConfig file)
    {
        using DataFrame rows = new LakeWarehouse(Stores.Reading(file).Lake).Read("IIM", "ITEMNUM", "IDESC");
        return rows.AsQueryable<Master>().ToList().DistinctBy(i => i.ITEMNUM).ToDictionary(i => i.ITEMNUM, i => i.IDESC);
    }

    private static void Show(List<InactiveItem> items, Dictionary<string, string?> known)
    {
        Table table = Cli.Table(null, "Item", "Description", "Wh", "Why", "By", "Since");
        foreach (InactiveItem i in items)
            table.AddRow(Markup.Escape(i.ITEMNUM), Markup.Escape(known.GetValueOrDefault(i.ITEMNUM) ?? ""), Markup.Escape(i.Warehouse ?? "all"), Markup.Escape(i.Reason), Markup.Escape(i.SetBy), $"{i.SetAt.ToLocalTime():yyyy-MM-dd}");
        AnsiConsole.Write(table);
    }
}
