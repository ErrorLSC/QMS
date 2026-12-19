using System.CommandLine;
using QMS.Core.Decisions;
using Spectre.Console;

namespace QMS.Cli.Commands;

/// <summary>`qms bin`: the bin codes that are no bins, kept in the planners' file.</summary>
internal static class BinCommands
{
    public static Command Bin() => new("bin", "The ERP's bin codes that are no bins ([overrides] file): those that stand for no place, or for the floor. Goods there are advised a place.")
    {
        List(), Mark(),
    };

    private static Command List()
    {
        Option<FileInfo?> config = Cli.Config();
        Command command = new("list", "The codes that are no bins.") { config };
        command.SetAction(parsed =>
        {
            List<BinCode> now = new BinCodes(Stores.Overrides(QmsConfig.Find(parsed.GetValue(config)))).Now();
            Cli.Title("qms bin list");
            if (now.Count == 0) Cli.Note("Every code is taken for a bin.");
            else
            {
                Table table = Cli.Table(null, "Warehouse", "Code", "Stands for", "By", "Since");
                foreach (BinCode c in now)
                    table.AddRow(Markup.Escape(c.Warehouse), Markup.Escape(c.Code), c.Meaning == BinCodes.Floor ? "the floor" : "no place", Markup.Escape(c.SetBy), $"{c.SetAt.ToLocalTime():yyyy-MM-dd}");
                AnsiConsole.Write(table);
            }
            return 0;
        });
        return command;
    }

    private static Command Mark()
    {
        Argument<string[]> codes = new("code") { Description = "bin codes", Arity = ArgumentArity.OneOrMore };
        Option<string> warehouse = new("--warehouse") { Description = "their warehouse", Required = true, HelpName = "warehouse" };
        Option<string> meaning = new("--as") { Description = "none: no place at all; floor: goods lie on the floor; bin: a bin after all", Required = true };
        meaning.AcceptOnlyFromAmong(BinCodes.None, BinCodes.Floor, "bin");
        Option<FileInfo?> config = Cli.Config();
        Command command = new("mark", "Says what bin codes stand for.") { codes, warehouse, meaning, config };
        command.SetAction(parsed =>
        {
            string[] which = parsed.GetRequiredValue(codes);
            string means = parsed.GetRequiredValue(meaning);
            new BinCodes(Stores.Overrides(QmsConfig.Find(parsed.GetValue(config)))).Mark(parsed.GetRequiredValue(warehouse), which, means == "bin" ? null : means, Environment.UserName);
            AnsiConsole.MarkupLine($"[green]✔[/] {Markup.Escape(string.Join(", ", which))}: {(means == "bin" ? "a bin" : means == BinCodes.Floor ? "the floor" : "no place")}.");
            return 0;
        });
        return command;
    }
}
