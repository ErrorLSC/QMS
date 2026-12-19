using QMS.Core.Runs;
using System.CommandLine;
using Polars.CSharp.Linq;
using QMS.Core.Decisions;
using Spectre.Console;

namespace QMS.Cli.Commands;

/// <summary>`qms bin`: the bin codes that are no bins, kept in the planners' file.</summary>
internal static class BinCommands
{
    public static Command Bin() => new("bin", "The ERP's bin codes that are no bins ([overrides] file): those that stand for no place, or for the floor. Goods there are advised a place. And the bins' kinds and sizes, where somebody measured.")
    {
        List(), Mark(), Size(),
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

    private static Command Size()
    {
        Argument<string[]> codes = new("code") { Description = "bins, or the start of their codes and a * (in quotes)", Arity = ArgumentArity.OneOrMore };
        Option<string> warehouse = new("--warehouse") { Description = "their warehouse", Required = true, HelpName = "warehouse" };
        Option<string?> kind = new("--kind") { Description = "what they are" };
        kind.AcceptOnlyFromAmong([.. BinMeasures.Kinds]);
        Option<string?> size = new("--cm") { Description = "the inside of each, width x depth x height in centimetres: 30x50x15", HelpName = "WxDxH" };
        Option<bool> forget = new("--forget") { Description = "as guessed from their places again" };
        Option<FileInfo?> config = Cli.Config();
        Command command = new("size", "Says what kind and how big bins are, where somebody looked: else it is guessed from where they are.") { codes, warehouse, kind, size, forget, config };
        command.Validators.Add(result =>
        {
            if (result.GetValue(forget) == (result.GetValue(kind) != null || result.GetValue(size) != null)) result.AddError("Give --kind, --cm or both, or --forget alone.");
        });
        command.SetAction(parsed =>
        {
            QmsConfig file = QmsConfig.Find(parsed.GetValue(config));
            string where = parsed.GetRequiredValue(warehouse);
            (double, double, double)? metres = null;
            if (parsed.GetValue(size) is string text)
            {
                double[] cm = [.. text.ToLowerInvariant().Split('x').Select(t => double.TryParse(t, System.Globalization.CultureInfo.InvariantCulture, out double v) ? v : 0)];
                if (cm.Length != 3 || cm.Any(v => v <= 0))
                {
                    AnsiConsole.MarkupLine($"[red]✖[/] {Markup.Escape(text)} is no size: 30x50x15.");
                    return 1;
                }
                metres = (cm[0] / 100, cm[1] / 100, cm[2] / 100);
            }
            using Polars.CSharp.DataFrame rows = new QMS.Core.Storage.LakeWarehouse(Stores.Reading(file).Lake).Read("ILM", "Warehouse", "WLOC", "X", "Y", "Z", "WLTYP");
            List<string> bins = [.. rows.AsQueryable<QMS.Core.Bins.Bin>().Where(b => b.Warehouse == where).ToList().Select(b => b.WLOC)];
            List<string> chosen = [];
            foreach (string code in parsed.GetRequiredValue(codes))
            {
                List<string> found = [.. bins.Where(b => code.EndsWith('*') ? b.StartsWith(code[..^1], StringComparison.Ordinal) : b == code)];
                if (found.Count == 0)
                {
                    AnsiConsole.MarkupLine($"[red]✖[/] Warehouse {Markup.Escape(where)} has no bin {Markup.Escape(code)}. Nothing is changed.");
                    return 1;
                }
                chosen.AddRange(found);
            }
            new BinMeasures(Stores.Overrides(file)).Set(where, chosen, parsed.GetValue(kind), metres, Environment.UserName);
            AnsiConsole.MarkupLine($"[green]✔[/] {chosen.Distinct().Count()} bins {(parsed.GetValue(forget) ? "as guessed again" : "set")}.");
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
