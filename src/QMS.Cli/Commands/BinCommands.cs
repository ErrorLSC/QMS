using QMS.Core.Runs;
using System.CommandLine;
using QMS.Core.Decisions;
using Spectre.Console;

namespace QMS.Cli.Commands;

/// <summary>`qms bin`: the bin codes that are no bins, kept in the planners' file.</summary>
internal static class BinCommands
{
    public static Command Bin() => new("bin", "Supplements to the ERP bin master: codes that are not storage bins, and measured bin types and sizes.")
    {
        List(), Mark(), Size(),
    };

    private static Command List()
    {
        Option<FileInfo?> config = Cli.Config();
        Command command = new("list", "Lists the codes that are not storage bins.") { config };
        command.SetAction(parsed =>
        {
            List<BinCode> now = new BinCodes(Stores.Overrides(QmsConfig.Find(parsed.GetValue(config)))).Now();
            Cli.Title("qms bin list");
            if (now.Count == 0) Cli.Note("All bin codes are treated as storage bins.");
            else
            {
                Table table = Cli.Table(null, "Warehouse", "Code", "Meaning", "Entered by", "Since");
                foreach (BinCode c in now)
                    table.AddRow(Markup.Escape(c.Warehouse), Markup.Escape(c.Code), c.Meaning == BinCodes.Floor ? "Floor storage" : "No location", Markup.Escape(c.SetBy), $"{c.SetAt.ToLocalTime():yyyy-MM-dd}");
                AnsiConsole.Write(table);
            }
            return 0;
        });
        return command;
    }

    private static Command Size()
    {
        Argument<string[]> codes = new("code") { Description = "bin codes, or the beginning of codes followed by * (in quotes)", Arity = ArgumentArity.OneOrMore };
        Option<string> warehouse = new("--warehouse") { Description = "their warehouse", Required = true, HelpName = "warehouse" };
        Option<string?> kind = new("--kind") { Description = "the bin type" };
        kind.AcceptOnlyFromAmong([.. BinMeasures.Kinds]);
        Option<string?> size = new("--cm") { Description = "inside dimensions, width x depth x height in centimetres, e.g. 30x50x15", HelpName = "WxDxH" };
        Option<bool> forget = new("--forget") { Description = "reset to the estimate" };
        Option<FileInfo?> config = Cli.Config();
        Command command = new("size", "Sets the type and size of bins. All others are estimated from their coordinates.") { codes, warehouse, kind, size, forget, config };
        command.Validators.Add(result =>
        {
            if (result.GetValue(forget) == (result.GetValue(kind) != null || result.GetValue(size) != null)) result.AddError("Specify --kind, --cm or both, or --forget alone.");
        });
        command.SetAction(parsed =>
        {
            Cli.Title("qms bin size");
            double?[] cm = [null, null, null];
            if (parsed.GetValue(size) is string text)
            {
                cm = [.. text.ToLowerInvariant().Split('x').Select(t => double.TryParse(t, System.Globalization.CultureInfo.InvariantCulture, out double v) ? v : (double?)null)];
                if (cm.Length != 3 || cm.Any(v => v is not > 0)) return Cli.Refuse($"Invalid size '{text}'. Use width x depth x height in centimetres, for example 30x50x15.");
            }
            (int changed, string? refusal) = Desk(QmsConfig.Find(parsed.GetValue(config))).Measure(Cli.Someone, new(parsed.GetRequiredValue(warehouse), parsed.GetRequiredValue(codes), parsed.GetValue(kind), cm[0], cm[1], cm[2]));
            if (refusal != null) return Cli.Refuse(refusal);
            AnsiConsole.MarkupLine($"[green]✔[/] {changed:N0} {(changed == 1 ? "bin" : "bins")} {(parsed.GetValue(forget) ? "reset to the estimate" : "saved")}.");
            return 0;
        });
        return command;
    }

    private static BinMasterDesk Desk(QmsConfig file) => new(Stores.Reading(file).Lake, new(Stores.Overrides(file)), new(Stores.Overrides(file)));

    private static Command Mark()
    {
        Argument<string[]> codes = new("code") { Description = "bin codes", Arity = ArgumentArity.OneOrMore };
        Option<string> warehouse = new("--warehouse") { Description = "their warehouse", Required = true, HelpName = "warehouse" };
        Option<string> meaning = new("--as") { Description = "none: no location; floor: floor storage; bin: a storage bin again", Required = true };
        meaning.AcceptOnlyFromAmong(BinCodes.None, BinCodes.Floor, "bin");
        Option<FileInfo?> config = Cli.Config();
        Command command = new("mark", "Sets the meaning of bin codes.") { codes, warehouse, meaning, config };
        command.SetAction(parsed =>
        {
            string[] which = parsed.GetRequiredValue(codes);
            string means = parsed.GetRequiredValue(meaning);
            if (Desk(QmsConfig.Find(parsed.GetValue(config))).Mark(Cli.Someone, new(parsed.GetRequiredValue(warehouse), which, means)) is string refusal) return Cli.Refuse(refusal);
            AnsiConsole.MarkupLine($"[green]✔[/] {Markup.Escape(string.Join(", ", which))}: {(means == BinMasterDesk.ABin ? "storage bin" : means == BinCodes.Floor ? "floor storage" : "no location")}.");
            return 0;
        });
        return command;
    }
}
