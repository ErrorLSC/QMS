using QMS.Core.Runs;
using System.CommandLine;
using QMS.Core.Decisions;
using Spectre.Console;

namespace QMS.Cli.Commands;

/// <summary>`qms reason`: the reasons a planner may give for ordering other than recommended, kept in the planners' file.</summary>
internal static class ReasonCommands
{
    public static Command Reason() => new("reason", "The reasons a decision may give for another quantity than recommended ([overrides] file): list, add or change, retire.")
    {
        List(), Save(), Retire(),
    };

    private static Command On(string name, string description, Argument[] arguments, Option[] options, Func<ParseResult, DecisionStore, int> work)
    {
        Option<FileInfo?> config = Cli.Config();
        Command command = new(name, description);
        foreach (Argument a in arguments) command.Arguments.Add(a);
        foreach (Option o in options) command.Options.Add(o);
        command.Options.Add(config);
        command.SetAction(parsed =>
        {
            DecisionStore store = new(Stores.Overrides(QmsConfig.Find(parsed.GetValue(config))));
            Cli.Title($"qms reason {name}");
            try { return work(parsed, store); }
            catch (ArgumentException e)
            {
                AnsiConsole.MarkupLine($"[red]✖[/] {Markup.Escape(e.ParamName is string p ? e.Message.Replace($" (Parameter '{p}')", "") : e.Message)}");
                return 1;
            }
        });
        return command;
    }

    private static Command List()
    {
        Option<bool> all = new("--all") { Description = "the retired too" };
        return On("list", "The reasons, in the order a planner sees them.", [], [all], (parsed, store) =>
        {
            Table shown = Cli.Table(null, "Code", "Label", "Note", "Order", "Retired");
            shown.Columns[1].LeftAligned();
            foreach (Reason r in store.Reasons(parsed.GetValue(all)))
                shown.AddRow(Markup.Escape(r.Code), Markup.Escape(r.Label), r.NeedsNote ? "needed" : "", $"{r.Sort}",
                    r.RetiredAt is DateTime at ? $"{at.ToLocalTime():yyyy-MM-dd}" : "");
            AnsiConsole.Write(shown);
            return 0;
        });
    }

    private static Command Save()
    {
        Argument<string> code = new("code") { Description = "lower case letters, digits and _ (never changes once given)" };
        Argument<string> label = new("label") { Description = "what it means, as a planner reads it" };
        Option<bool> note = new("--needs-note") { Description = "a decision giving it must say what in a note" };
        Option<long?> sort = new("--order") { Description = "its place in the list (default: last; kept when changing one)", HelpName = "n" };
        return On("save", "Adds a reason, or changes one's label, note rule and place; a retired one comes back.", [code, label], [note, sort], (parsed, store) =>
        {
            Reason saved = store.SaveReason(parsed.GetRequiredValue(code), parsed.GetRequiredValue(label), parsed.GetValue(note), parsed.GetValue(sort));
            AnsiConsole.MarkupLine($"[green]✔[/] {Markup.Escape(saved.Code)}: {Markup.Escape(saved.Label)}{(saved.NeedsNote ? " (a note needed)" : "")}, place {saved.Sort}.");
            return 0;
        });
    }

    private static Command Retire()
    {
        Argument<string> code = new("code") { Description = "the reason's code" };
        return On("retire", "Retires a reason: no new decision gives it, the decisions that gave it keep it.", [code], [], (parsed, store) =>
        {
            string which = parsed.GetRequiredValue(code);
            AnsiConsole.MarkupLine(store.RetireReason(which) ? $"[green]✔[/] {Markup.Escape(which)} retired." : $"[grey]{Markup.Escape(which)} was retired already.[/]");
            return 0;
        });
    }
}
