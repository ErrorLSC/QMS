using QMS.Core.Runs;
using System.CommandLine;
using QMS.Core.Decisions;
using QMS.Core.Scenarios;
using Spectre.Console;

namespace QMS.Cli.Commands;

/// <summary>`qms reason`: the reasons a planner chooses from, kept in the planners' file: for ordering other than recommended, or (--for) for what they enter.</summary>
internal static class ReasonCommands
{
    public static Command Reason() => new("reason", "The reasons planners choose from ([overrides] file): for another quantity than recommended, or --for what they enter; list, add or change, retire.")
    {
        List(), Save(), Retire(),
    };

    private static Command On(string name, string description, Argument[] arguments, Option[] options, Func<ParseResult, IReasons, int> work)
    {
        Option<FileInfo?> config = Cli.Config();
        Option<string> use = new Option<string>("--for") { Description = "what the reasons are for (order: another quantity than recommended)", DefaultValueFactory = _ => Order }.AcceptOnlyFromAmong([Order, .. InputReasons.Uses]);
        Command command = new(name, description);
        foreach (Argument a in arguments) command.Arguments.Add(a);
        foreach (Option o in options) command.Options.Add(o);
        command.Options.Add(use);
        command.Options.Add(config);
        command.SetAction(parsed =>
        {
            string path = Stores.Overrides(QmsConfig.Find(parsed.GetValue(config))), kind = parsed.GetValue(use)!;
            Cli.Title($"qms reason {name}", $"for {kind}");
            try { return work(parsed, kind == Order ? new OfOrders(new(path)) : new OfInput(new(path), kind)); }
            catch (ArgumentException e)
            {
                AnsiConsole.MarkupLine($"[red]✖[/] {Markup.Escape(e.ParamName is string p ? e.Message.Replace($" (Parameter '{p}')", "") : e.Message)}");
                return 1;
            }
        });
        return command;
    }

    private const string Order = "order";

    /// <summary>A list of reasons: the decisions' or one of the input's.</summary>
    private interface IReasons
    {
        List<Reason> Reasons(bool retired);
        Reason SaveReason(string code, string label, bool needsNote, long? sort);
        bool RetireReason(string code);
    }

    private sealed class OfOrders(DecisionStore store) : IReasons
    {
        public List<Reason> Reasons(bool retired) => store.Reasons(retired);
        public Reason SaveReason(string code, string label, bool needsNote, long? sort) => store.SaveReason(Environment.UserName, code, label, needsNote, sort);
        public bool RetireReason(string code) => store.RetireReason(Environment.UserName, code);
    }

    private sealed class OfInput(InputReasons reasons, string use) : IReasons
    {
        public List<Reason> Reasons(bool retired) => reasons.List(use, retired);
        public Reason SaveReason(string code, string label, bool needsNote, long? sort) => reasons.Save(Environment.UserName, use, code, label, needsNote, sort);
        public bool RetireReason(string code) => reasons.Retire(Environment.UserName, use, code);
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
