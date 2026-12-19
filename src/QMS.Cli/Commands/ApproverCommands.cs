using System.CommandLine;
using QMS.Core.Decisions;
using Spectre.Console;

namespace QMS.Cli.Commands;

/// <summary>`qms approver`: who may approve a flight of goods that never fly, and up to what amount, kept in the planners' file.</summary>
internal static class ApproverCommands
{
    public static Command Approver() => new("approver", "Who may approve a flight of goods that as a rule never fly ([overrides] file): list, add or change, retire.")
    {
        List(), Save(), Retire(),
    };

    private static Command On(string name, string description, Argument[] arguments, Option[] options, Func<ParseResult, FlightApprovals, int> work)
    {
        Option<FileInfo?> config = Cli.Config();
        Command command = new(name, description);
        foreach (Argument a in arguments) command.Arguments.Add(a);
        foreach (Option o in options) command.Options.Add(o);
        command.Options.Add(config);
        command.SetAction(parsed =>
        {
            QmsConfig file = QmsConfig.Find(parsed.GetValue(config));
            DecisionStore decisions = new(Stores.Overrides(file));
            FlightApprovals approvals = new(new Worklist(Stores.Reading(file).Lake, decisions), decisions);
            Cli.Title($"qms approver {name}");
            try { return work(parsed, approvals); }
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
        return On("list", "The approvers, and the most each may approve in yen (the goods at standard cost and their air freight).", [], [all], (parsed, approvals) =>
        {
            Table shown = Cli.Table(null, "Name", "Title", "E-mail", "Up to, yen", "Retired");
            foreach (Approver a in approvals.Approvers(parsed.GetValue(all)))
                shown.AddRow(Markup.Escape(a.Name), Markup.Escape(a.Title), Markup.Escape(a.Email), $"{a.AmountLimit:N0}", a.RetiredAt is DateTime at ? $"{at.ToLocalTime():yyyy-MM-dd}" : "");
            AnsiConsole.Write(shown);
            return 0;
        });
    }

    private static Command Save()
    {
        Argument<string> email = new("email") { Description = "their e-mail, which tells them from the others" };
        Option<string> name = new("--name") { Description = "their name", Required = true };
        Option<string> title = new("--title") { Description = "their job title", Required = true };
        Option<long> limit = new("--limit") { Description = "the most they may approve, yen", Required = true, HelpName = "yen" };
        return On("save", "Adds an approver, or changes the one of that e-mail; a retired one comes back.", [email], [name, title, limit], (parsed, approvals) =>
        {
            Approver a = approvals.Save(parsed.GetRequiredValue(email), parsed.GetRequiredValue(name), parsed.GetRequiredValue(title), parsed.GetValue(limit));
            AnsiConsole.MarkupLine($"[green]✔[/] {Markup.Escape(a.Name)}, {Markup.Escape(a.Title)}, {Markup.Escape(a.Email)}: up to {a.AmountLimit:N0} yen.");
            return 0;
        });
    }

    private static Command Retire()
    {
        Argument<string> email = new("email") { Description = "the approver's e-mail" };
        return On("retire", "Retires an approver: asked no more, what they answered stays.", [email], [], (parsed, approvals) =>
        {
            string which = parsed.GetRequiredValue(email);
            AnsiConsole.MarkupLine(approvals.Retire(which) ? $"[green]✔[/] {Markup.Escape(which)} retired." : $"[grey]{Markup.Escape(which)} was retired already.[/]");
            return 0;
        });
    }
}
