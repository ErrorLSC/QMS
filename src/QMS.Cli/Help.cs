using QMS.Core.Runs;
using System.CommandLine;
using System.CommandLine.Completions;
using System.CommandLine.Help;
using System.CommandLine.Invocation;
using System.CommandLine.Parsing;
using Spectre.Console;

namespace QMS.Cli;

/// <summary>The help, drawn with Spectre.Console: the commands in groups at the root; usage, arguments and options for one.</summary>
internal sealed class SpectreHelp(IReadOnlyList<(string Group, string[] Commands)> groups) : SynchronousCommandLineAction
{
    public override int Invoke(ParseResult parseResult)
    {
        Command command = parseResult.CommandResult.Command;
        if (command is RootCommand root) Root(root);
        else One(command, parseResult);
        return 0;
    }

    private void Root(RootCommand root)
    {
        AnsiConsole.Write(new FigletText("QMS").Color(Color.Cyan1));
        AnsiConsole.MarkupLine($"[grey]{Markup.Escape(root.Description ?? "")}[/]");
        AnsiConsole.WriteLine();
        AnsiConsole.MarkupLine("[bold]Usage[/]  qms [cyan]<command>[/] [grey]<arguments> [[options]][/]");
        AnsiConsole.WriteLine();

        Dictionary<string, Command> byName = root.Subcommands.ToDictionary(c => c.Name);
        foreach (var (group, names) in groups)
        {
            Table table = new Table().Border(TableBorder.Rounded).BorderColor(Color.Grey).Title($"[bold]{Markup.Escape(group)}[/]").Expand()
                .AddColumn(new TableColumn("[bold]Command[/]").NoWrap()).AddColumn("[bold]Arguments[/]").AddColumn("[bold]What it does[/]");
            foreach (string name in names)
            {
                Command c = byName[name];
                table.AddRow($"[cyan]{c.Name}[/]", $"[grey]{Markup.Escape(Arguments(c))}[/]", Markup.Escape(c.Description ?? ""));
            }
            AnsiConsole.Write(table);
        }
        AnsiConsole.MarkupLine("[grey]qms [cyan]<command>[/] --help for one command's arguments and options.[/]");
    }

    private static void One(Command command, ParseResult parseResult)
    {
        // The command as typed: below a group (qms lake publish), its parents' names first.
        List<string> path = [];
        for (SymbolResult? s = parseResult.CommandResult; s is CommandResult c && c.Command is not RootCommand; s = s.Parent) path.Insert(0, c.Command.Name);
        string name = string.Join(" ", path);
        AnsiConsole.Write(new Rule($"[bold cyan]qms {Markup.Escape(name)}[/]").LeftJustified().RuleStyle("grey"));
        AnsiConsole.MarkupLine(Markup.Escape(command.Description ?? ""));
        AnsiConsole.WriteLine();
        if (command.Subcommands.Count > 0)
        {
            AnsiConsole.MarkupLine($"[bold]Usage[/]  qms [cyan]{Markup.Escape(name)} <command>[/] [grey]<arguments> [[options]][/]");
            AnsiConsole.WriteLine();
            Table commands = new Table().Border(TableBorder.Rounded).BorderColor(Color.Grey).Title("[bold]Commands[/]")
                .AddColumn(new TableColumn("[bold]Command[/]").NoWrap()).AddColumn("[bold]Arguments[/]").AddColumn("[bold]What it does[/]");
            foreach (Command c in command.Subcommands)
                commands.AddRow($"[cyan]{Markup.Escape(c.Name)}[/]", $"[grey]{Markup.Escape(Arguments(c))}[/]", Markup.Escape(c.Description ?? ""));
            AnsiConsole.Write(commands);
            AnsiConsole.MarkupLine($"[grey]qms {Markup.Escape(name)} [cyan]<command>[/] --help for one command's arguments and options.[/]");
            return;
        }
        AnsiConsole.MarkupLine($"[bold]Usage[/]  qms [cyan]{Markup.Escape(name)}[/] [grey]{Markup.Escape(Arguments(command))}{(command.Options.Any(o => !IsBuiltIn(o)) ? " [[options]]" : "")}[/]");
        AnsiConsole.WriteLine();

        if (command.Arguments.Count > 0)
        {
            Table arguments = new Table().Border(TableBorder.Rounded).BorderColor(Color.Grey).Title("[bold]Arguments[/]")
                .AddColumn(new TableColumn("[bold]Argument[/]").NoWrap()).AddColumn("[bold]Written[/]").AddColumn("[bold]Meaning[/]");
            foreach (Argument a in command.Arguments)
                arguments.AddRow($"[cyan]{Markup.Escape(a.Name)}[/]{(a.Arity.MinimumNumberOfValues == 0 ? " [grey](optional)[/]" : "")}",
                    $"[grey]{Markup.Escape(a.HelpName ?? "")}[/]", Markup.Escape(a.Description ?? ""));
            AnsiConsole.Write(arguments);
        }

        // The command's own options, and those inherited from the root (help).
        IEnumerable<Option> options = command.Options.Concat(parseResult.RootCommandResult.Command.Options.Where(o => o.Recursive && !command.Options.Contains(o)));
        Table table = new Table().Border(TableBorder.Rounded).BorderColor(Color.Grey).Title("[bold]Options[/]")
            .AddColumn(new TableColumn("[bold]Option[/]").NoWrap()).AddColumn("[bold]Meaning[/]");
        foreach (Option o in options.Where(o => o is not VersionOption))
        {
            bool flag = o.Arity.MaximumNumberOfValues == 0 || o.ValueType == typeof(bool);
            string[] choices = flag ? [] : [.. o.GetCompletions(CompletionContext.Empty).Select(c => c.Label)];
            // -h, not -?, /h or /?: one short alias is enough.
            string names = string.Join(", ", new[] { o.Name }.Concat(o.Aliases.Where(a => a.Length == 2 && a[0] == '-' && char.IsLetter(a[1])).Order()));
            string value = flag ? "" : $" <{(choices.Length > 0 ? string.Join("|", choices) : o.HelpName ?? "value")}>";
            table.AddRow($"[cyan]{Markup.Escape(names)}[/][grey]{Markup.Escape(value)}[/]", Markup.Escape(o.Description ?? ""));
        }
        AnsiConsole.Write(table);
    }

    private static bool IsBuiltIn(Option option) => option is HelpOption or VersionOption;

    /// <summary>The arguments as usage shows them: &lt;name&gt;, optional ones in brackets.</summary>
    private static string Arguments(Command command) =>
        string.Join(" ", command.Arguments.Select(a => a.Arity.MinimumNumberOfValues == 0 ? $"[<{a.Name}>]" : $"<{a.Name}>"));
}
