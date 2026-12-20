using QMS.Core.Runs;
using System.CommandLine;
using System.CommandLine.Help;
using System.CommandLine.Invocation;
using QMS.Cli;
using QMS.Cli.Commands;
using Spectre.Console;

// Piped or redirected, Spectre assumes 80 columns and wraps the tables' numbers: a file or a pager has room.
if (Console.IsOutputRedirected) AnsiConsole.Profile.Width = 160;

RootCommand root = [with("Supply planning for spare parts: demand, forecast, safety stock, lead times, ETAs and what to order next.")];
foreach (Command command in ChainCommands.All().Concat([BacktestCommand.Create(), ExplainCommand.Create(), SimulateCommands.Simulate(), SimulateCommands.Fcl()]).Append(LakeCommands.Lake()).Append(ScenarioCommands.Scenario()).Append(ReasonCommands.Reason()).Append(CauseCommands.Cause()).Append(PriorityCommands.Priority()).Append(ItemCommands.Item()).Append(BinCommands.Bin()).Append(ApproverCommands.Approver()).Append(UserCommands.User()).Append(ReleaseCommands.Release()).Append(OrderCommands.Order()).Append(RequestCommands.Request()).Append(OverrideCommands.Override()).Append(MockCommands.Mock())) root.Subcommands.Add(command);

SpectreHelp help = new([
    ("The chain: each step writes its tables", [.. Chain.Names, "consolidate", "run"]),
    ("Measures: print, write nothing", ["backtest", "explain", "simulate", "fcl"]),
    ("The lake: the warehouse imported, the plans kept, drafted and published; one whose order history is in doubt, held until approved", ["lake", "release"]),
    ("What-if: master data changed for a run of its own, compared with the published plan", ["scenario"]),
    ("A test environment: an invented business, for trying things on", ["mock"]),
    ("For others to act on: the approved lines for the buyers, the master data to change in the ERP", ["order", "request"]),
    ("The planners' file: the reasons their decisions give, the words of the plan exceptions' causes, route priorities, who approves an exception, who may sign in, the items left out, the bin codes that are no bins", ["reason", "cause", "priority", "approver", "user", "item", "bin"]),
]);
foreach (HelpOption option in root.Options.OfType<HelpOption>()) option.Action = help;
root.SetAction(help.Invoke); // `qms` alone: the commands
foreach (Command group in root.Subcommands.Where(c => c.Subcommands.Count > 0)) group.SetAction(help.Invoke); // `qms lake` alone: its commands

ParseResult parsed = root.Parse(args);
if (parsed.Action is ParseErrorAction)
{
    // One line an error: System.CommandLine lists the choices one a line.
    foreach (var error in parsed.Errors)
        AnsiConsole.MarkupLine($"[red]✖[/] {Markup.Escape(string.Join(" ", error.Message.Split('\n', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries)))}");
    string command = parsed.CommandResult.Command is RootCommand ? "" : parsed.CommandResult.Command.Name + " ";
    AnsiConsole.MarkupLine($"[grey]qms {Markup.Escape(command)}--help shows what it takes.[/]");
    return 2;
}
try
{
    return parsed.Invoke(new InvocationConfiguration { EnableDefaultExceptionHandler = false });
}
catch (NoStoreException missing)
{
    AnsiConsole.MarkupLine($"[red]✖[/] {Markup.Escape(missing.Message)}");
    return 1;
}
catch (Exception exception)
{
    AnsiConsole.WriteException(exception, ExceptionFormats.ShortenPaths | ExceptionFormats.ShortenTypes | ExceptionFormats.ShortenMethods);
    return 1;
}
