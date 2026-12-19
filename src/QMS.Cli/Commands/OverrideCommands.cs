using System.CommandLine;
using QMS.Core.Scenarios;
using Spectre.Console;

namespace QMS.Cli.Commands;

/// <summary>
/// `qms override`: the production overrides published scenarios left ([overrides] file): values that come before what is
/// measured for a while (a mode's transport days), each with its validity; listed, or ended early.
/// </summary>
internal static class OverrideCommands
{
    public static Command Override() => new("override", "Production overrides from published scenarios: values before the measured, for a while; list, end early.")
    {
        List(), End(),
    };

    private static Command List()
    {
        Option<DateOnly?> on = new("--on") { Description = "only those a run as of this day takes", HelpName = "yyyy-mm-dd" };
        Option<FileInfo?> config = Cli.Config();
        Command command = new("list", "The production overrides, newest first: what, from which scenario, valid when, ended or not.") { on, config };
        command.SetAction(parsed =>
        {
            ProductionOverrides kept = new(Stores.Overrides(QmsConfig.Find(parsed.GetValue(config))));
            Cli.Title("qms override list");
            DateOnly? day = parsed.GetValue(on);
            List<ProductionOverride> shown = [.. kept.List().Where(o => day is not DateOnly d || o.ValidOn(d))];
            if (shown.Count == 0)
            {
                Cli.Note("No production overrides: a published scenario leaves them for its transport days (qms scenario publish).");
                return 0;
            }
            Table table = Cli.Table(null, "Id", "Scenario", "Cell", "Value", "Valid", "Ended");
            table.Columns[2].LeftAligned();
            foreach (ProductionOverride o in shown)
                table.AddRow($"{o.Id}", Markup.Escape(o.Scenario), Markup.Escape(o.Cell.Cell), Markup.Escape(o.Cell.Value), $"{o.From:yyyy-MM-dd} to {o.Until:yyyy-MM-dd}",
                    o.EndedOn is DateOnly ended ? $"{ended:yyyy-MM-dd} {Markup.Escape(o.EndNote ?? "")}" : "[grey]-[/]");
            AnsiConsole.Write(table);
            return 0;
        });
        return command;
    }

    private static Command End()
    {
        Argument<long> id = new("id") { Description = "the override (qms override list)" };
        Argument<DateOnly> on = Cli.Date("on", "the first as-of day that no longer takes it");
        Option<string> note = new("--note") { Description = "why it ends early", Required = true };
        Option<FileInfo?> config = Cli.Config();
        Command command = new("end", "Ends a production override early, saying why: runs as of that day and after take the measured days again.") { id, on, note, config };
        command.SetAction(parsed =>
        {
            ProductionOverrides kept = new(Stores.Overrides(QmsConfig.Find(parsed.GetValue(config))));
            Cli.Title("qms override end");
            try
            {
                kept.End(parsed.GetValue(id), parsed.GetValue(on), Environment.UserName, parsed.GetRequiredValue(note));
                AnsiConsole.MarkupLine($"[green]✔[/] Override {parsed.GetValue(id)} ends {parsed.GetValue(on):yyyy-MM-dd}.");
                return 0;
            }
            catch (InvalidOperationException e)
            {
                AnsiConsole.MarkupLine($"[red]✖[/] {Markup.Escape(e.Message)}");
                return 1;
            }
        });
        return command;
    }
}
