using QMS.Core.Runs;
using System.CommandLine;
using QMS.Core.Decisions;
using Spectre.Console;

namespace QMS.Cli.Commands;

/// <summary>`qms cause`: how the causes of plan exceptions are worded for the planners ([overrides] file). The codes are the engine's.</summary>
internal static class CauseCommands
{
    public static Command Cause()
    {
        Option<FileInfo?> listConfig = Cli.Config(), wordConfig = Cli.Config();
        Command list = new("list", "The causes the engine gives, as worded now.") { listConfig };
        list.SetAction(parsed =>
        {
            CauseLabels labels = new(Stores.Overrides(QmsConfig.Find(parsed.GetValue(listConfig))));
            Cli.Title("qms cause list");
            Table shown = Cli.Table(null, "Code", "Label", "Action");
            shown.Columns[1].LeftAligned();
            shown.Columns[2].LeftAligned();
            foreach (CauseLabel c in labels.All()) shown.AddRow(Markup.Escape(c.Code), Markup.Escape(c.Label), Markup.Escape(c.Action));
            AnsiConsole.Write(shown);
            return 0;
        });

        Argument<string> code = new("code") { Description = "the engine's code, e.g. NO_ACTIVE_SOURCE" };
        Argument<string> label = new("label") { Description = "what it means, as a planner reads it" };
        Option<string?> action = new("--action") { Description = "what to do about it (else kept)" };
        Command word = new("word", "Words a cause anew for the planners.") { code, label, action, wordConfig };
        word.SetAction(parsed =>
        {
            CauseLabels labels = new(Stores.Overrides(QmsConfig.Find(parsed.GetValue(wordConfig))));
            Cli.Title("qms cause word");
            try
            {
                CauseLabel c = labels.Word(parsed.GetRequiredValue(code), parsed.GetRequiredValue(label), parsed.GetValue(action));
                AnsiConsole.MarkupLine($"[green]✔[/] {Markup.Escape(c.Code)}: {Markup.Escape(c.Label)} — {Markup.Escape(c.Action)}");
                return 0;
            }
            catch (ArgumentException e)
            {
                AnsiConsole.MarkupLine($"[red]✖[/] {Markup.Escape(e.ParamName is string p ? e.Message.Replace($" (Parameter '{p}')", "") : e.Message)}");
                return 1;
            }
        });
        return new("cause", "The causes of plan exceptions, as worded for the planners: list, word.") { list, word };
    }
}
