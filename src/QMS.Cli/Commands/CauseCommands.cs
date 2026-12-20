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
        Command list = new("list", "Lists the exception causes with their descriptions and recommended actions.") { listConfig };
        list.SetAction(parsed =>
        {
            CauseLabels labels = new(Stores.Overrides(QmsConfig.Find(parsed.GetValue(listConfig))));
            Cli.Title("qms cause list");
            Table shown = Cli.Table(null, "Code", "Description", "Recommended action");
            shown.Columns[1].LeftAligned();
            shown.Columns[2].LeftAligned();
            foreach (CauseLabel c in labels.All()) shown.AddRow(Markup.Escape(c.Code), Markup.Escape(c.Label), Markup.Escape(c.Action));
            AnsiConsole.Write(shown);
            return 0;
        });

        Argument<string> code = new("code") { Description = "the cause code, e.g. NO_ACTIVE_SOURCE" };
        Argument<string> label = new("label") { Description = "the description shown to planners" };
        Option<string?> action = new("--action") { Description = "the recommended action (default: unchanged)" };
        Command word = new("word", "Changes the description of an exception cause.") { code, label, action, wordConfig };
        word.SetAction(parsed =>
        {
            CauseLabels labels = new(Stores.Overrides(QmsConfig.Find(parsed.GetValue(wordConfig))));
            Cli.Title("qms cause word");
            try
            {
                CauseLabel c = labels.Word(parsed.GetRequiredValue(code), parsed.GetRequiredValue(label), parsed.GetValue(action), Environment.UserName);
                AnsiConsole.MarkupLine($"[green]✔[/] {Markup.Escape(c.Code)}: {Markup.Escape(c.Label)} — {Markup.Escape(c.Action)}");
                return 0;
            }
            catch (ArgumentException e)
            {
                AnsiConsole.MarkupLine($"[red]✖[/] {Markup.Escape(e.ParamName is string p ? e.Message.Replace($" (Parameter '{p}')", "") : e.Message)}");
                return 1;
            }
        });
        return new("cause", "Descriptions of plan exception causes: list, change.") { list, word };
    }
}
