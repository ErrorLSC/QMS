using QMS.Core.Runs;
using System.CommandLine;
using QMS.Core.Decisions;
using QMS.Core.Demand;
using QMS.Core.Storage;
using Spectre.Console;

namespace QMS.Cli.Commands;

/// <summary>`qms release`: a plan whose order history is in doubt is not published until someone entitled to approved it.</summary>
internal static class ReleaseCommands
{
    public static Command Release() => new("release", "A plan whose order history is in doubt (lines lost by an import, as far as can be told): what is, and the approval to publish it all the same.")
    {
        Show(), Record(),
    };

    /// <summary>Whether the plan of the store's day and branch may not be published, and says why.</summary>
    internal static bool Held(LakeStore store, QmsConfig file)
    {
        ReleaseCase found = Cli.Spin("Looking whether the order history is whole…", () => new PlanReleases(file.OverridesPath).Of(store));
        return Refused(found);
    }

    /// <summary>Says what is in doubt of a plan, and whether it is held for it.</summary>
    internal static bool Refused(ReleaseCase found)
    {
        if (found.Doubts.Count == 0) return false;
        Say(found);
        if (!found.Held) return false;
        AnsiConsole.MarkupLine($"[red]✖ The plan of {found.Day:yyyy-MM-dd} is held: it is not published.[/] Import the orders again and run it again; or, if they are right, ask an approver and record the answer: the Plan approval page, or qms release record {found.Day:yyyy-MM-dd}.");
        return true;
    }

    private static void Say(ReleaseCase found)
    {
        foreach (DemandAlert doubt in found.Doubts) AnsiConsole.MarkupLine($"[yellow]! {Markup.Escape(DemandAlerts.Say(doubt))}[/]");
        if (found.Answer is ApprovalAnswer a)
            AnsiConsole.MarkupLine(found.Earlier
                ? $"[yellow]{Markup.Escape(a.ApproverName)} answered about other data ({a.State}, {a.On:yyyy-MM-dd}): ask again.[/]"
                : $"{(a.State == Approval.Approved ? "[green]✔[/]" : "·")} {Markup.Escape($"{a.State}: {a.ApproverName}, {a.ApproverTitle}, {a.On:yyyy-MM-dd}{(a.Note == null ? "" : $", {a.Note}")}; recorded by {a.RecordedBy}")}");
    }

    private static Command Show()
    {
        Argument<DateOnly> asOf = Cli.Date("as-of", "the day planned as of");
        Option<FileInfo?> config = Cli.Config();
        Command command = new("show", "What is in doubt of a day's plan, and how the question stands.") { asOf, config };
        command.SetAction(parsed =>
        {
            QmsConfig file = QmsConfig.Find(parsed.GetValue(config));
            Cli.Title("qms release show", $"{parsed.GetValue(asOf):yyyy-MM-dd}");
            if (!Held(Stores.Open(file, parsed.GetValue(asOf)), file)) AnsiConsole.MarkupLine("[green]✔[/] It may be published.");
            return 0;
        });
        return command;
    }

    private static Command Record()
    {
        Argument<DateOnly> asOf = Cli.Date("as-of", "the day planned as of");
        Argument<string> state = new Argument<string>("state") { Description = "that they were asked, or their answer" }.AcceptOnlyFromAmong(Approval.Asked, Approval.Approved, Approval.Declined);
        Option<string> approver = new("--approver") { Description = "the approver's e-mail (qms approver list)", Required = true, HelpName = "e-mail" };
        Option<string?> note = new("--note") { Description = "what they wrote, or the e-mail's subject; an approval needs it" };
        Option<string?> on = new("--on") { Description = "the day they answered (default today)", HelpName = "yyyy-MM-dd" };
        Option<FileInfo?> config = Cli.Config();
        Command command = new("record", "Records that an approver was asked, or their answer. Asking is done by e-mail, outside QMS.") { asOf, state, approver, note, on, config };
        command.SetAction(parsed =>
        {
            QmsConfig file = QmsConfig.Find(parsed.GetValue(config));
            DateOnly day = parsed.GetValue(asOf), answered = DateOnly.FromDateTime(DateTime.Today);
            Cli.Title("qms release record", $"{day:yyyy-MM-dd}");
            if (parsed.GetValue(on) is string given && !DateOnly.TryParseExact(given, "yyyy-MM-dd", out answered)) return Refuse($"--on: '{given}' is not a date written yyyy-MM-dd.");
            string path = Stores.Overrides(file), email = parsed.GetRequiredValue(approver).Trim();
            if (new Approvers(path).OfReleases().FirstOrDefault(a => string.Equals(a.Email, email, StringComparison.OrdinalIgnoreCase)) is not Approver who)
                return Refuse($"{email} may not release a plan: qms approver list, qms approver save --releases.");
            (ApprovalAnswer? answer, string? message) = new PlanReleases(path).Record(Stores.Open(file, day), parsed.GetRequiredValue(state), who.Id, answered, parsed.GetValue(note), Environment.UserName);
            if (answer == null) return Refuse(message!);
            AnsiConsole.MarkupLine($"[green]✔[/] Recorded: {answer.State}, {Markup.Escape(answer.ApproverName)}, {answer.On:yyyy-MM-dd}.{(answer.State == Approval.Approved ? $" Publish it: qms lake publish {day:yyyy-MM-dd}." : "")}");
            return 0;
        });
        return command;
    }

    private static int Refuse(string why)
    {
        AnsiConsole.MarkupLine($"[red]✖[/] {Markup.Escape(why)}");
        return 1;
    }
}
