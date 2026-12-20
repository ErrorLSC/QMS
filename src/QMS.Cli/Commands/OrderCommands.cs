using QMS.Core.Runs;
using System.CommandLine;
using QMS.Core.Decisions;
using QMS.Core.Demand;
using QMS.Core.Storage;
using Spectre.Console;

namespace QMS.Cli.Commands;

/// <summary>`qms order`: the plan lines the planners approved, for the buyers to place: listed, exported (CSV, JSON or Excel).</summary>
internal static class OrderCommands
{
    public static Command Order() => new("order", "The plan lines the planners approved or changed, for the buyers: list what is to be sent, export it.")
    {
        List(), Export(),
    };

    private static Option<DateOnly?> Day() => new("--day") { Description = "the plan's day; else the newest published", HelpName = "yyyy-MM-dd" };

    private static (BuyerOrders Orders, DateOnly? Day) Open(QmsConfig config, DateOnly? day)
    {
        PlanLake lake = Stores.Reading(config).Lake;
        string path = Stores.Overrides(config);
        return (new(new Worklist(lake, new DecisionStore(path)), path), day ?? (lake.Has(MrpTable.Name) ? lake.LatestDay(MrpTable.Name, DateOnly.MaxValue, PlanLake.Main) : null));
    }

    private static Command List()
    {
        Option<DateOnly?> on = Day();
        Option<bool> all = new("--all") { Description = "the lines the buyers have already too" };
        Option<FileInfo?> config = Cli.Config();
        Command command = new("list", "The lines an export would send now: new, changed or cancelled since the last.") { on, all, config };
        command.SetAction(parsed =>
        {
            var (orders, day) = Open(QmsConfig.Find(parsed.GetValue(config)), parsed.GetValue(on));
            Cli.Title("qms order list", day is DateOnly d ? $"the plan of {d:yyyy-MM-dd}" : null);
            if (day is not DateOnly plan || orders.Open(plan, parsed.GetValue(all)) is not var (lines, held)) return NotPublished(day);
            if (lines.Count == 0) Cli.Note("Nothing for the buyers: no line approved, changed or cancelled since the last export.");
            else Show(lines);
            Show(held);
            return 0;
        });
        return command;
    }

    private static Command Export()
    {
        Argument<FileInfo> to = new("file") { Description = "where to write: .csv, .json or .xlsx", HelpName = "orders.xlsx" };
        Option<string?> format = FrameFile.Format();
        Option<DateOnly?> on = Day();
        Option<bool> all = new("--all") { Description = "the lines the buyers have already too, marked sent" };
        Option<FileInfo?> config = Cli.Config();
        Command command = new(
            "export", "Writes the lines for the buyers, what is new, changed or cancelled since the last export, and records it, so that no line is sent twice.")
        {
            to, format, on, all, config,
        };
        command.SetAction(parsed =>
        {
            FileInfo file = parsed.GetRequiredValue(to);
            var (orders, day) = Open(QmsConfig.Find(parsed.GetValue(config)), parsed.GetValue(on));
            Cli.Title("qms order export", file.FullName);
            if (FrameFile.Kind(file, parsed.GetValue(format)) is not string kind) return 1;
            if (day is not DateOnly plan) return NotPublished(day);
            try
            {
                if (orders.Export(plan, file.FullName, (rows, path) => FrameFile.Write(rows, path, kind, "orders"), Environment.UserName, parsed.GetValue(all)) is not var (export, held))
                    return NotPublished(day);
                if (export == null) Cli.Note("Nothing for the buyers since the last export: no file written.");
                else
                {
                    Show(export.Lines);
                    AnsiConsole.MarkupLine($"[green]✔[/] Export {export.Id} of the plan of {plan:yyyy-MM-dd}: {export.Lines.Count} lines written as {kind} to {Markup.Escape(file.FullName)}.");
                }
                Show(held);
                return 0;
            }
            catch (IOException e)
            {
                AnsiConsole.MarkupLine($"[red]✖[/] {Markup.Escape(e.Message)}");
                return 1;
            }
        });
        return command;
    }

    private static int NotPublished(DateOnly? day)
    {
        AnsiConsole.MarkupLine(day is DateOnly d
            ? $"[red]✖[/] No plan of {d:yyyy-MM-dd} is published: only published lines are decided on."
            : "[red]✖[/] No plan is published yet (qms run, then qms lake publish).");
        return 1;
    }

    private static void Show(IReadOnlyList<BuyerLine> lines)
    {
        Table table = Cli.Table(null, "", "Vendor", "Mode", "Item", "Wh", "Quantity", "Kg", "Sent", "Planned", "Arrives", "To sail", "Decided or approved by");
        foreach (BuyerLine l in lines)
            table.AddRow(
                l.Action switch
                {
                    BuyerOrders.New => "[green]new[/]", BuyerOrders.Change => "[yellow]change[/]", BuyerOrders.Cancel => "[red]cancel[/]", _ => "[grey]sent[/]",
                },
                Markup.Escape(l.VendorCode), Markup.Escape(l.TransportMode), Markup.Escape(l.ITEMNUM), Markup.Escape(l.Warehouse), $"{l.Quantity:N0}", l.GrossKg is double kg ? $"{kg:N1}" : "",
                l.SentQty == 0 ? "" : $"{l.SentQty:N0}", $"{l.RecommendedQty:N0}", $"{l.ArrivalDate:yyyy-MM-dd}", l.SuggestedSailing is DateOnly s ? $"week of {s:MM-dd}" : "", Markup.Escape(l.ApprovedBy ?? l.DecidedBy));
        AnsiConsole.Write(table);
    }

    private static void Show(HeldBack held)
    {
        if (held.Undecided + held.Rejected > 0) Cli.Note($"Not for the buyers: {held.Undecided:N0} lines undecided, {held.Rejected:N0} rejected.");
        if (held.Stale > 0)
            AnsiConsole.MarkupLine($"[yellow]{held.Stale:N0} {(held.Stale == 1 ? "line was" : "lines were")} decided on an earlier version of the plan: held back until decided again.[/]");
        foreach (LargeOrder o in held.Unapproved)
            AnsiConsole.MarkupLine(
                $"[yellow]Held: {Markup.Escape($"{o.Line.ITEMNUM} {o.Line.Warehouse} {o.Line.VendorCode} {o.Line.TransportMode}")}, {o.Quantity:N0}{(o.Waited > 0 ? $", {o.Waited:N0} of them waited for by customers" : "")}: {o.Amount:N0} yen of replenishment needs an approval ({(o.State == Approval.Asked ? $"asked {Markup.Escape(o.Answer!.ApproverName)}" : o.State == Approval.Declined ? $"declined by {Markup.Escape(o.Answer!.ApproverName)}" : "not asked yet")}): the Large orders page.[/]");
        foreach (LightSailing s in held.Light)
            AnsiConsole.MarkupLine(
                $"[yellow]The box from {Markup.Escape(s.VendorCode)} in the week of {s.ShipWeekStart:yyyy-MM-dd} no longer pays: {s.DecidedKg / 1000:N1} t as decided, {s.PlannedKg / 1000:N1} planned, LCL is cheaper under {s.BoxFromKg / 1000:N1}.[/]");
        foreach (SentLine s in held.Gone)
            AnsiConsole.MarkupLine(
                $"[yellow]Sent before, and no longer in the plan: {Markup.Escape($"{s.ITEMNUM} {s.Warehouse} {s.VendorCode} {s.TransportMode}")}, {s.Quantity:N0}: tell the buyers whether to keep it.[/]");
    }
}
