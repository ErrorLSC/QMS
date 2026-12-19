using System.Globalization;
using QMS.Core.Decisions;
using QMS.Core.Demand;

namespace QMS.Web;

/// <summary>How big a plan is: the lines it orders now, what they are worth, and what its forecast of four weeks is worth, at standard cost.</summary>
public sealed record PlanSize(int Lines, double Ordered, double Forecast);

/// <summary>The plan that waits in the draft, beside the one published before it.</summary>
public sealed record PlanWaiting(ReleaseCase Case, PlanSize Size, DateOnly? Before, PlanSize? Earlier);

/// <summary>The e-mail that asks to publish a plan whose order history is in doubt. The planner reads it over, edits it and sends it themselves.</summary>
public static class ReleaseLetter
{
    public static string Subject(PlanWaiting plan) => Text($"Approval to publish the plan of {plan.Case.Day:yyyy-MM-dd} though order history may be missing");

    public static string Body(PlanWaiting plan, string to, string from)
    {
        List<string> lines =
        [
            $"Dear {to},", "", Text($"The supply plan of {plan.Case.Day:yyyy-MM-dd} is held, as the order history it is made of looks incomplete:"),
            .. plan.Case.Doubts.Select(d => "- " + DemandAlerts.Say(d)),
            "", "If orders are missing, the forecast is too low and we would buy too little. May I publish it all the same?", "",
            Text($"It orders {plan.Size.Lines:#,0} lines for {plan.Size.Ordered:#,0} yen now, and forecasts {plan.Size.Forecast:#,0} yen of demand in four weeks."),
        ];
        if (plan.Earlier is PlanSize before) lines.Add(Text($"The plan of {plan.Before:yyyy-MM-dd}, published before: {before.Lines:#,0} lines for {before.Ordered:#,0} yen, a forecast of {before.Forecast:#,0} yen."));
        lines.AddRange(["", "Best regards,", from]);
        return string.Join("\n", lines);
    }

    private static string Text(FormattableString text) => text.ToString(CultureInfo.InvariantCulture);
}
