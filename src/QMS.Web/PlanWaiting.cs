using QMS.Core.Decisions;
using QMS.Core.Demand;
using static System.FormattableString;

namespace QMS.Web;

/// <summary>How big a plan is: the lines it orders now, what they are worth, and what its forecast of four weeks is worth, at standard cost.</summary>
public sealed record PlanSize(int Lines, double Ordered, double Forecast);

/// <summary>The plan that waits in the draft, beside the one published before it.</summary>
public sealed record PlanWaiting(ReleaseCase Case, PlanSize Size, DateOnly? Before, PlanSize? Earlier);

/// <summary>The e-mail that asks to publish a plan whose order history is in doubt. The planner reads it over, edits it and sends it themselves.</summary>
public static class ReleaseLetter
{
    public static string Subject(PlanWaiting plan) => Invariant($"Approval request: publication of the plan of {plan.Case.Day:yyyy-MM-dd} with potentially incomplete order history");

    public static string Body(PlanWaiting plan, string to, string from)
    {
        List<string> lines =
        [
            $"Dear {to},", "", Invariant($"The supply plan of {plan.Case.Day:yyyy-MM-dd} is on hold because its order history may be incomplete:"),
            .. plan.Case.Doubts.Select(d => "- " + DemandAlerts.Say(d)),
            "", "If orders are missing, the forecast would be too low and purchasing quantities insufficient. I would like to request your approval to publish the plan nevertheless.", "",
            Invariant($"The plan contains {plan.Size.Lines:#,0} order lines with a value of {plan.Size.Ordered:#,0} yen and a four-week forecast of {plan.Size.Forecast:#,0} yen."),
        ];
        if (plan.Earlier is PlanSize before) lines.Add(Invariant($"For comparison, the previous plan of {plan.Before:yyyy-MM-dd} contained {before.Lines:#,0} order lines with a value of {before.Ordered:#,0} yen and a forecast of {before.Forecast:#,0} yen."));
        lines.AddRange(["", "Best regards,", from]);
        return string.Join("\n", lines);
    }
}
