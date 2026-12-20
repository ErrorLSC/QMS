using System.Globalization;
using QMS.Core.Accounts;
using QMS.Core.Decisions;

namespace QMS.Core.Scenarios;

/// <summary>A reason as it is given; without a code it is a new one, and gets one of its own.</summary>
/// <param name="For">What it is for (<see cref="ReasonDesk.Uses"/>).</param>
public sealed record ReasonTerms(string For, string? Code, string Label, bool NeedsNote = false, long? Sort = null);

/// <summary>The lists of reasons planners choose from, kept by a manager: for the pages and the API alike, whoever asks is checked here.</summary>
public sealed class ReasonDesk(DecisionStore decisions, InputReasons input)
{
    /// <summary>The list of an order decided at another quantity than recommended; the others are the input's.</summary>
    public const string Order = "order";

    /// <summary>What there are reasons for, and how it is called.</summary>
    public static readonly IReadOnlyList<(string Use, string Name)> Uses =
    [
        (Order, "Another quantity than recommended"), (InputReasons.Forecast, "A forecast of one's own"), (InputReasons.Prepare, "A vendor's prepare days"), (InputReasons.Transport, "Transport days"),
        (InputReasons.Master, "Master data"), (InputReasons.Priority, "A route's priority"), (InputReasons.End, "Ending early what is in force"), (InputReasons.Withdraw, "Withdrawing a change asked of the ERP"),
        (InputReasons.Inactive, "Leaving an item out of planning"),
    ];

    /// <exception cref="ArgumentException">There is no such list.</exception>
    public List<Reason> List(string use, bool retired = false) => use == Order ? decisions.Reasons(retired) : input.List(use, retired);

    /// <summary>What was changed of the lists, the newest first; or why one may not see it.</summary>
    public (List<ReasonEvent> Events, string? Refusal) Events(Person by) => by.Lacks(Right.Reasons) is string no ? ([], no) : (input.Events(), null);

    /// <summary>Adds a reason, or gives the one of that code another label, note rule and place; one retired comes back.</summary>
    public (Reason? Saved, string? Refusal) Save(Person by, ReasonTerms terms)
    {
        if (by.Lacks(Right.Reasons) is string no) return (null, no);
        Reason? saved = null;
        string? refusal = Try(() =>
        {
            string use = terms.For ?? "", label = terms.Label ?? "", code = terms.Code ?? Named(use, label);
            saved = use == Order ? decisions.SaveReason(by.Login, code, label, terms.NeedsNote, terms.Sort) : input.Save(by.Login, use, code, label, terms.NeedsNote, terms.Sort);
        });
        return (saved, refusal);
    }

    /// <summary>Retires a reason: it is chosen no more, and what gave it keeps it.</summary>
    public string? Retire(Person by, string use, string code) => by.Lacks(Right.Reasons) ?? Try(() =>
    {
        if (use == Order) decisions.RetireReason(by.Login, code);
        else input.Retire(by.Login, use, code);
    });

    /// <summary>A code no reason of the list has: the label's first words, or a number where it has none in Latin letters.</summary>
    private string Named(string use, string label)
    {
        string[] words = new string([.. label.ToLowerInvariant().Select(c => char.IsAsciiLetterOrDigit(c) ? c : ' ')]).Split(' ', StringSplitOptions.RemoveEmptyEntries);
        string code = string.Join('_', words.SkipWhile(w => !char.IsAsciiLetter(w[0])).Take(4));
        if (code.Length == 0) code = "reason";
        HashSet<string> taken = [.. List(use, retired: true).Select(r => r.Code)];
        return Enumerable.Range(1, taken.Count + 1).Select(n => n == 1 ? code : code + "_" + n.ToString(CultureInfo.InvariantCulture)).First(c => !taken.Contains(c));
    }

    private static string? Try(Action work)
    {
        try { work(); return null; }
        catch (ArgumentException e) { return e.ParamName is string p ? e.Message.Replace($" (Parameter '{p}')", "") : e.Message; }
    }
}
