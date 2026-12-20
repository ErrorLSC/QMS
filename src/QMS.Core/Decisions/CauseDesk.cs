using QMS.Core.Accounts;

namespace QMS.Core.Decisions;

/// <summary>The words of the plan exceptions' causes, kept by a manager as the lists of reasons are: for the pages and the API alike, whoever asks is checked here.</summary>
public sealed class CauseDesk(CauseLabels labels)
{
    public List<CauseLabel> List() => labels.All();

    /// <summary>What was changed, the newest first; or why one may not see it.</summary>
    public (List<ChangeEntry> Events, string? Refusal) Events(Person by) => by.Lacks(Right.Reasons) is string no ? ([], no) : (labels.Events(), null);

    /// <summary>Words a cause anew; an action left null keeps its own.</summary>
    public (CauseLabel? Saved, string? Refusal) Save(Person by, string code, string? label, string? action)
    {
        if (by.Lacks(Right.Reasons) is string no) return (null, no);
        CauseLabel? saved = null;
        string? refusal = Asked.Try(() => saved = labels.Word(code, label ?? "", action, by.Login));
        return (saved, refusal);
    }
}
