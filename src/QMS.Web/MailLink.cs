namespace QMS.Web;

/// <summary>A link that opens the planner's own mail with a letter in it: QMS sends nothing itself.</summary>
public static class MailLink
{
    /// <summary>What a mail link may hold: some programs cut it at about two thousand characters.</summary>
    public const int Limit = 1_900;

    public static string Of(string to, string subject, string body) =>
        $"mailto:{Uri.EscapeDataString(to)}?subject={Uri.EscapeDataString(subject)}&body={Uri.EscapeDataString(body.Replace("\n", "\r\n"))}";
}
