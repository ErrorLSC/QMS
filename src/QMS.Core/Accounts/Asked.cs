namespace QMS.Core.Accounts;

/// <summary>What a desk does when it is asked: the work done, or why it was refused, in words for whoever asked.</summary>
internal static class Asked
{
    /// <summary>Does the work; why it was refused, else null.</summary>
    public static string? Try(Action work)
    {
        try { work(); return null; }
        catch (Exception e) when (e is ArgumentException or InvalidOperationException or InvalidDataException) { return Said(e); }
    }

    /// <summary>The message, without the name of the parameter, which says nothing to a planner.</summary>
    public static string Said(Exception e) => e is ArgumentException { ParamName: string p } ? e.Message.Replace($" (Parameter '{p}')", "") : e.Message;
}
