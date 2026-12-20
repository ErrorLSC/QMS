using QMS.Core.Runs;

namespace QMS.Cli;

/// <summary>A command that writes the lake takes its turn with the pages' and the API's jobs, and is recorded with them.</summary>
internal static class LakeTurn
{
    /// <exception cref="NoStoreException">The lake is being written by another, or the settings name none.</exception>
    public static T Take<T>(QmsConfig file, string kind, string subject, Func<LakeWork, T> work, DateOnly? day = null, long? scenario = null)
    {
        string lake = file.PlanLake?.Root ?? throw new NoStoreException("The settings have no [lake] path.");
        // Said in a line, as a missing store is, and not as a failure of the program.
        try { return new LakeJobs(lake, file.OverridesPath).Do(kind, subject, Environment.UserName, work, day, scenario); }
        catch (LakeBusyException busy) { throw new NoStoreException(busy.Message); }
    }
}
