using System.Runtime.CompilerServices;
using Bunit;

namespace QMS.Tests;

/// <summary>How long the pages' tests wait for what they expect: the pages read a lake, and bUnit's second is short where the machine is busy.</summary>
internal static class PageWaits
{
    [ModuleInitializer]
    internal static void Lengthen() => BunitContext.DefaultWaitTimeout = TimeSpan.FromSeconds(20);

    /// <summary>Deletes a test's folder: a page gone may still be looking something up there, which ends by itself.</summary>
    internal static void DeleteFolder(string path)
    {
        for (int tries = 0; ; tries++)
        {
            Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
            try { Directory.Delete(path, recursive: true); return; }
            catch (DirectoryNotFoundException) { return; }
            catch (IOException) when (tries < 50) { Thread.Sleep(100); }
        }
    }
}
