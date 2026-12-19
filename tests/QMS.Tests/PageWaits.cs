using System.Runtime.CompilerServices;
using Bunit;

namespace QMS.Tests;

/// <summary>How long the pages' tests wait for what they expect: the pages read a lake, and bUnit's second is short where the machine is busy.</summary>
internal static class PageWaits
{
    [ModuleInitializer]
    internal static void Lengthen() => BunitContext.DefaultWaitTimeout = TimeSpan.FromSeconds(20);
}
