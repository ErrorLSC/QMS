using System.Diagnostics;
using Microsoft.Data.Sqlite;

namespace QMS.Tests;

/// <summary>A small test environment, made, imported and planned once by the command itself, as anyone would.</summary>
public sealed class MockEnvironment : IDisposable
{
    public string Root { get; } = Path.Combine(Path.GetTempPath(), $"qms-mock-{Guid.NewGuid():N}");

    public string Output { get; }

    public int ExitCode { get; }

    public MockEnvironment()
    {
        ProcessStartInfo start = new("dotnet", [Path.Combine(AppContext.BaseDirectory, "qms.dll"), "mock", Root, "--scale", "0.15"]) { RedirectStandardOutput = true, WorkingDirectory = Path.GetTempPath() };
        using Process qms = Process.Start(start)!;
        Output = qms.StandardOutput.ReadToEnd();
        qms.WaitForExit();
        ExitCode = qms.ExitCode;
    }

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        if (Directory.Exists(Root)) Directory.Delete(Root, recursive: true);
    }
}
