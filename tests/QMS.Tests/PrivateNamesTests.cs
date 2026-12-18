using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;

namespace QMS.Tests;

/// <summary>Run where the private names are listed (.secrets/private-names, kept out of git).</summary>
public sealed class PrivateNamesFactAttribute : FactAttribute
{
    public PrivateNamesFactAttribute()
    {
        if (!File.Exists(PrivateNamesTests.List)) Skip = $"{PrivateNamesTests.List} is not on this machine.";
    }
}

/// <summary>
/// The repository is public: no name of the business QMS was built on may appear in what git would publish (the files
/// tracked and the new ones not ignored). The names are listed, one a line (# for a comment), in .secrets/private-names,
/// which is itself ignored: so the list stays private and the check runs on every regression. As Polars.NET checks that its
/// backend-neutral projects never mention Polars. A name matches as a whole word, in any case.
/// </summary>
public sealed class PrivateNamesTests
{
    public static string Root { get; } = Path.GetFullPath(Path.Combine(Here(), "../.."));

    public static string List { get; } = Path.Combine(Root, ".secrets", "private-names");

    private static string Here([CallerFilePath] string file = "") => Path.GetDirectoryName(file)!;

    [PrivateNamesFact]
    public void No_private_name_appears_in_what_git_would_publish()
    {
        string[] names = [.. File.ReadAllLines(List).Select(l => l.Trim()).Where(l => l.Length > 0 && !l.StartsWith('#'))];
        Assert.NotEmpty(names);
        Regex mention = new($@"\b({string.Join("|", names.Select(Regex.Escape))})\b", RegexOptions.IgnoreCase);

        List<string> found = [];
        foreach (string file in Published())
        {
            string path = Path.Combine(Root, file);
            if (!File.Exists(path) || IsBinary(path)) continue;
            int number = 0;
            foreach (string line in File.ReadLines(path))
            {
                number++;
                if (mention.Match(line) is { Success: true } m) found.Add($"{file}:{number}: '{m.Value}'  ->  {line.Trim()}");
            }
        }

        Assert.True(found.Count == 0, $"Private names in {found.Count} line{(found.Count == 1 ? "" : "s")}:\n" + string.Join('\n', found));
    }

    /// <summary>The files git tracks and the new ones it would add: not those it ignores.</summary>
    private static List<string> Published()
    {
        ProcessStartInfo start = new("git", "ls-files -z --cached --others --exclude-standard") { WorkingDirectory = Root, RedirectStandardOutput = true };
        using Process git = Process.Start(start)!;
        string output = git.StandardOutput.ReadToEnd();
        git.WaitForExit();
        Assert.Equal(0, git.ExitCode);
        return [.. output.Split('\0', StringSplitOptions.RemoveEmptyEntries).Distinct()];
    }

    private static bool IsBinary(string path)
    {
        Span<byte> head = stackalloc byte[8000];
        using FileStream stream = File.OpenRead(path);
        return head[..stream.Read(head)].Contains((byte)0);
    }
}
