using System.CommandLine;
using Polars.CSharp;
using QMS.Core.Storage;
using Spectre.Console;

namespace QMS.Cli;

/// <summary>A frame written to a file people open: CSV, JSON or Excel.</summary>
internal static class FrameFile
{
    private static readonly string[] Kinds = [.. ExportFile.Formats.Select(f => f.Kind)];

    public static Option<string?> Format()
    {
        Option<string?> format = new("--format") { Description = "csv, json or xlsx; else by the file's extension", HelpName = "format" };
        format.AcceptOnlyFromAmong(Kinds);
        return format;
    }

    /// <summary>The kind asked for, else the file's extension; null, and said, where that is none of them.</summary>
    public static string? Kind(FileInfo file, string? format)
    {
        string kind = format ?? file.Extension.TrimStart('.').ToLowerInvariant();
        if (Kinds.Contains(kind)) return kind;
        AnsiConsole.MarkupLine($"[red]✖[/] {Markup.Escape(file.Name)}: give --format csv, json or xlsx, or a file of one of those extensions.");
        return null;
    }

    public static void Write(DataFrame rows, string path, string kind, string sheet) => ExportFile.Write(rows, path, kind, sheet);
}
