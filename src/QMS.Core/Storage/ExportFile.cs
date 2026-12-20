using Polars.CSharp;

namespace QMS.Core.Storage;

/// <summary>A format a table is handed out in.</summary>
public sealed record ExportFormat(string Kind, string Name, string ContentType);

/// <summary>A frame written as a file people open: Excel, CSV or JSON.</summary>
public static class ExportFile
{
    public static readonly IReadOnlyList<ExportFormat> Formats =
    [
        new("xlsx", "Excel (.xlsx)", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"), new("csv", "CSV (.csv)", "text/csv"), new("json", "JSON (.json)", "application/json"),
    ];

    /// <summary>The format of that kind; null where there is none.</summary>
    public static ExportFormat? Of(string? kind) => Formats.FirstOrDefault(f => f.Kind == kind);

    public static void Write(DataFrame rows, string path, string kind, string sheet)
    {
        switch (kind)
        {
            case "csv": rows.WriteCsv(path); break;
            case "json": rows.WriteJson(path); break;
            case "xlsx": rows.WriteExcel(path, sheetName: sheet, autofit: true, freezeHeader: true); break;
            default: throw new ArgumentException($"A table is written as {string.Join(", ", Formats.Select(f => f.Kind))}, not {kind}.", nameof(kind));
        }
    }

    /// <summary>The file's bytes, to download; a CSV with a byte order mark, by which Excel knows the text is UTF-8.</summary>
    public static byte[] Bytes(DataFrame rows, string kind, string sheet)
    {
        string path = Path.Combine(Path.GetTempPath(), $"qms-export-{Guid.NewGuid():N}.{kind}");
        try
        {
            Write(rows, path, kind, sheet);
            byte[] written = File.ReadAllBytes(path);
            return kind == "csv" ? [.. System.Text.Encoding.UTF8.GetPreamble(), .. written] : written;
        }
        finally { File.Delete(path); }
    }
}
