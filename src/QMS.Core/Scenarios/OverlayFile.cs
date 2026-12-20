using System.Text;
using Polars.CSharp;
using Polars.NET.Core.Exceptions;
using QMS.Core.Storage;

namespace QMS.Core.Scenarios;

/// <summary>A scenario's changes as a CSV file: a header, a row a cell, every column read as text.</summary>
public static class OverlayFile
{
    /// <summary>The largest file taken, in bytes: some hundred thousand rows.</summary>
    public const int Most = 10 * 1024 * 1024;

    private static readonly string[] Needed = ["Table", "Column", "Value"];

    /// <summary>The columns there may be: those needed, the keys as the table of each row has them, and why.</summary>
    public static readonly IReadOnlyList<string> Columns = [.. Needed, "ITEMNUM", "Warehouse", "VendorCode", "TransportMode", "Reason", "Note"];

    /// <exception cref="ArgumentException">It is no such file.</exception>
    public static List<ScenarioOverlay> Read(byte[] file, string name)
    {
        if (file.Length > Most) throw new ArgumentException($"{name} is too large. The maximum size is {Most / 1024 / 1024} MB.");
        string text;
        try { text = new UTF8Encoding(false, throwOnInvalidBytes: true).GetString(file).TrimStart('\uFEFF'); }
        catch (DecoderFallbackException) { throw new ArgumentException($"{name} is not a UTF-8 text file. In Excel, save it as \"CSV UTF-8 (comma delimited)\"."); }
        if (text.Contains('\0')) throw new ArgumentException($"{name} is not a CSV file.");
        if (string.IsNullOrWhiteSpace(text)) throw new ArgumentException($"{name} is empty.");
        string path = Path.Combine(Path.GetTempPath(), $"qms-import-{Guid.NewGuid():N}.csv");
        try
        {
            File.WriteAllText(path, text, new UTF8Encoding(false));
            using DataFrame rows = Parsed(path, name);
            return Cells(rows, name);
        }
        finally { File.Delete(path); }
    }

    /// <summary>How many of the changes refused are named: the rest are counted.</summary>
    private const int Named = 20;

    /// <summary>Sets every cell of the file in the scenario, or none: each says why, by a reason of the list for it or a note.</summary>
    /// <returns>The cells set, and how many of them were not set before.</returns>
    /// <exception cref="ArgumentException">It is no such file, or some rows break the rules: they are named.</exception>
    public static (int Set, int New) Import(ScenarioStore store, long scenario, byte[] file, string name, ITableStore masters, string by)
    {
        List<ScenarioOverlay> cells = Read(file, name);
        try
        {
            if (cells.Where(c => c.ReasonCode == null && c.Note == null).Select(c => $"{c.Cell}: A reason is required.").ToList() is { Count: > 0 } unsaid) throw new OverlayException(unsaid);
            return (cells.Count, store.Set(scenario, cells, masters, by));
        }
        catch (OverlayException e) when (e.Problems.Count > Named)
        {
            throw new ArgumentException($"{e.Problems.Count} changes were rejected, including:\n  {string.Join("\n  ", e.Problems.Take(Named))}");
        }
    }

    private static DataFrame Parsed(string path, string name)
    {
        try { return DataFrame.ReadCsv(path, inferSchemaLength: 0, tryParseDates: false); }
        catch (PolarsException e) { throw new ArgumentException($"{name} cannot be read as a CSV file: {e.Message}"); }
    }

    private static List<ScenarioOverlay> Cells(DataFrame rows, string name)
    {
        string[] missing = [.. Needed.Except(rows.Columns)], unknown = [.. rows.Columns.Except(Columns)];
        if (missing.Length > 0 || unknown.Length > 0)
            throw new ArgumentException($"{name}: " + string.Join(" ", new[]
            {
                missing.Length > 0 ? $"Missing columns: {string.Join(", ", missing)}." : null,
                unknown.Length > 0 ? $"Unknown columns: {string.Join(", ", unknown)}." : null,
            }.Where(m => m != null)) + $" Allowed columns: {string.Join(", ", Columns)}.");
        if (rows.Height == 0) throw new ArgumentException($"{name} contains no changes.");
        string? Text(int row, string column) => rows.Columns.Contains(column) && rows.GetValue<string?>(row, column) is string v && v.Trim() != "" ? v.Trim() : null;
        return [.. Enumerable.Range(0, (int)rows.Height).Select(r => new ScenarioOverlay(
            Text(r, "Table") ?? "", Text(r, "ITEMNUM"), Text(r, "Warehouse"), Text(r, "VendorCode"), Text(r, "TransportMode"),
            Text(r, "Column") ?? "", Text(r, "Value") ?? "", Text(r, "Note"), Text(r, "Reason")))];
    }
}
