using System.Globalization;
using System.Text;
using Polars.CSharp;
using Polars.NET.Core.Exceptions;

namespace QMS.Core.Storage;

/// <summary>A CSV file another system made, uploaded: read as text, every column as it is written, its columns checked.</summary>
public static class CsvUpload
{
    public const long Most = 10 * 1024 * 1024;

    /// <summary>The file's rows, every value text; the caller disposes of them.</summary>
    /// <exception cref="ArgumentException">It is no such file, or its columns are not those allowed: the file is named.</exception>
    public static DataFrame Read(byte[] file, string name, IReadOnlyList<string> needed, IReadOnlyList<string> columns)
    {
        if (file.Length > Most) throw new ArgumentException($"{name} is too large. The maximum size is {Most / 1024 / 1024} MB.");
        string text;
        try { text = new UTF8Encoding(false, throwOnInvalidBytes: true).GetString(file).TrimStart('\uFEFF'); }
        catch (DecoderFallbackException) { throw new ArgumentException($"{name} is not a UTF-8 text file. In Excel, save it as \"CSV UTF-8 (comma delimited)\"."); }
        if (text.Contains('\0')) throw new ArgumentException($"{name} is not a CSV file.");
        if (string.IsNullOrWhiteSpace(text)) throw new ArgumentException($"{name} is empty.");
        string path = Path.Combine(Path.GetTempPath(), $"qms-upload-{Guid.NewGuid():N}.csv");
        DataFrame rows;
        try
        {
            File.WriteAllText(path, text, new UTF8Encoding(false));
            try { rows = DataFrame.ReadCsv(path, inferSchemaLength: 0, tryParseDates: false); }
            catch (PolarsException e) { throw new ArgumentException($"{name} cannot be read as a CSV file: {e.Message}"); }
        }
        finally { File.Delete(path); }
        string[] missing = [.. needed.Except(rows.Columns)], unknown = [.. rows.Columns.Except(columns)];
        if (missing.Length > 0 || unknown.Length > 0)
        {
            rows.Dispose();
            throw new ArgumentException($"{name}: " + string.Join(" ", new[]
            {
                missing.Length > 0 ? $"Missing columns: {string.Join(", ", missing)}." : null,
                unknown.Length > 0 ? $"Unknown columns: {string.Join(", ", unknown)}." : null,
            }.Where(m => m != null)) + $" Allowed columns: {string.Join(", ", columns)}.");
        }
        return rows;
    }

    /// <summary>One row's values, read as their columns say, a wrong one named with its row.</summary>
    public sealed class Row(DataFrame rows, int index, string name)
    {
        /// <summary>"tariffs.csv, row 3": the header is row 1.</summary>
        public string Said { get; } = $"{name}, row {index + 2}";

        public string? Text(string column) => rows.Columns.Contains(column) && rows.GetValue<string?>(index, column) is string v && v.Trim() != "" ? v.Trim() : null;

        public string Required(string column) => Text(column) ?? throw new ArgumentException($"{Said}: {column} is required.");

        public double? Number(string column) => Text(column) is not string v ? null
            : double.TryParse(v, NumberStyles.Float, CultureInfo.InvariantCulture, out double n) && double.IsFinite(n) ? n : throw new ArgumentException($"{Said}: {column} '{v}' is not a number.");

        public decimal? Amount(string column) => Text(column) is not string v ? null
            : decimal.TryParse(v, NumberStyles.Number, CultureInfo.InvariantCulture, out decimal n) ? n : throw new ArgumentException($"{Said}: {column} '{v}' is not an amount.");

        public DateOnly? Day(string column) => Text(column) is not string v ? null
            : DateOnly.TryParseExact(v, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out DateOnly d) ? d : throw new ArgumentException($"{Said}: {column} '{v}' is not a date written yyyy-MM-dd.");
    }
}
