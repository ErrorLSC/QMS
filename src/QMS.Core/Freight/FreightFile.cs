using System.Globalization;
using System.Text;
using Polars.CSharp;
using Polars.NET.Core.Exceptions;

namespace QMS.Core.Freight;

/// <summary>
/// A file of tariffs another system made, one a row: <c>Charged</c> is <c>quantity</c> (with <c>Base</c> and <c>PerTon</c>)
/// or <c>unit</c> (with <c>Unit</c>, <c>Price</c>, <c>Kg</c>, <c>Litres</c> and, for a truck, <c>LengthM</c>); the lane is
/// <c>Mode</c>, <c>FromType</c>, <c>From</c>, <c>ToType</c>, <c>To</c>; <c>ValidFrom</c> and <c>ValidTo</c> (yyyy-MM-dd) may be left empty.
/// </summary>
public static class FreightFile
{
    public const long Most = 10 * 1024 * 1024;

    private static readonly string[] Needed = ["Charged", "Mode", "FromType", "From", "ToType", "To"];

    public static readonly IReadOnlyList<string> Columns = [.. Needed, "Unit", "Base", "PerTon", "Price", "Kg", "Litres", "LengthM", "ValidFrom", "ValidTo"];

    /// <exception cref="ArgumentException">It is no such file, or a row says too little: the row is named.</exception>
    public static (List<FreightRate> Rates, List<FreightUnit> Units) Read(byte[] file, string name)
    {
        if (file.Length > Most) throw new ArgumentException($"{name} is too large. The maximum size is {Most / 1024 / 1024} MB.");
        string text;
        try { text = new UTF8Encoding(false, throwOnInvalidBytes: true).GetString(file).TrimStart('\uFEFF'); }
        catch (DecoderFallbackException) { throw new ArgumentException($"{name} is not a UTF-8 text file. In Excel, save it as \"CSV UTF-8 (comma delimited)\"."); }
        if (text.Contains('\0')) throw new ArgumentException($"{name} is not a CSV file.");
        if (string.IsNullOrWhiteSpace(text)) throw new ArgumentException($"{name} is empty.");
        string path = Path.Combine(Path.GetTempPath(), $"qms-freight-{Guid.NewGuid():N}.csv");
        try
        {
            File.WriteAllText(path, text, new UTF8Encoding(false));
            DataFrame rows;
            try { rows = DataFrame.ReadCsv(path, inferSchemaLength: 0, tryParseDates: false); }
            catch (PolarsException e) { throw new ArgumentException($"{name} cannot be read as a CSV file: {e.Message}"); }
            using (rows) return Tariffs(rows, name);
        }
        finally { File.Delete(path); }
    }

    private static (List<FreightRate>, List<FreightUnit>) Tariffs(DataFrame rows, string name)
    {
        string[] missing = [.. Needed.Except(rows.Columns)], unknown = [.. rows.Columns.Except(Columns)];
        if (missing.Length > 0 || unknown.Length > 0)
            throw new ArgumentException($"{name}: " + string.Join(" ", new[]
            {
                missing.Length > 0 ? $"Missing columns: {string.Join(", ", missing)}." : null,
                unknown.Length > 0 ? $"Unknown columns: {string.Join(", ", unknown)}." : null,
            }.Where(m => m != null)) + $" Allowed columns: {string.Join(", ", Columns)}.");
        if (rows.Height == 0) throw new ArgumentException($"{name} contains no tariffs.");
        List<FreightRate> rates = [];
        List<FreightUnit> units = [];
        for (int r = 0; r < rows.Height; r++)
        {
            string row = $"{name}, row {r + 2}";
            string? Text(string column) => rows.Columns.Contains(column) && rows.GetValue<string?>(r, column) is string v && v.Trim() != "" ? v.Trim() : null;
            double? Number(string column) => Text(column) is not string v ? null
                : double.TryParse(v, NumberStyles.Float, CultureInfo.InvariantCulture, out double n) ? n : throw new ArgumentException($"{row}: {column} '{v}' is not a number.");
            double Required(string column) => Number(column) ?? throw new ArgumentException($"{row}: {column} is required.");
            DateOnly? Day(string column) => Text(column) is not string v ? null
                : DateOnly.TryParseExact(v, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out DateOnly d) ? d : throw new ArgumentException($"{row}: {column} '{v}' is not a date written yyyy-MM-dd.");
            FreightNode from = new(Text("FromType") ?? "", Text("From") ?? ""), to = new(Text("ToType") ?? "", Text("To") ?? "");
            string mode = Text("Mode") ?? "";
            switch (Text("Charged")?.ToLowerInvariant())
            {
                case "quantity":
                    rates.Add(new(mode, from, to, Required("Base"), Required("PerTon"), ValidFrom: Day("ValidFrom"), ValidTo: Day("ValidTo")));
                    break;
                case "unit":
                    units.Add(new(mode, from, to, Text("Unit") ?? "", Required("Price"), Required("Kg"), Required("Litres"), Number("LengthM"), ValidFrom: Day("ValidFrom"), ValidTo: Day("ValidTo")));
                    break;
                default:
                    throw new ArgumentException($"{row}: Charged must be quantity or unit.");
            }
        }
        return (rates, units);
    }
}
