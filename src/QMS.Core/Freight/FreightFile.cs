using Polars.CSharp;
using QMS.Core.Storage;

namespace QMS.Core.Freight;

/// <summary>
/// A file of tariffs another system made, one a row: <c>Charged</c> is <c>quantity</c> (with <c>Base</c> and <c>PerTon</c>)
/// or <c>unit</c> (with <c>Unit</c>, <c>Price</c>, <c>Kg</c>, <c>Litres</c> and, for a truck, <c>LengthM</c>); the lane is
/// <c>Mode</c>, <c>FromType</c>, <c>From</c>, <c>ToType</c>, <c>To</c>; <c>ValidFrom</c> and <c>ValidTo</c> (yyyy-MM-dd) may be left empty.
/// </summary>
public static class FreightFile
{
    public const long Most = CsvUpload.Most;

    private static readonly string[] Needed = ["Charged", "Mode", "FromType", "From", "ToType", "To"];

    public static readonly IReadOnlyList<string> Columns = [.. Needed, "Unit", "Base", "PerTon", "Price", "Kg", "Litres", "LengthM", "ValidFrom", "ValidTo"];

    /// <exception cref="ArgumentException">It is no such file, or a row says too little: the row is named.</exception>
    public static (List<FreightRate> Rates, List<FreightUnit> Units) Read(byte[] file, string name)
    {
        using DataFrame rows = CsvUpload.Read(file, name, Needed, Columns);
        if (rows.Height == 0) throw new ArgumentException($"{name} contains no tariffs.");
        List<FreightRate> rates = [];
        List<FreightUnit> units = [];
        for (int r = 0; r < rows.Height; r++)
        {
            CsvUpload.Row row = new(rows, r, name);
            double Required(string column) => row.Number(column) ?? throw new ArgumentException($"{row.Said}: {column} is required.");
            FreightNode from = new(row.Text("FromType") ?? "", row.Text("From") ?? ""), to = new(row.Text("ToType") ?? "", row.Text("To") ?? "");
            string mode = row.Text("Mode") ?? "";
            switch (row.Text("Charged")?.ToLowerInvariant())
            {
                case "quantity":
                    rates.Add(new(mode, from, to, Required("Base"), Required("PerTon"), ValidFrom: row.Day("ValidFrom"), ValidTo: row.Day("ValidTo")));
                    break;
                case "unit":
                    units.Add(new(mode, from, to, row.Text("Unit") ?? "", Required("Price"), Required("Kg"), Required("Litres"), row.Number("LengthM"), ValidFrom: row.Day("ValidFrom"), ValidTo: row.Day("ValidTo")));
                    break;
                default:
                    throw new ArgumentException($"{row.Said}: Charged must be quantity or unit.");
            }
        }
        return (rates, units);
    }
}
