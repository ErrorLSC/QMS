using Polars.CSharp;
using QMS.Core.Storage;

namespace QMS.Core.Shipments;

/// <summary>
/// A file of packing lists, one package a row: the shipment (<c>ShipmentNo</c>), the package (<c>PackageNo</c>), its outer
/// dimensions in centimetres (<c>LengthCm</c>, <c>WidthCm</c>, <c>HeightCm</c>) and weights (<c>NetKg</c>, <c>GrossKg</c>).
/// </summary>
public static class PackingListFile
{
    private static readonly string[] Needed = ["ShipmentNo", "PackageNo"];

    public static readonly IReadOnlyList<string> Columns = [.. Needed, "LengthCm", "WidthCm", "HeightCm", "NetKg", "GrossKg"];

    /// <exception cref="ArgumentException">It is no such file, or a row says too little or lists a package twice: the row is named.</exception>
    public static List<ShipmentPackage> Read(byte[] file, string name)
    {
        using DataFrame rows = CsvUpload.Read(file, name, Needed, Columns);
        if (rows.Height == 0) throw new ArgumentException($"{name} contains no packages.");
        List<ShipmentPackage> packages = [];
        for (int r = 0; r < rows.Height; r++)
        {
            CsvUpload.Row row = new(rows, r, name);
            ShipmentPackage p = new(row.Required("ShipmentNo"), row.Required("PackageNo"), row.Number("LengthCm"), row.Number("WidthCm"), row.Number("HeightCm"),
                row.Number("NetKg"), row.Number("GrossKg"));
            if (packages.Any(q => q.ShipmentNo == p.ShipmentNo && q.PackageNo == p.PackageNo))
                throw new ArgumentException($"{row.Said}: package {p.PackageNo} of shipment {p.ShipmentNo} is listed twice.");
            if (ShipmentDesk.Wrong(p) is string wrong) throw new ArgumentException($"{row.Said}: {wrong}");
            packages.Add(p);
        }
        return packages;
    }
}
