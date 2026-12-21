using Polars.CSharp;
using QMS.Core.Storage;

namespace QMS.Core.Shipments;

/// <summary>A file of the containers shipments went in, one a row: <c>ShipmentNo</c>, <c>ContainerNo</c>, <c>Type</c> (such as 20GP) and <c>SealNo</c>.</summary>
public static class ContainerListFile
{
    private static readonly string[] Needed = ["ShipmentNo", "ContainerNo", "Type"];

    public static readonly IReadOnlyList<string> Columns = [.. Needed, "SealNo"];

    /// <exception cref="ArgumentException">It is no such file, or a row says too little or lists a container twice: the row is named.</exception>
    public static List<ShipmentContainer> Read(byte[] file, string name)
    {
        using DataFrame rows = CsvUpload.Read(file, name, Needed, Columns);
        if (rows.Height == 0) throw new ArgumentException($"{name} contains no containers.");
        List<ShipmentContainer> containers = [];
        for (int r = 0; r < rows.Height; r++)
        {
            CsvUpload.Row row = new(rows, r, name);
            ShipmentContainer c = new(row.Required("ShipmentNo"), Code(row.Required("ContainerNo")), Code(row.Required("Type")), row.Text("SealNo"));
            if (containers.Any(o => o.ShipmentNo == c.ShipmentNo && o.ContainerNo == c.ContainerNo))
                throw new ArgumentException($"{row.Said}: container {c.ContainerNo} of shipment {c.ShipmentNo} is listed twice.");
            containers.Add(c);
        }
        return containers;
    }

    /// <summary>A container number or type as written on the bill of lading: capitals, without spaces.</summary>
    public static string Code(string text) => string.Concat(text.Where(c => !char.IsWhiteSpace(c))).ToUpperInvariant();
}
