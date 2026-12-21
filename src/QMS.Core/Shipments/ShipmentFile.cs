using Polars.CSharp;
using QMS.Core.Freight;
using QMS.Core.Storage;

namespace QMS.Core.Shipments;

/// <summary>
/// A file of shipments as the international invoices carry them, one invoice line a row: the shipment (<c>ShipmentNo</c>,
/// the waybill), its invoice (<c>InvoiceNo</c>, <c>InvoiceDate</c>, <c>Currency</c>, <c>Freight</c>, <c>GoodsValue</c>),
/// where from and to (<c>Mode</c>, <c>FromType</c>, <c>From</c>, <c>ToType</c>, <c>To</c>, <c>Port</c>), its dates
/// (<c>Shipped</c>, <c>Arrived</c>, <c>Delivered</c>), weights and volume (<c>NetKg</c>, <c>GrossKg</c>, <c>Litres</c>, <c>ChargeableKg</c>) and
/// the PO line (<c>PONUM</c>, <c>POLINE</c>, <c>ITEMNUM</c>, <c>Quantity</c>). What is the shipment's or the invoice's is
/// repeated on each of its rows, or written once; a row without a PO line gives an invoice with no lines.
/// </summary>
public static class ShipmentFile
{
    private static readonly string[] Needed = ["ShipmentNo", "InvoiceNo", "InvoiceDate", "Currency", "Mode", "FromType", "From", "ToType", "To"];

    public static readonly IReadOnlyList<string> Columns =
        [.. Needed, "Port", "Shipped", "Arrived", "Delivered", "NetKg", "GrossKg", "Litres", "ChargeableKg", "Freight", "GoodsValue", "PONUM", "POLINE", "ITEMNUM", "Quantity"];

    /// <summary>The shipments of the file, each marked as coming from <paramref name="source"/>.</summary>
    /// <exception cref="ArgumentException">It is no such file, or a row says too little or disagrees with another of its shipment: the row is named.</exception>
    public static List<Shipment> Read(byte[] file, string name, string source = ShipmentSources.Imported)
    {
        using DataFrame rows = CsvUpload.Read(file, name, Needed, Columns);
        if (rows.Height == 0) throw new ArgumentException($"{name} contains no shipments.");
        List<(string No, CsvUpload.Row Row)> read = [.. Enumerable.Range(0, (int)rows.Height).Select(r => new CsvUpload.Row(rows, r, name)).Select(r => (r.Required("ShipmentNo"), r))];
        return [.. read.GroupBy(r => r.No, StringComparer.Ordinal).Select(g => Of(g.Key, [.. g.Select(x => x.Row)], source))];
    }

    private static Shipment Of(string no, List<CsvUpload.Row> rows, string source)
    {
        T? One<T>(string what, Func<CsvUpload.Row, T?> value, IEnumerable<CsvUpload.Row>? among = null)
        {
            T? found = default;
            CsvUpload.Row? first = null;
            foreach (CsvUpload.Row row in among ?? rows)
            {
                if (value(row) is not T v) continue;
                if (first == null) (found, first) = (v, row);
                else if (!EqualityComparer<T>.Default.Equals(found, v))
                    throw new ArgumentException($"{row.Said}: {what} differs from {first.Said} of the same {(among == null ? $"shipment {no}" : "invoice")}.");
            }
            return found;
        }
        List<ShipmentInvoice> invoices = [];
        List<ShipmentLine> lines = [];
        foreach (IGrouping<string, CsvUpload.Row> invoice in rows.GroupBy(r => r.Required("InvoiceNo"), StringComparer.Ordinal))
        {
            invoices.Add(new(invoice.Key, One("InvoiceDate", r => r.Day("InvoiceDate"), invoice) ?? throw new ArgumentException($"{invoice.First().Said}: InvoiceDate is required."),
                One("Currency", r => r.Text("Currency")?.ToUpperInvariant(), invoice)!, One("GoodsValue", r => r.Amount("GoodsValue"), invoice), One("Freight", r => r.Amount("Freight"), invoice)));
            foreach (CsvUpload.Row row in invoice)
            {
                string?[] po = [row.Text("PONUM"), row.Text("POLINE"), row.Text("ITEMNUM")];
                double? quantity = row.Number("Quantity");
                if (po.All(p => p == null) && quantity == null) continue;
                if (po.Any(p => p == null) || quantity == null) throw new ArgumentException($"{row.Said}: a PO line needs PONUM, POLINE, ITEMNUM and Quantity.");
                if (lines.Any(l => l.InvoiceNo == invoice.Key && l.PONUM == po[0] && l.POLINE == po[1]))
                    throw new ArgumentException($"{row.Said}: PO line {po[0]}-{po[1]} is listed twice on invoice {invoice.Key}.");
                lines.Add(new(invoice.Key, po[0]!, po[1]!, po[2]!, quantity.Value));
            }
        }
        DateOnly shipped = One("Shipped", r => r.Day("Shipped")) ?? invoices.Min(i => i.InvoiceDate);
        return new(no, One("Mode", r => r.Text("Mode"))!, new(One("FromType", r => r.Text("FromType"))!, One("From", r => r.Text("From"))!),
            new(One("ToType", r => r.Text("ToType"))!, One("To", r => r.Text("To"))!), One("Port", r => r.Text("Port")), shipped, One("Arrived", r => r.Day("Arrived")),
            One("Delivered", r => r.Day("Delivered")), One("NetKg", r => r.Number("NetKg")), One("GrossKg", r => r.Number("GrossKg")), One("Litres", r => r.Number("Litres")),
            source, invoices, lines, ChargeableKg: One("ChargeableKg", r => r.Number("ChargeableKg")));
    }
}
