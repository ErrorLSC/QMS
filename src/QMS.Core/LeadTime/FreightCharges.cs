using Polars.CSharp.Linq;

namespace QMS.Core.LeadTime;

/// <summary>A shipment's invoice and its freight charge, from PO_FREIGHT_CHARGE, in the PO's currency.</summary>
public sealed record FreightInvoice(
    DateOnly InvoiceDate, string? TransportMode, string ShipmentNum, string SupplierGlobalCode, double? InvoiceTotal, string? POCurrency,
    double? ItemTotal, string? Warehouse, double? GrossWeight, double? FreightCharge);

/// <summary>An exchange rate valid from a day, from MULTICURRENCY: method M multiplies by it, D divides.</summary>
public sealed record CurrencyRate(DateOnly ValidDate, string FromCurrency, string ToCurrency, string UsageType, double? ExchangeRate, string? ExchangeMethod);

/// <summary>A vendor's code under its group's global code, from VENDOR_MASTER.</summary>
public sealed record VendorGlobalCode(string VendorCode, string? GlobalCode);

/// <summary>A shipment's gross weight and freight charge in yen, as the freight is fitted to it.</summary>
public sealed record FreightShipment(string SupplierGlobalCode, string Warehouse, string TransportMode, double? Weight, double? Freight);

/// <summary>
/// What a vendor's shipments by a mode to a warehouse cost in freight: a base charge and a cost per kilogram of gross
/// weight, in yen, fitted to <paramref name="SampleCount"/> shipments with <paramref name="RSquare"/>.
/// </summary>
public sealed record FreightFit(
    string? VendorCode, string SupplierGlobalCode, string Warehouse, string TransportMode, double BaseCharge, double CostPerKg, long SampleCount, double? RSquare);

public static class FreightCharges
{
    public const string Yen = "JPY";

    /// <summary>A sea shipment whose freight is more than this share of its goods is left out as wrong.</summary>
    public const double MaxSeaFreightShare = 0.2;

    /// <summary>
    /// The freight of each vendor's shipments by each mode to each warehouse: the line through charge against gross weight
    /// that fits them best with neither its base nor its slope below zero, for routes with three shipments at least whose
    /// weights differ. Base and cost are rounded to yen cents (halves to even), R² to four places.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Amounts in another currency are converted to yen by the spot rate of their invoice's month; without one they count
    /// as missing, and a sea shipment then fails the check of its freight's share. The vendor is the one under the
    /// shipment's global code.
    /// </para>
    /// <para>
    /// Python fitted the line numerically (L-BFGS-B from base and slope 1). With two coefficients it is exact here: the
    /// least-squares line where neither is negative, else the better of the best lines with one of them held at zero.
    /// </para>
    /// <para>
    /// For reference only: the routes' rates changed without the buyers being told, the weights in the master data are
    /// unreliable, and air is billed on chargeable weight (by volume as well), which is not recorded. Air fits explain
    /// little (R² about 0.1 on the busiest route); courier and sea fit better.
    /// </para>
    /// </remarks>
    public static IQueryable<FreightFit> Of(
        IQueryable<FreightInvoice> invoices, IQueryable<CurrencyRate> rates, IQueryable<VendorGlobalCode> vendors, DateOnly asOf)
    {
        IQueryable<FreightShipment> kept = Shipments(invoices, rates, asOf);
        var codes = vendors.Where(v => v.GlobalCode != null).Select(v => new { v.VendorCode, v.GlobalCode }).Distinct();

        return
            from f in Fit(kept)
            join v in codes on f.SupplierGlobalCode equals v.GlobalCode into coded
            from v in coded.DefaultIfEmpty()
            orderby f.SupplierGlobalCode, f.Warehouse, f.TransportMode
            select new FreightFit(v == null ? null : v.VendorCode, f.SupplierGlobalCode, f.Warehouse, f.TransportMode, f.BaseCharge, f.CostPerKg, f.SampleCount, f.RSquare);
    }

    /// <summary>
    /// The line through charge against weight that fits the shipments of each key (global code, warehouse, mode) best with
    /// neither its base nor its slope below zero, for keys with three shipments at least whose weights differ; no vendor
    /// code. Base and cost are rounded to yen cents (halves to even), R² to four places.
    /// </summary>
    public static IQueryable<FreightFit> Fit(IQueryable<FreightShipment> kept)
    {
        var lines =
            from k in kept
            group k by new { k.SupplierGlobalCode, k.Warehouse, k.TransportMode } into g
            where g.Count() >= 3 && g.Max(k => k.Weight) > g.Min(k => k.Weight)
            let n = (double)g.Count()
            let x = g.Sum(k => k.Weight) ?? 0
            let y = g.Sum(k => k.Freight) ?? 0
            let xx = g.Sum(k => k.Weight * k.Weight) ?? 0
            let xy = g.Sum(k => k.Weight * k.Freight) ?? 0
            let yy = g.Sum(k => k.Freight * k.Freight) ?? 0
            let slope = (n * xy - x * y) / (n * xx - x * x)
            let intercept = (y - slope * x) / n
            // Held at zero: the base, then the slope through the origin; else the slope, then the base as the mean.
            let through = Math.Max(xy / xx, 0)
            let level = Math.Max(y / n, 0)
            let throughError = yy - 2 * through * xy + through * through * xx
            let levelError = yy - 2 * level * y + n * level * level
            let free = intercept >= 0 && slope >= 0
            select new
            {
                g.Key.SupplierGlobalCode,
                g.Key.Warehouse,
                g.Key.TransportMode,
                Count = g.Count(),
                Base = free ? intercept : throughError <= levelError ? 0 : level,
                Slope = free ? slope : throughError <= levelError ? through : 0,
                Mean = y / n,
            };

        var fits =
            from l in lines
            join k in kept on new { l.SupplierGlobalCode, l.Warehouse, l.TransportMode } equals new { k.SupplierGlobalCode, k.Warehouse, k.TransportMode }
            let residual = k.Freight - (l.Base + l.Slope * k.Weight)
            let spread = k.Freight - l.Mean
            group new { l.Base, l.Slope, l.Count, Error = residual * residual, Total = spread * spread }
                by new { l.SupplierGlobalCode, l.Warehouse, l.TransportMode } into g
            select new
            {
                g.Key.SupplierGlobalCode,
                g.Key.Warehouse,
                g.Key.TransportMode,
                Base = g.Max(x => x.Base),
                Slope = g.Max(x => x.Slope),
                Count = g.Max(x => x.Count),
                Error = g.Sum(x => x.Error),
                Total = g.Sum(x => x.Total),
            };

        return
            from f in fits
            select new FreightFit(
                null,
                f.SupplierGlobalCode,
                f.Warehouse,
                f.TransportMode,
                Math.Round(f.Base * 100) / 100,
                Math.Round(f.Slope * 100) / 100,
                f.Count,
                f.Total > 0 ? Math.Round((1 - f.Error!.Value / f.Total!.Value) * 10_000) / 10_000 : null);
    }

    /// <summary>
    /// The shipments the freight is fitted to, those invoiced up to <paramref name="asOf"/>, their amounts in yen: by the spot rate of their invoice's month where in
    /// another currency (missing without one). Left out: shipments without freight (none charged on this invoice) or
    /// without weight (a gap in the master data), and sea shipments whose freight is more than
    /// <see cref="MaxSeaFreightShare"/> of their goods. Air and courier freight is often more than the goods (cheap parts
    /// flown), so no share is checked there.
    /// </summary>
    public static IQueryable<FreightShipment> Shipments(IQueryable<FreightInvoice> invoices, IQueryable<CurrencyRate> rates, DateOnly asOf)
    {
        var spot =
            from r in rates
            where r.ToCurrency == Yen && r.UsageType == "SPOT"
            select new { r.FromCurrency, Month = new DateOnly(r.ValidDate.Year, r.ValidDate.Month, 1), r.ExchangeRate, r.ExchangeMethod };

        return
            from i in invoices
            where i.InvoiceDate <= asOf && i.Warehouse != null && i.TransportMode != null
            let month = new DateOnly(i.InvoiceDate.Year, i.InvoiceDate.Month, 1)
            join r in spot on new { Currency = i.POCurrency, Month = month } equals new { Currency = (string?)r.FromCurrency, r.Month } into found
            from r in found.DefaultIfEmpty()
            let factor = i.POCurrency == Yen ? 1.0
                : r == null ? null
                : r.ExchangeMethod == "M" ? r.ExchangeRate : r.ExchangeMethod == "D" ? 1 / r.ExchangeRate : null
            let freight = i.FreightCharge * factor
            where freight > 0 && i.GrossWeight > 0
            where i.TransportMode != TransportModes.Vessel || freight / (i.ItemTotal * factor) <= MaxSeaFreightShare
            select new FreightShipment(i.SupplierGlobalCode, i.Warehouse!, i.TransportMode!, i.GrossWeight, freight);
    }
}