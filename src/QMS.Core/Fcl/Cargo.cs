using Polars.CSharp;
using Polars.CSharp.Linq;

namespace QMS.Core.Fcl;

/// <summary>What IIM says of an item's goods: business line, product group, description, net weight, standard cost.</summary>
public sealed record ItemGoods(string ITEMNUM, string? CXPPLC, string? PGC, string? IDESC, double? NETWEIGHT_KG, double? ISCST);

/// <summary>
/// A piece of an item as freight: its gross weight in kilograms and its volume in litres (dm³), the density it is taken at
/// (kg/m³), whether it may only go by sea, and where its weight came from (<see cref="Cargo.FromMaster"/>,
/// <see cref="Cargo.FromGroup"/>, or <see cref="Cargo.Unknown"/>: no weight at all, gross and litres 0).
/// </summary>
public sealed record ItemCargo(string ITEMNUM, string? CXPPLC, double GrossKg, double Litres, double Density, bool SeaOnly, string WeightSource, double Cost);

/// <summary>How heavy and how big an item's pieces are, when nothing but the net weight is recorded.</summary>
/// <remarks>
/// <para>
/// Gross weight is the net weight times <see cref="GrossFactor"/> (packing). An item without a net weight takes the median
/// net weight of its product group's items that have one. The volume is the gross weight over a density chosen by
/// business line: RDT is heavy alloy steel in small volume, drill rods long bars crated (1,400 kg/m³ by their crate's
/// bounding box), other RDT pieces 2,000; MRS spare parts are light and bulky (250). SMT counts as MRS, RGU as RDT.
/// </para>
/// <para>
/// RDT (and RGU) goes by sea only: the group's policy for drill bits and rods, rods by necessity (too long for air).
/// A rod is an item of a product group starting 36 or 38 whose description says ROD: the ERP's own sea-only mark was not
/// exported.
/// </para>
/// </remarks>
public static class Cargo
{
    public const double GrossFactor = 1.15;
    public const double RodDensity = 1_400, RdtDensity = 2_000, MrsDensity = 250;
    public const string FromMaster = "IIM", FromGroup = "PGC median", Unknown = "Unknown";

    /// <summary>The business lines that go by sea only and are consolidated into containers.</summary>
    public static readonly string[] SeaLines = ["RDT", "RGU"];

    public static IQueryable<ItemCargo> Of(IQueryable<ItemGoods> items)
    {
        var medians =
            from i in items
            where i.PGC != null && i.NETWEIGHT_KG > 0
            group i.NETWEIGHT_KG by i.PGC into g
            select new { PGC = g.Key, Net = g.Quantile(0.5, QuantileMethod.Linear) };

        return
            from i in items
            join m in medians on i.PGC equals m.PGC into grouped
            from m in grouped.DefaultIfEmpty()
            let own = i.NETWEIGHT_KG > 0
            let net = own ? i.NETWEIGHT_KG!.Value : m == null ? 0 : m.Net ?? 0
            let sea = i.CXPPLC == "RDT" || i.CXPPLC == "RGU"
            let rod = sea && i.PGC != null && (i.PGC!.StartsWith("36") || i.PGC!.StartsWith("38")) && i.IDESC != null && i.IDESC!.ToUpper().Contains("ROD")
            let density = rod ? RodDensity : sea ? RdtDensity : MrsDensity
            let gross = net * GrossFactor
            select new ItemCargo(
                i.ITEMNUM, i.CXPPLC, gross, gross / density * 1000, density, sea, own ? FromMaster : net > 0 ? FromGroup : Unknown, i.ISCST ?? 0);
    }
}
