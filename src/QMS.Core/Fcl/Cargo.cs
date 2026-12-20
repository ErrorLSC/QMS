using System.Text.RegularExpressions;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Route;

namespace QMS.Core.Fcl;

/// <summary>What IIM says of an item's goods: business line, product group, description, net weight, standard cost.</summary>
public sealed record ItemGoods(string ITEMNUM, string? CXPPLC, string? PGC, string? IDESC, double? NETWEIGHT_KG, double? ISCST);

/// <summary>
/// A piece of an item as freight: its gross weight in kilograms and its volume in litres (dm³), the density it is taken at
/// (kg/m³), whether its business line is consolidated into containers, whether it may never fly, and where its weight came from
/// (<see cref="Cargo.FromMaster"/>, <see cref="Cargo.FromGroup"/>, or <see cref="Cargo.Unknown"/>: no weight at all, gross
/// and litres 0).
/// </summary>
public sealed record ItemCargo(
    string ITEMNUM, string? CXPPLC, double GrossKg, double Litres, double Density, bool Consolidated, bool SeaOnly, string WeightSource, double Cost);

/// <summary>A row of ITEM_CARGO: what a piece weighs and takes up, packed, both estimates (<see cref="Cargo"/>).</summary>
public sealed record ItemVolume(string ITEMNUM, double GrossKg, double Litres, string WeightSource, DateOnly CalcDate);

/// <summary>An item, by its number.</summary>
public sealed record ItemKey(string ITEMNUM);

/// <summary>
/// Which goods are which, as freight: the business lines (IIM.CXPPLC) that go by sea as a rule and are consolidated into
/// containers; of those, the goods that may never fly (too long for air: the ERP's own mark was not exported), by a word in the
/// description and a product group prefix, or whatever the group an item number of <paramref name="NeverFlyDigits"/> digits
/// (a maker's old numbers; null: none); the packing factor; and the densities of never-flown, consolidated and
/// other goods (kg/m³); and the most gross kilograms a bridge line may fly (heavier, it all goes by sea; null: no limit).
/// The real values are the business's and live in the settings, not in the code.
/// </summary>
public sealed record CargoRules(
    IReadOnlyList<string> ConsolidatedLines, IReadOnlyList<string> NeverFlyGroups, string? NeverFlyWord, double GrossFactor = 1.15,
    double NeverFlyDensity = 1_400, double ConsolidatedDensity = 2_000, double OtherDensity = 250, double? MaxAirKg = null,
    int? NeverFlyDigits = null)
{
    /// <summary>Nothing consolidated, nothing barred from flying.</summary>
    public static readonly CargoRules None = new([], [], null);
}

/// <summary>How heavy and how big an item's pieces are, when nothing but the net weight is recorded.</summary>
/// <remarks>
/// Gross weight is the net weight times the rules' packing factor. An item without a net weight takes the median net weight
/// of its product group's items that have one. The volume is the gross weight over the density of its kind: consolidated
/// goods are heavy and small, long goods crated by their bounding box, the rest light and bulky. A 0 in a description
/// typed for an O is read as one when the word is looked for.
/// </remarks>
public static class Cargo
{
    /// <summary>ITEM_CARGO, how heavy and how big a piece of each item is: for those outside the chain who ask whether goods fit.</summary>
    public const string Name = "ITEM_CARGO";

    public static readonly string[] Key = ["ITEMNUM"];

    /// <summary>The rows of <see cref="Name"/>: the items of a weight known or taken from their group.</summary>
    public static IQueryable<ItemVolume> Volumes(IQueryable<ItemGoods> items, CargoRules rules, DateOnly asOf) =>
        from c in Of(items, rules)
        where c.Litres > 0
        orderby c.ITEMNUM
        select new ItemVolume(c.ITEMNUM, c.GrossKg, c.Litres, c.WeightSource, asOf);

    public const string FromMaster = "IIM", FromGroup = "PGC median", Unknown = "Unknown";

    /// <summary>The goods of <paramref name="items"/> that may never fly.</summary>
    public static IQueryable<ItemKey> NeverFly(IQueryable<ItemGoods> items, CargoRules rules) =>
        Of(items, rules).Where(c => c.SeaOnly).Select(c => new ItemKey(c.ITEMNUM));

    /// <summary>What the freight of each of <paramref name="items"/> is counted on: its gross weight, null where nothing tells it (no freight then, not the base charge alone).</summary>
    public static IQueryable<ItemWeight> Weights(IQueryable<ItemVendor> items, IQueryable<ItemCargo> cargo) =>
        from i in items
        join c in cargo on i.ITEMNUM equals c.ITEMNUM
        select new ItemWeight(i.ITEMNUM, i.IVEND, c.GrossKg > 0 ? (double?)c.GrossKg : null);

    /// <summary>How long a piece is by its description, in metres ("T38 3.66M", "3660MM", "3660", "12 FT"); null where it does not say.</summary>
    public static double? LengthOf(string? description)
    {
        string text = (description ?? "").ToUpperInvariant();
        static double Number(Match m) => double.Parse(m.Groups[1].Value, System.Globalization.CultureInfo.InvariantCulture);
        if (Regex.Match(text, @"(?<![\d.])(\d{1,2}(?:\.\d+)?)\s?M(?![A-Z0-9])") is { Success: true } metres) return Number(metres);
        if (Regex.Match(text, @"(?<![\d.])(\d{4})\s?(?:MM)?(?![\dA-Z])") is { Success: true } millimetres) return Number(millimetres) / 1000;
        return Regex.Match(text, @"(?<![\d.])(\d{1,2})\s?FT(?![A-Z0-9])") is { Success: true } feet ? Number(feet) * 0.3048 : null;
    }

    public static IQueryable<ItemCargo> Of(IQueryable<ItemGoods> items, CargoRules rules)
    {
        string[] lines = [.. rules.ConsolidatedLines];
        bool byWord = !string.IsNullOrEmpty(rules.NeverFlyWord), byGroup = byWord && rules.NeverFlyGroups.Count > 0, byNumber = byWord && rules.NeverFlyDigits > 0;
        string number = $"^[0-9]{{{rules.NeverFlyDigits ?? 0}}}$";
        string groups = "^(" + string.Join("|", rules.NeverFlyGroups.Select(Regex.Escape)) + ")";
        string word = (rules.NeverFlyWord ?? "").ToUpperInvariant().Replace("0", "O");
        double factor = rules.GrossFactor, neverFly = rules.NeverFlyDensity, consolidated = rules.ConsolidatedDensity, other = rules.OtherDensity;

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
            let sea = lines.Contains(i.CXPPLC)
            let named = sea && i.IDESC != null && i.IDESC!.ToUpper().Replace("0", "O").Contains(word)
            let grounded = named && ((byGroup && i.PGC != null && Regex.IsMatch(i.PGC!, groups)) || (byNumber && Regex.IsMatch(i.ITEMNUM, number)))
            let density = grounded ? neverFly : sea ? consolidated : other
            let gross = net * factor
            select new ItemCargo(
                i.ITEMNUM, i.CXPPLC, gross, gross / density * 1000, density, sea, grounded, own ? FromMaster : net > 0 ? FromGroup : Unknown, i.ISCST ?? 0);
    }
}
