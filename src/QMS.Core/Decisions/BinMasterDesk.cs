using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Accounts;
using QMS.Core.Bins;
using QMS.Core.Storage;

namespace QMS.Core.Decisions;

/// <summary>What bin codes of a warehouse stand for: <see cref="BinCodes.None"/>, <see cref="BinCodes.Floor"/>, or a bin after all (<see cref="BinMasterDesk.ABin"/>).</summary>
public sealed record BinMeaning(string Warehouse, IReadOnlyList<string> Codes, string Meaning);

/// <summary>The kind of bins, and the inside of each in centimetres (all three or none); with neither, they are as estimated again. A code that ends with * is every bin that begins so.</summary>
public sealed record BinTerms(string Warehouse, IReadOnlyList<string> Codes, string? Kind = null, double? WidthCm = null, double? DepthCm = null, double? HeightCm = null);

/// <summary>What the ERP's bin master does not say: the codes that are no bins, and the bins' kinds and sizes where somebody measured. Kept by the planners, for the pages and the API alike; whoever asks is checked here.</summary>
public sealed class BinMasterDesk(PlanLake lake, BinCodes codes, BinMeasures measures)
{
    /// <summary>The meaning that takes back what was said of a code.</summary>
    public const string ABin = "bin";

    public List<BinCode> Codes() => codes.Now();

    public List<BinMeasure> Measures() => measures.Now();

    private sealed record Place(string Warehouse);

    /// <summary>The warehouses there are, and what they are called.</summary>
    public List<(string Code, string? Name)> Warehouses()
    {
        if (!lake.Has("IWI")) return [];
        using DataFrame places = new LakeWarehouse(lake).Read("IWI", "Warehouse");
        Dictionary<string, string> names = lake.WarehouseNames();
        return [.. places.AsQueryable<Place>().Distinct().ToList().Select(p => p.Warehouse).Order(StringComparer.Ordinal).Select(w => (w, names.GetValueOrDefault(w)))];
    }

    /// <summary>Says what codes stand for. They need not be bins of the bin master: that they are not is mostly why it is said.</summary>
    public string? Mark(Person by, BinMeaning m) => by.Lacks(Right.Bins) ?? Asked.Try(() =>
    {
        string[] chosen = Chosen(m.Codes);
        Known(m.Warehouse);
        if (m.Meaning is not (BinCodes.None or BinCodes.Floor or ABin)) throw new ArgumentException($"The meaning must be {BinCodes.None}, {BinCodes.Floor} or {ABin}.");
        codes.Mark(m.Warehouse, chosen, m.Meaning == ABin ? null : m.Meaning, by.Login);
    });

    /// <summary>Says the kind and the size of bins, all or none; how many they are.</summary>
    public (int Changed, string? Refusal) Measure(Person by, BinTerms t)
    {
        if (by.Lacks(Right.Bins) is string no) return (0, no);
        int changed = 0;
        string? refusal = Asked.Try(() =>
        {
            string[] chosen = Chosen(t.Codes);
            Known(t.Warehouse);
            (double, double, double)? size = (t.WidthCm, t.DepthCm, t.HeightCm) switch
            {
                (null, null, null) => null,
                (double w, double d, double h) => (w / 100, d / 100, h / 100),
                _ => throw new ArgumentException("Width, depth and height are required together."),
            };
            List<string> bins = Matching(t.Warehouse, chosen);
            measures.Set(t.Warehouse, bins, PlannersSql.Trimmed(t.Kind), size, by.Login);
            changed = bins.Count;
        });
        return (changed, refusal);
    }

    /// <summary>The bins of the bin master the codes name, a * at the end standing for whatever follows.</summary>
    /// <exception cref="ArgumentException">One names none.</exception>
    private List<string> Matching(string warehouse, string[] chosen)
    {
        List<string> bins = [];
        if (lake.Has("ILM"))
        {
            using DataFrame rows = new LakeWarehouse(lake).Read("ILM", "Warehouse", "WLOC", "X", "Y", "Z", "WLTYP");
            bins = [.. rows.AsQueryable<Bin>().Where(b => b.Warehouse == warehouse).ToList().Select(b => b.WLOC).Distinct()];
        }
        Dictionary<string, List<string>> found = chosen.ToDictionary(c => c, c => bins.Where(b => c.EndsWith('*') ? b.StartsWith(c[..^1], StringComparison.Ordinal) : b == c).ToList());
        string[] none = [.. found.Where(f => f.Value.Count == 0).Select(f => f.Key)];
        return none.Length > 0 ? throw new ArgumentException($"The following bins do not exist in warehouse {warehouse}: {string.Join(", ", none)}.") : [.. found.Values.SelectMany(f => f).Distinct()];
    }

    private void Known(string? warehouse)
    {
        if (Warehouses().All(w => w.Code != warehouse)) throw new ArgumentException(string.IsNullOrWhiteSpace(warehouse) ? "A warehouse is required." : $"Warehouse {warehouse} does not exist.");
    }

    private static string[] Chosen(IReadOnlyList<string>? codes) =>
        codes?.Where(c => !string.IsNullOrWhiteSpace(c)).Select(c => c.Trim()).Distinct().ToArray() is { Length: > 0 } chosen ? chosen : throw new ArgumentException("Enter at least one bin code.");
}
