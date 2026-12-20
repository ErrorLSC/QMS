using QMS.Core.Bins;

namespace QMS.Web;

/// <summary>How the warehouse page words its figures.</summary>
public static class BinWords
{
    public static string Percent(double share) => $"{share * 100:0}%";

    public static string Yen(double yen) => yen >= 1e6 ? $"¥{yen / 1e6:N1} M" : $"¥{yen:N0}";

    /// <summary>So many pieces, or nothing for none.</summary>
    public static string Pieces(double pieces) => pieces <= 0 ? "" : pieces < 10 ? pieces.ToString("0.#") : pieces.ToString("N0");

    /// <summary>A business line's name.</summary>
    public static string Called(string line) => line.Length == 0 ? "No business line" : line;

    public static string KindOf(string kind) => kind switch
    {
        Slotting.Rack => "rack, floor level", Slotting.Above => "rack, upper level", Slotting.Shelf => "shelf", Slotting.Box => "small box", _ => kind,
    };
}
