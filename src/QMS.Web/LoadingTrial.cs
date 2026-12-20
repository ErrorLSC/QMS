using System.Globalization;
using QMS.Core.Decisions;
using QMS.Core.Fcl;

namespace QMS.Web;

/// <summary>
/// A vendor's sailings as a planner tries them: the cargo, each line in the week settled or planned, else where it was
/// moved to, and what the sailings then cost. Nothing is recorded here.
/// </summary>
public sealed class LoadingTrial
{
    private readonly DateOnly _day;

    private readonly string _vendor;

    private readonly Dictionary<string, int?> _moved = [];

    /// <summary>The lines the planner moved, not those planning again did.</summary>
    private readonly HashSet<string> _byHand = [];

    public LoadingTrial(LoadingBook book, string vendor)
    {
        (_day, _vendor, Book) = (book.Day, vendor, book);
        Take(book);
    }

    public LoadingBook Book { get; private set; }

    public LaneRow Row => Book.Lanes[_vendor];

    public Lane Charges => Row.ToLane();

    public List<LoadLine> Lines { get; private set; } = [];

    /// <summary>The weeks a line may be moved to, from this one on.</summary>
    public int Weeks { get; private set; }

    public List<Sailing> Planned { get; private set; } = [];

    public List<Sailing> Sailings { get; private set; } = [];

    public int Moves => _moved.Count;

    public bool IsMoved(LoadLine line) => _moved.ContainsKey(line.Id);

    /// <summary>The vendor's cargo as <paramref name="book"/> has it now; what the planner moved stays moved.</summary>
    public void Take(LoadingBook book)
    {
        Book = book;
        Lines = [.. book.Lines.Where(l => l.VendorCode == _vendor)];
        Weeks = Math.Max((int)(Row.Sailings ?? 0), Lines.Max(l => Math.Max(l.Planned ?? 0, Base(l) ?? 0)) + 1);
        Planned = Loading.Sailings(Lines, l => l.Planned, Charges, _day);
        foreach (string id in _moved.Keys.ToList())
            if (Lines.FirstOrDefault(l => l.Id == id) is not LoadLine line || Base(line) == _moved[id]) { _moved.Remove(id); _byHand.Remove(id); }
        Load();
    }

    /// <summary>Every line where it was before it was moved.</summary>
    public void Reset()
    {
        _moved.Clear();
        _byHand.Clear();
        Load();
    }

    /// <summary>Moves a line to a week, or out of every sailing (null).</summary>
    public void Move(LoadLine line, int? week)
    {
        if (week == Base(line)) { _moved.Remove(line.Id); _byHand.Remove(line.Id); }
        else { _moved[line.Id] = week; _byHand.Add(line.Id); }
        Load();
    }

    /// <summary>The cheapest weeks for the cargo as it is, what the planner moved and what is settled kept; to <see cref="Follow"/>.</summary>
    public Func<Dictionary<string, int>> Replan()
    {
        (List<LoadLine> lines, LaneRow lane) = (Lines, Row);
        Dictionary<string, int?> weeks = lines.ToDictionary(l => l.Id, Week);
        HashSet<string> kept = [.. lines.Where(l => _byHand.Contains(l.Id) || Settled(l)).Select(l => l.Id)];
        return () => Loading.Replan(lines, l => weeks[l.Id], l => kept.Contains(l.Id), lane);
    }

    /// <summary>Moves the lines to the weeks found.</summary>
    /// <returns>How many lines that moved.</returns>
    public int Follow(Dictionary<string, int> found)
    {
        List<LoadLine> changed = [.. Lines.Where(l => found.TryGetValue(l.Id, out int week) && week != Week(l))];
        foreach (LoadLine l in changed)
            if (found[l.Id] == Base(l)) _moved.Remove(l.Id);
            else _moved[l.Id] = found[l.Id];
        Load();
        return changed.Count;
    }

    private void Load() => Sailings = Loading.Sailings(Lines, Week, Charges, _day);

    /// <summary>The week the line sails before the planner moves it: as settled, else as planned.</summary>
    public int? Base(LoadLine line) => !Settled(line) ? line.Planned : Book.Agreed[line.Id].ShipWeekStart is DateOnly start ? Consolidation.WeekOf(start, _day) : null;

    /// <summary>Settled with the vendor, for a week not past: one past with the line still here counts no more.</summary>
    public bool Settled(LoadLine line) => Book.Agreed.TryGetValue(line.Id, out LoadingAgreement? a) && !(a.ShipWeekStart < Monday(0));

    /// <summary>What sails in the week open.</summary>
    public IEnumerable<LoadLine> Of(int open) => Lines.Where(l => Week(l) == open);

    /// <summary>What settling the sailing would record: its PO lines and those taken out of it or of every sailing, where they are not settled so.</summary>
    public List<LoadLine> Unsettled(int open) =>
        [.. Lines.Where(l => l.PONUM != null && (Week(l) == open || (_moved.ContainsKey(l.Id) && (Base(l) == open || Week(l) == null))) && !(Settled(l) && Week(l) == Base(l)))];

    public int? Week(LoadLine line) => _moved.TryGetValue(line.Id, out int? week) ? week : Base(line);

    public DateOnly Monday(int week) => Loading.Monday(_day, week);

    public List<LoadLine> Waiting() => [.. Lines.Where(l => Week(l) == null)];

    /// <summary>The sailing's cargo, what was moved out of it while it is open, and what is in none; the heaviest first in each.</summary>
    public IEnumerable<LoadLine> Cargo(int open) => Lines.Where(l => Week(l) == open || Base(l) == open || Week(l) == null)
        .OrderBy(l => Week(l) == open || Base(l) == open ? 0 : 1).ThenBy(l => l.PONUM == null).ThenByDescending(l => l.Kg).ThenBy(l => l.Id, StringComparer.Ordinal);

    public string? Mind(LoadLine line, int? week) =>
        Book.Agreed.TryGetValue(line.Id, out LoadingAgreement? a) && a.ShipWeekStart < Monday(0) && !_moved.ContainsKey(line.Id) ? $"Confirmed for {a.ShipWeekStart:MM-dd}, not shipped"
        : week == null && Settled(line) ? "held"
        : week == null ? (line.State == Consolidation.Stuck ? "Long overdue, contact vendor" : line.Planned == null ? "Ready after planning period" : "Not planned")
        : week < line.Ready ? "Not expected to be ready" : line.InTime is int by && week > Math.Max(by, line.Ready) ? "Too late for demand"
        : line.InTime < week ? "Already late" : null;

    public string Room(Sailing s)
    {
        if (s.Containers > 0 && s.LclKg == 0)
            return $"Remaining capacity: {(s.Containers * Charges.ContainerKg - s.Kg) / 1000.0:0.0} t and {(s.Containers * Charges.ContainerLitres - s.Litres) / 1000.0:0.0} m³ at no additional freight cost.";
        if (s.Containers > 0) return $"{s.LclKg / 1000.0:0.0} t are shipped by LCL in addition to the {(s.Containers > 1 ? "containers" : "container")}.";
        return ProposedOrders.ContainerFrom(Charges, 1) is double from ? $"A container is cheaper from {from / 1000:0.0} t (or m³, whichever is greater)." : "Shipped by LCL.";
    }

    public static double Freight(IEnumerable<Sailing> sailings) => sailings.Sum(s => s.Freight);
}
