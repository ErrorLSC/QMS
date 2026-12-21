using QMS.Core.Decisions;
using QMS.Core.Fcl;
using QMS.Core.Network;

namespace QMS.Web;

/// <summary>
/// The trucks to a warehouse as a planner tries them: each line in the week agreed or planned, else where it was moved to,
/// and what the trucks then cost (<see cref="TransferLoading"/>). Nothing is recorded here.
/// </summary>
public sealed class TransferTrial
{
    private readonly DateOnly _day;

    private readonly Dictionary<string, int?> _moved = [];

    /// <summary>The lines the planner moved, not those planning again did.</summary>
    private readonly HashSet<string> _byHand = [];

    public TransferTrial(TransferBook book, string to)
    {
        (_day, To) = (book.Day, to);
        Take(book);
    }

    public string To { get; }

    public TransferBook Book { get; private set; } = null!;

    public TransferLane Lane { get; private set; } = null!;

    public List<TruckLine> Lines { get; private set; } = [];

    public TriedTrucks Planned { get; private set; } = null!;

    public TriedTrucks Tried { get; private set; } = null!;

    public int Moves => _moved.Count;

    public bool IsMoved(TruckLine line) => _moved.ContainsKey(line.Id);

    /// <summary>The lines as <paramref name="book"/> has them now; what the planner moved stays moved.</summary>
    public void Take(TransferBook book)
    {
        Book = book;
        Lane = book.Lanes![To];
        Lines = [.. book.Cargo![To]];
        Planned = TransferLoading.Load(Lane, Lines, l => l.Planned);
        foreach (string id in _moved.Keys.ToList())
            if (Lines.FirstOrDefault(l => l.Id == id) is not TruckLine line || Base(line) == _moved[id]) { _moved.Remove(id); _byHand.Remove(id); }
        Load();
    }

    public void Reset()
    {
        _moved.Clear();
        _byHand.Clear();
        Load();
    }

    /// <summary>Moves a line to a week, or out of every truck (null: a transfer order held).</summary>
    public void Move(TruckLine line, int? week)
    {
        if (week == Base(line)) { _moved.Remove(line.Id); _byHand.Remove(line.Id); }
        else { _moved[line.Id] = week; _byHand.Add(line.Id); }
        Load();
    }

    /// <summary>The cheapest weeks for the lines as they are, what the planner moved and what is agreed kept; to <see cref="Follow"/>.</summary>
    public Func<Dictionary<string, int>> Replan()
    {
        (List<TruckLine> lines, TransferLane lane) = (Lines, Lane);
        Dictionary<string, int?> weeks = lines.ToDictionary(l => l.Id, Week);
        HashSet<string> kept = [.. lines.Where(l => _byHand.Contains(l.Id) || Settled(l)).Select(l => l.Id)];
        return () => TransferLoading.Replan(lane, lines, l => weeks[l.Id], l => kept.Contains(l.Id));
    }

    /// <summary>Moves the lines to the weeks found; how many moved.</summary>
    public int Follow(Dictionary<string, int> found)
    {
        List<TruckLine> changed = [.. Lines.Where(l => found.TryGetValue(l.Id, out int week) && week != Week(l))];
        foreach (TruckLine l in changed)
            if (found[l.Id] == Base(l)) _moved.Remove(l.Id);
            else _moved[l.Id] = found[l.Id];
        Load();
        return changed.Count;
    }

    private void Load() => Tried = TransferLoading.Load(Lane, Lines, Week);

    /// <summary>The week a line leaves before the planner moves it: as agreed, else as planned.</summary>
    public int? Base(TruckLine line) =>
        !Settled(line) ? line.Planned : Book.Agreed![line.Id].ShipWeekStart is DateOnly start ? Consolidation.WeekOf(start, _day) : null;

    /// <summary>A transfer order agreed for a week not past, or held.</summary>
    public bool Settled(TruckLine line) => Book.Agreed?.TryGetValue(line.Id, out LoadingAgreement? a) == true && !(a.ShipWeekStart < Monday(0));

    public int? Week(TruckLine line) => _moved.TryGetValue(line.Id, out int? week) ? week : Base(line);

    public DateOnly Monday(int week) => Loading.Monday(_day, week);

    /// <summary>What leaves in the week open, and what was moved out of it or is in no week; the orders placed first, the heaviest first.</summary>
    public IEnumerable<TruckLine> Cargo(int open) => Lines.Where(l => Week(l) == open || (Base(l) == open && IsMoved(l)) || Week(l) == null)
        .OrderBy(l => Week(l) == open || Base(l) == open ? 0 : 1).ThenBy(l => l.PONUM == null).ThenByDescending(l => l.Kg).ThenBy(l => l.Id, StringComparer.Ordinal);

    /// <summary>What confirming the week would record: its transfer orders, and those moved out of it or held, where not agreed so.</summary>
    public List<TruckLine> Unsettled(int open) =>
        [.. Lines.Where(l => l.PONUM != null && (Week(l) == open || (_moved.ContainsKey(l.Id) && (Base(l) == open || Week(l) == null))) && !(Settled(l) && Week(l) == Base(l)))];

    public IEnumerable<TruckLine> Of(int open) => Lines.Where(l => Week(l) == open);

    /// <summary>The transfer orders agreed or moved to leave after the weeks trucks are planned for: on no truck tried here, the earliest first.</summary>
    public List<TruckLine> Later() =>
        [.. Lines.Where(l => Week(l) is int w && w >= Lane.Weeks).OrderBy(l => Week(l)).ThenBy(l => l.Id, StringComparer.Ordinal)];

    /// <summary>Why a line's week is doubtful; null where it is not.</summary>
    public string? Mind(TruckLine line, int? week) =>
        week == null ? (line.PONUM == null ? null : "Held") : week > line.Due && line.PONUM == null ? "Later than due" : week < line.Due - Transfers.MostEarly && line.PONUM == null ? "Earlier than allowed" : null;
}
