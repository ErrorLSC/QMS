namespace QMS.Core.Bins;

/// <summary>
/// An item to move to a bin that suits it better, and the one that makes room for it, which goes first: <paramref name="Other"/>
/// to <paramref name="OtherTo"/> (null: the bin is free).
/// </summary>
/// <param name="Why"><see cref="Slotting.Lift"/> or <see cref="Slotting.Walk"/>.</param>
/// <param name="Trucks">The orders a year it is picked for that need a forklift no more.</param>
/// <param name="Metres">What the year's orders would have walked less; below 0, more.</param>
/// <param name="Residents">The items in the bin already, which it shares.</param>
public sealed record SlotMove(string Why, HomedItem Item, string From, string To, HomedItem? Other, string? OtherTo, long Trucks, double Metres, int Residents = 0);

/// <summary>What to move in a warehouse, and what it is worth a year.</summary>
/// <param name="LightUp">The light items stored where only a forklift reaches; <paramref name="NoRoom"/> of them have no place to go.</param>
/// <param name="Unknown">The items up there of unknown weight: nobody can say.</param>
/// <param name="TrucksYear">The orders a year picked by forklift though the item is light.</param>
/// <param name="MetresYear">What the year's orders walk, each on its own from the picking point and back; null where the map has none.</param>
public sealed record SlotPlan(IReadOnlyList<SlotMove> Moves, IReadOnlyList<HomedItem> LightUp, int NoRoom, int Unknown, long TrucksYear, double? MetresYear);

/// <summary>
/// Where goods should lie. First the forklift: goods a person lifts belong on the first level even when seldom picked, for
/// above it every pick takes a forklift; heavy goods take one anyway, so they go up to make room. Then the walk: what is
/// picked often goes nearer the picking point and what it is ordered with.
/// </summary>
/// <remarks>
/// <para>
/// Goods stay in the racks of their kind: the tall ones along the walls for what is big and heavy, the shelves for what is
/// small, and only where they fit: a bin holds what its size says (<see cref="BinSizes"/>). A column of bins that reaches above <see cref="TruckFrom"/> is a tall rack. Of the shelves, the bins that share a
/// place are small boxes or drawers: an item goes only to a bin of a like size. Sizes and volumes are estimates, and nobody
/// knows what a rack bears: a heavy item goes up only where as much lies at that height already.
/// </para>
/// <para>
/// The walk is the year's orders walked again: each from the picking point along the aisles (across and along, not aslant)
/// to the nearest bin next, and back. Moves are tried one after another, each on the warehouse the ones before left: a
/// sequence, so plain C#.
/// </para>
/// </remarks>
public static class Slotting
{
    public const string Lift = "Lift", Walk = "Walk";

    /// <summary>Metres: a bin higher than this takes a forklift. The shelves end at 1.8, the second level of the racks starts at 1.95.</summary>
    public const double TruckFrom = 1.9;

    /// <summary>The most a person lifts, kilograms a piece, where nobody says otherwise.</summary>
    public const double LiftKg = 10;

    /// <summary>The walk: how often an item is picked a year to be worth a move, what a move must save (metres a year), and the most moves.</summary>
    internal const int Often = 10;

    private const int Worth = 100, Most = 40;

    /// <summary>The kinds of bins: the tall racks' first level and what is above it, the shelves, and those whose bins share a place.</summary>
    public const string Rack = "rack", Above = "rack above", Shelf = "shelf", Box = "box", Drawer = "drawer";

    public static SlotPlan Of(BinMap map, double liftKg = LiftKg) => new Planner(map, liftKg).Plan();

    /// <summary>The bins of tall racks: their column reaches above <see cref="TruckFrom"/>.</summary>
    public static HashSet<string> Tall(IReadOnlyList<Bin> bins) =>
        [.. bins.GroupBy(b => (b.X, b.Y)).Where(c => c.Max(b => b.Z) > TruckFrom).SelectMany(c => c.Select(b => b.WLOC))];

    /// <summary>Each bin's kind.</summary>
    public static Dictionary<string, string> Kinds(IReadOnlyList<Bin> bins)
    {
        HashSet<string> tall = Tall(bins);
        Dictionary<(double, double, double), int> share = bins.GroupBy(b => (b.X, b.Y, b.Z)).ToDictionary(g => g.Key, g => g.Count());
        return bins.ToDictionary(b => b.WLOC, b => tall.Contains(b.WLOC) ? (b.Z > TruckFrom ? Above : Rack) : share[(b.X, b.Y, b.Z)] switch { > 20 => Drawer, > 2 => Box, _ => Shelf });
    }

    /// <summary>The most items a bin of each kind may hold: as many as the fuller tenth of those in use hold now.</summary>
    internal static Dictionary<string, int> Limits(IReadOnlyDictionary<string, string> kinds, IReadOnlyDictionary<string, int> items) =>
        kinds.GroupBy(k => k.Value, k => items[k.Key]).ToDictionary(g => g.Key, g => g.Where(n => n > 0).Order().ToList() is { Count: > 0 } used ? used[(int)(used.Count * 0.9)] : 1);

    /// <summary>The heaviest load that lies at each height of the tall racks now.</summary>
    internal static Dictionary<double, double> Borne(IEnumerable<HomedItem> items, IReadOnlyDictionary<string, Bin> bins, IReadOnlyDictionary<string, string> kinds) =>
        items.Where(i => kinds[i.WLOC] == Above && i.Quantity > 0).GroupBy(i => i.WLOC).GroupBy(g => bins[g.Key].Z, g => g.Sum(Load)).ToDictionary(g => g.Key, g => g.Max());

    internal static double Load(HomedItem i) => (i.Kg ?? 0) * Math.Max(i.Quantity, 1);

    /// <summary>The metres between two bins across and along.</summary>
    internal static double Apart(Bin a, Bin b) => Math.Abs(a.X - b.X) + Math.Abs(a.Y - b.Y);

    private sealed class Planner
    {
        private readonly double _lift;
        private readonly Dictionary<string, Bin> _bins;
        private readonly Dictionary<string, HomedItem> _items;
        private readonly Dictionary<string, string> _kind, _home;
        private readonly Dictionary<string, HashSet<string>> _inside;
        private readonly HashSet<string> _touched = [];
        private readonly Bin? _pick;
        private readonly string[][] _orders;
        private readonly Dictionary<string, int[]> _ordersOf;
        private readonly double[] _walk;
        private readonly int _limit;
        private readonly Dictionary<double, double> _borne;
        private readonly Room _room;

        public Planner(BinMap map, double lift)
        {
            _lift = lift;
            _pick = map.Bins.FirstOrDefault(b => b.WLTYP == BinMap.PickingPoint);
            _bins = map.Bins.Where(b => b != _pick).ToDictionary(b => b.WLOC);
            _kind = map.Kinds();
            _room = new(map);
            _items = map.Homes.Where(h => _bins.ContainsKey(h.WLOC)).ToDictionary(h => h.ITEMNUM);
            _home = _items.Values.ToDictionary(h => h.ITEMNUM, h => h.WLOC);
            _inside = _bins.Keys.ToDictionary(b => b, _ => new HashSet<string>());
            foreach (HomedItem h in _items.Values) _inside[h.WLOC].Add(h.ITEMNUM);
            foreach (BinStock s in map.Stock.Where(s => _bins.ContainsKey(s.LOCATION))) _inside[s.LOCATION].Add(s.ITEMNUM);
            _limit = Limits(_kind, _inside.ToDictionary(x => x.Key, x => x.Value.Count)).GetValueOrDefault(Rack, 1);
            _borne = Slotting.Borne(_items.Values, _bins, _kind);
            _orders = [.. map.Orders.Where(o => _home.ContainsKey(o.ITEMNUM)).GroupBy(o => o.Order).OrderBy(g => g.Key, StringComparer.Ordinal).Select(g => g.Select(o => o.ITEMNUM).Distinct().Order(StringComparer.Ordinal).ToArray())];
            _ordersOf = _orders.SelectMany((o, i) => o.Select(item => (item, i))).GroupBy(x => x.item).ToDictionary(g => g.Key, g => g.Select(x => x.i).ToArray());
            _walk = _pick == null ? [] : [.. _orders.Select(Tour)];
        }

        private bool Light(HomedItem i) => i.Kg > 0 && i.Kg <= _lift;

        private bool Alone(string item) => _inside[_home[item]].Count == 1;

        private double Far(Bin a) => _pick == null ? 0 : Apart(a, _pick);

        public SlotPlan Plan()
        {
            List<HomedItem> up = [.. _items.Values.Where(i => _kind[i.WLOC] == Above)];
            List<HomedItem> light = [.. up.Where(Light).OrderByDescending(i => i.OrdersYear).ThenBy(i => i.Kg).ThenBy(i => i.ITEMNUM, StringComparer.Ordinal)];
            double before = _walk.Sum();
            List<SlotMove> moves = [];
            foreach (HomedItem item in light)
                if (Down(item) is SlotMove move) moves.Add(move);
            int placed = moves.Count;
            if (_pick != null) moves.AddRange(Nearer());
            return new(moves, light, light.Count - placed, up.Count(i => i.Kg is not > 0), light.Sum(i => i.OrdersYear), _pick == null ? null : before);
        }

        /// <summary>
        /// A place for a light item on the racks' first level: a free one, else a heavy item's, the least picked first, which
        /// goes up, else one to share with light goods, of its own line before others.
        /// </summary>
        private SlotMove? Down(HomedItem item)
        {
            double litres = _room.Of(item);
            if (Free(Rack).Where(b => _room.Fits(b.WLOC, litres, alone: true)).OrderBy(Far).ThenBy(b => b.WLOC, StringComparer.Ordinal).FirstOrDefault() is Bin free) return Do(Lift, item, free.WLOC, null, null);
            foreach (HomedItem heavy in _items.Values
                .Where(h => _kind[_home[h.ITEMNUM]] == Rack && h.Kg > _lift && !_touched.Contains(_home[h.ITEMNUM]) && !_touched.Contains(h.ITEMNUM) && Alone(h.ITEMNUM)
                    && _room.Fits(_home[h.ITEMNUM], litres, alone: true))
                .OrderBy(h => h.OrdersYear).ThenBy(Load).ThenBy(h => h.ITEMNUM, StringComparer.Ordinal))
            {
                IEnumerable<Bin> above = Free(Above);
                if (Alone(item.ITEMNUM)) above = above.Append(_bins[item.WLOC]);
                if (above.Where(b => Load(heavy) <= Borne(b.Z) && _room.Fits(b.WLOC, _room.Of(heavy), alone: true)).OrderBy(b => b.Z).ThenBy(Far).ThenBy(b => b.WLOC, StringComparer.Ordinal).FirstOrDefault() is Bin room)
                    return Do(Lift, item, _home[heavy.ITEMNUM], heavy, room.WLOC);
            }
            Bin? shared = (
                from b in _bins.Values
                where _kind[b.WLOC] == Rack
                let there = _inside[b.WLOC]
                where there.Count > 0 && there.Count < _limit && there.All(i => _items.TryGetValue(i, out HomedItem? r) && Light(r)) && _room.Fits(b.WLOC, litres, alone: false)
                orderby there.Any(i => _items[i].Line == item.Line) ? 0 : 1, there.Count, Far(b), b.WLOC
                select b).FirstOrDefault();
            return shared == null ? null : Do(Lift, item, shared.WLOC, null, null);
        }

        /// <summary>The heaviest load that lies at a height of the tall racks now; none known: nothing goes there.</summary>
        private double Borne(double z) => _borne.GetValueOrDefault(z, -1);

        private IEnumerable<Bin> Free(string kind) => _bins.Values.Where(b => _kind[b.WLOC] == kind && _inside[b.WLOC].Count == 0 && !_touched.Contains(b.WLOC));

        /// <summary>Who goes to which bin: the item, and the one that makes room for it.</summary>
        private static (string Item, string Bin)[] Changes(HomedItem item, string to, HomedItem? other, string? otherTo)
        {
            if (other == null) return [(item.ITEMNUM, to)];
            return [(item.ITEMNUM, to), (other.ITEMNUM, otherTo!)];
        }

        private SlotMove Do(string why, HomedItem item, string to, HomedItem? other, string? otherTo)
        {
            string from = _home[item.ITEMNUM];
            int residents = other == null ? _inside[to].Count : 0;
            (string, string)[] changes = Changes(item, to, other, otherTo);
            double saved = _pick == null ? 0 : Saved(changes, keep: true);
            foreach (var (i, b) in changes)
            {
                _inside[_home[i]].Remove(i);
                _room.Put(_home[i], -_room.Of(_items[i]));
                _room.Put(b, _room.Of(_items[i]));
                _home[i] = b;
                _touched.Add(i);
            }
            foreach (var (i, b) in changes) { _inside[b].Add(i); _touched.Add(b); }
            // A bin left empty above may take a heavy item next; any other stays as it is, so that no bin is moved into twice.
            if (why == Walk) _touched.Add(from);
            return new(why, item, from, to, other, otherTo, why == Lift ? item.OrdersYear : 0, Math.Round(saved), residents);
        }

        /// <summary>The moves that shorten the walk, the one that saves most first.</summary>
        private IEnumerable<SlotMove> Nearer()
        {
            var tried = _items.Values.Where(i => i.OrdersYear >= Often && !_touched.Contains(i.ITEMNUM) && _kind[_home[i.ITEMNUM]] != Above)
                .Select(Best).Where(b => b != null).Select(b => b!.Value).OrderByDescending(b => b.Saved).ThenBy(b => b.Item.ITEMNUM, StringComparer.Ordinal).ToList();
            List<SlotMove> moves = [];
            foreach (var (item, to, other, _) in tried)
            {
                if (moves.Count == Most) break;
                string from = _home[item.ITEMNUM];
                if (_touched.Contains(item.ITEMNUM) || _touched.Contains(to) || _touched.Contains(from) || (other != null && _touched.Contains(other.ITEMNUM))) continue;
                // As the moves before it left things.
                if (Saved(Changes(item, to, other, from), keep: false) < Worth) continue;
                moves.Add(Do(Walk, item, to, other, other == null ? null : from));
            }
            return moves;
        }

        /// <summary>The bin of a like kind that saves an item's orders most: those that look best by the detour to them are walked.</summary>
        private (HomedItem Item, string To, HomedItem? Other, double Saved)? Best(HomedItem item)
        {
            Bin here = _bins[_home[item.ITEMNUM]];
            string kind = _kind[here.WLOC];
            double now = Detour(item.ITEMNUM, here);
            IEnumerable<(Bin To, HomedItem? Other, double Gain)> places = Free(kind).Where(b => _room.Fits(b.WLOC, _room.Of(item), alone: true)).Select(b => (b, (HomedItem?)null, now - Detour(item.ITEMNUM, b)));
            if (Alone(item.ITEMNUM))
                places = places.Concat(
                    from b in _bins.Values
                    where _kind[b.WLOC] == kind && b != here && !_touched.Contains(b.WLOC) && _inside[b.WLOC].Count == 1
                    let other = _items.GetValueOrDefault(_inside[b.WLOC].First())
                    where other != null && _home[other.ITEMNUM] == b.WLOC && !_touched.Contains(other.ITEMNUM)
                        && _room.Fits(b.WLOC, _room.Of(item), alone: true) && _room.Fits(here.WLOC, _room.Of(other), alone: true)
                    select (b, (HomedItem?)other, now - Detour(item.ITEMNUM, b) + Detour(other.ITEMNUM, b) - Detour(other.ITEMNUM, here)));
            (HomedItem, string, HomedItem?, double Saved)? best = null;
            foreach (var (to, other, _) in places.Where(p => p.Gain >= Worth).OrderByDescending(p => p.Gain).ThenBy(p => p.To.WLOC, StringComparer.Ordinal).Take(8))
            {
                double saved = Saved(Changes(item, to.WLOC, other, here.WLOC), keep: false);
                if (saved >= Worth && saved > (best?.Saved ?? 0)) best = (item, to.WLOC, other, saved);
            }
            return best;
        }

        /// <summary>The way out to a bin and back from the nearest other stop of each of an item's orders, or from the picking point.</summary>
        private double Detour(string item, Bin bin)
        {
            double sum = 0;
            foreach (int o in _ordersOf.GetValueOrDefault(item, []))
            {
                double near = Apart(bin, _pick!);
                foreach (string stop in _orders[o])
                    if (stop != item) near = Math.Min(near, Apart(bin, _bins[_home[stop]]));
                sum += 2 * near;
            }
            return sum;
        }

        /// <summary>What the orders walk less with the items in other bins; kept as the walk from now on with <paramref name="keep"/>.</summary>
        private double Saved((string Item, string Bin)[] changes, bool keep)
        {
            int[] orders = [.. changes.SelectMany(c => _ordersOf.GetValueOrDefault(c.Item, [])).Distinct()];
            string[] were = [.. changes.Select(c => _home[c.Item])];
            foreach (var (i, b) in changes) _home[i] = b;
            double saved = 0;
            foreach (int o in orders)
            {
                double walk = Tour(_orders[o]);
                saved += _walk[o] - walk;
                if (keep) _walk[o] = walk;
            }
            for (int c = 0; c < changes.Length; c++) _home[changes[c].Item] = were[c];
            return saved;
        }

        private double Tour(string[] order)
        {
            List<Bin> left = [.. order.Select(i => _bins[_home[i]]).DistinctBy(b => (b.X, b.Y))];
            Bin at = _pick!;
            double metres = 0;
            while (left.Count > 0)
            {
                Bin next = left.MinBy(b => Apart(at, b))!;
                metres += Apart(at, next);
                left.Remove(next);
                at = next;
            }
            return metres + Apart(at, _pick!);
        }
    }
}
