# Pegging without a loop

*Which supply meets which demand, for every item at once, in LINQ that the Polars engine runs from end to end.*

## The question

A customer asks when their order will arrive. The plan knows what is on hand, what has been bought and when it should come, and what else is wanted. What it does not say by itself is which of these supplies is meant for *this* order.

Working that out is called pegging. It turns "we are three short" into "three of your pieces are on purchase order 9, five days after you wanted them". It tells the buyer which late delivery hurts a customer and which one nobody is waiting for.

Take one item, on Friday 17 July 2026:

| Demand | Needed | Pieces | | Supply | There | Pieces |
|---|---|---|---|---|---|---|
| forecast W01 | 20 July | 6 | | on hand | 17 July | 7 |
| order 1 | 22 July | 4 | | purchase order 9 | 27 July | 5 |
| forecast W03 | 3 August | 5 | | | | |

The earliest demand takes the earliest supply. By hand, you would put one finger on the first demand and one on the first supply, take what both have, and move on the finger that has run out.

That is a loop with state: each step depends on what the step before left over. It does not look like a query.

## The idea: stop counting, start measuring

Lay the demands end to end on a line, each as long as its quantity. Lay the supplies on the same line below them:

```
pieces    0                 6  7        10    12       15
demand    |   forecast W01  |  order 1   |  forecast W03 |
supply    |      on hand       |  purchase order 9 |
segments  |        6        | 1|    3    |    2    |  3  |
```

Nothing is left to simulate. A demand is met by whatever supply lies under it. Every end, of a demand or a supply, cuts the line, and each segment between two cuts lies within exactly one demand and at most one supply. Where the supply has run out, the demand is short.

So the problem is three questions about positions, and a query can answer all three:

1. Where does each element end? A running total.
2. Where are the cuts? The union of the ends.
3. What lies over each segment? The first element that ends at the segment's end or after it: an as-of join.

## The LINQ

This is the runnable sample, [`samples/pegging.cs`](samples/pegging.cs). The records are plain C#.

**1. Lay the elements end to end**, item by item, the earliest first:

```csharp
from e in elements
select new Interval(e.Item, e.Ref, e.Date, e.Quantity.CumSum().Over(e.Item, new { e.Date, e.Ref }));
```

**2. Cut the line** at every end. Each segment starts where the one before it ended:

```csharp
IQueryable<Segment> segments =
    from p in needed.Select(i => new Point(i.Item, i.End)).Union(there.Select(i => new Point(i.Item, i.End)))
    let start = ((double?)p.End).Shift(1).Over(p.Item, p.End)
    select new Segment(p.Item, start ?? 0, p.End);
```

**3. Find the demand over each segment, then the supply under it:**

```csharp
IQueryable<Wanted> wanted = segments.JoinAsOf(
    needed, s => s.End, i => i.End, s => s.Item, i => i.Item,
    (s, i) => new Wanted(s.Item, s.Start, s.End, i == null ? null : i.Ref, i == null ? null : i.Date),
    strategy: AsofStrategy.Forward);

return wanted.JoinAsOf(
    there, w => w.End, i => i.End, w => w.Item, i => i.Item,
    (w, i) => new Peg(
        w.Item, w.Start, w.Demand, i == null ? null : i.Ref, w.End - w.Start,
        i == null || w.Needed == null ? null : (int?)Math.Max(0, i.Date.DayNumber - w.Needed.Value.DayNumber)),
    strategy: AsofStrategy.Forward);
```

No step names an item. Ten items or a hundred thousand, the query is the same. For the item above it gives:

```
  6  forecast W01  <- on hand
  1  order 1       <- on hand
  3  order 1       <- purchase order 9  5 days late
  2  forecast W03  <- purchase order 9
  3  forecast W03  <- nothing
```

## What the engine ran

`query.Explain()` shows the plan the engine was given after optimisation. Its first line says whether any of the C# had to be called back row by row:

```
[Query Plan - 100% Native Pushdown]
```

Nothing was. Here is the rest, with the columns left out and the nesting kept (the sample prints it whole):

```
SELECT  the peg: quantity, days late
  ASOF JOIN  on End                        the supply under each segment
    LEFT:  ASOF JOIN  on End               the demand over each segment
      LEFT:  shift(1).over(Item)           each segment's start
        UNIQUE
          UNION                            the cuts
            CACHE[A]  cum_sum().over(Item)   the demands laid end to end
            CACHE[B]  cum_sum().over(Item)   the supplies laid end to end
      RIGHT: CACHE[A]
    RIGHT: CACHE[B]
```

Three things are worth a look:

- **Each line of LINQ has its operator.** `CumSum().Over` became a window, `Union` a union with a `UNIQUE`, `JoinAsOf` an as-of join. `Math.Max`, the `null` tests and `DayNumber` became column expressions.
- **The running totals are computed once.** The query uses `needed` and `there` twice each, for the cuts and for the joins. C# has only composed the expression twice; the optimiser saw that they are the same and put a `CACHE` there.
- **The sorting is not in the C#.** An as-of join needs both sides sorted by `End`. The translator added the `SORT BY`, and put the rows back in their order afterwards.

## Is it right, and is it fast?

The sample also has the loop with the two fingers, `Pegging.Walk`. Given a number of items, it invents ten demands and six supplies for each, runs both ways, and stops if any peg differs:

```
dotnet run -c Release docs/samples/pegging.cs -- 100000
```

They agree. With 100,000 items, that is 1,000,000 demands, 600,000 supplies and 1,576,526 pegs, on an eight-core desktop (Core i7-10700), median of five runs:

| | Time |
|---|---|
| The query, columns in and columns out | 0.57 s |
| The loop, columns in and columns out | 0.68 s |
| The loop alone, its rows already in memory | 0.32 s |

So the query is not here for its speed. If the data are already C# objects and the pegs may stay so, the loop wins: it makes one pass, where the query sorts several times. QMS keeps its tables as columns in a lake, and there the query comes out somewhat ahead, as nothing has to be turned into rows and back.

What the query does give is that it stays a query. The steps before it (the netted forecast, the replaced items' stock) and after it (sums, joins, the table written to the lake) are put together with it and go to the engine as one plan. And there are no fingers to move, so none to move wrongly.

## What QMS adds

[`Pegging.cs`](../src/QMS.Core/Demand/Pegging.cs) does the same on the real tables:

- **Demand** is the customers' order lines, the stock already allocated, the net forecast week by week, what other warehouses are to be sent, and the safety stock, which comes after all the demand within the item's lead time and before the forecast beyond it. This is the pegging of short-term (execution) planning: MRP buys the forecast within the lead time and the safety stock, and leaves the weeks beyond to later orders, so the safety stock is not given away to them. **Supply** is the stock on hand, the open purchase order lines by their expected arrival, and the orders the plan proposes. Each is a `Select` into one `Element` record, put together with `Concat`.
- **Ends are rounded to a millionth of a piece.** Forecasts are fractions, and two running totals that should meet may differ in the last digit, which would cut a sliver between them.
- **Late pegs become exceptions.** An order line met late, or not at all within the lead time, is listed with its cause: the purchase order line or the planned order it waits for.
- **Safety stock is measured where an order placed now arrives.** Safety stock pegged to nothing, or to supply that comes after the end of the item's lead time, is an exception (SafetyShort) with its root causes: a PO line that comes after the lead time (expedite it: a new order comes no sooner), a planned order that cannot come sooner, no supply at all; and, of the item, orders above the forecast or a flight that waits for an approval.
- **Excess has a reason.** Supply that no demand within the horizon uses, safety stock included, is what lies past the last demand: always the supply that comes last. Each such peg says why, with one more query that joins the pegs to the items' classification: the item has no demand at all, a planned order was bought by its lot (minimum order quantity or rounding), a new item's PO line, or a PO line or the stock beyond what the horizon needs.

Look at the example again: the forecast took the stock a customer's order could have used, only because its week began two days earlier. Dates alone do not settle who should wait. Where supply is short within the lead time, QMS serves the demand by priority, orders in hand before a forecast nobody has committed to. Each promise then depends on those made before it, and this time the state cannot be laid on a line. So that part *is* a C# loop, over the short items only; it gives every demand its place in the queue, and the same query does the matching.

That is the division of labour QMS aims for: the engine does what can be said about all rows at once, and C# does what cannot.

The tests hold the query to it. [`PeggingTests.cs`](../tests/QMS.Tests/PeggingTests.cs) checks the pegs, and that the plan still reads `100% Native Pushdown`.
