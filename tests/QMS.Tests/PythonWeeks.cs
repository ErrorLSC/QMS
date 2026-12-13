using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;

namespace QMS.Tests;

/// <summary>
/// The Python version, which made the stored classification, took the orders of some years for those of the week before.
/// With such orders dated a week earlier, the corrected code must come to the stored results.
/// </summary>
internal static class PythonWeeks
{
    /// <summary>The orders up to <paramref name="asOf"/>, those of years that start on a Tuesday, Wednesday or Thursday a week earlier.</summary>
    public static DataFrame Redate(DataFrame lines, DateOnly asOf)
    {
        using (lines)
            return lines.AsQueryable<DemandLine>().Where(l => l.LODTE <= asOf).ToList()
                .Select(l => IsShifted(l.LODTE.Year) ? l with { LODTE = l.LODTE.AddDays(-7) } : l)
                .AsPolarsQueryable().ToDataFrame();
    }

    private static bool IsShifted(int year) =>
        new DateOnly(year, 1, 1).DayOfWeek is DayOfWeek.Tuesday or DayOfWeek.Wednesday or DayOfWeek.Thursday;
}
