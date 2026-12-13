using System.Runtime.CompilerServices;
using Microsoft.Data.Sqlite;
using QMS.Core;

namespace QMS.Tests;

public class WarehouseDbTests
{
    private static readonly WarehouseDb Db = new(DatabasePath());

    private static string DatabasePath([CallerFilePath] string here = "") =>
        Path.GetFullPath(Path.Combine(Path.GetDirectoryName(here)!, "../../data/WHMaster.db"));

    [Fact]
    public void Query_reads_every_row_of_demand_history()
    {
        using var df = Db.Query("SELECT ITEMNUM, Warehouse, LODTE, LQORD FROM DEMANDHISTORY");

        Assert.Equal(28873, df.Height);
        Assert.Equal(4, df.Width);
    }

    [Fact]
    public void Database_cannot_be_written()
    {
        // Matches no row, so the data is safe even if the read-only mode were lost.
        Assert.Throws<SqliteException>(() => Db.Query("DELETE FROM DEMANDHISTORY WHERE 1 = 0"));
    }
}
