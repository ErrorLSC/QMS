using QMS.Cli;
using QMS.Core.Fcl;

namespace QMS.Tests;

public sealed class QmsConfigTests
{
    private static string Sample => File.ReadAllText(Path.Combine(Repository(), "qms.sample.toml"));

    private static string Repository()
    {
        DirectoryInfo? d = new(AppContext.BaseDirectory);
        while (d != null && !File.Exists(Path.Combine(d.FullName, "QMS.slnx"))) d = d.Parent;
        return d?.FullName ?? throw new DirectoryNotFoundException("QMS.slnx not found above the test binaries.");
    }

    [Fact]
    public void The_sample_reads_every_key()
    {
        QmsConfig config = QmsConfig.Parse(Sample);

        Assert.Equal(new ConsolidationConfig("VENDOR", 167_048, 35_000, 8, 1.0), config.Consolidation);
        Assert.Equal(new Holding(300, 0.05, 52), config.Holding!.ToHolding());
    }

    [Fact]
    public void An_option_wins_over_the_file_and_the_file_over_the_default()
    {
        QmsConfig config = QmsConfig.Parse("[consolidation]\nhub = \"H\"\ndomestic = 30000\n");

        ConsolidationSettings fromFile = config.ConsolidationSettings();
        ConsolidationSettings overridden = config.ConsolidationSettings(hub: "X", domestic: 40_000);

        Assert.Equal(("H", 30_000.0, 8, (double?)null, 1.0), (fromFile.Hub, fromFile.Domestic, fromFile.Horizon, fromFile.BoxPrice, fromFile.SafetyScale));
        Assert.Equal(("X", 40_000.0), (overridden.Hub, overridden.Domestic));
        Assert.Equal(new ConsolidationSettings(), QmsConfig.Empty.ConsolidationSettings());
    }

    [Fact]
    public void A_typo_is_an_error_not_a_default()
    {
        var unknownKey = Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[consolidation]\nbox_prize = 1\n"));
        var unknownSection = Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[consolidate]\nhub = \"H\"\n"));
        var wrongType = Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[consolidation]\nhorizon = \"8\"\n"));

        Assert.Contains("consolidation.box_prize", unknownKey.Message);
        Assert.Contains("consolidate", unknownSection.Message);
        Assert.Contains("horizon", wrongType.Message);
    }

    [Fact]
    public void A_file_given_must_exist()
    {
        Assert.Throws<FileNotFoundException>(() => QmsConfig.Find(new FileInfo(Path.Combine(Path.GetTempPath(), "no-such-qms.toml"))));
    }
}
