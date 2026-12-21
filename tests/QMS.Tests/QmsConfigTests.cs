using QMS.Core.Runs;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.Planning;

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

        Assert.Equal(new ConsolidationConfig("VENDOR", 8, 1.0, 2, 35), config.Consolidation);
        Assert.Equal(new LakeConfig("data/lake", false), config.Lake);
        Assert.False(config.PlanLake!.Review);
        Assert.Equal("data/WHMaster.db", config.WarehousePath);
        Assert.Null(QmsConfig.Parse("").WarehousePath);
        Assert.Equal(new Holding(300, 0.05, 52), config.Holding!.ToHolding());
        CargoRules cargo = config.CargoRules;
        Assert.Equal(["LINE_A", "LINE_B"], cargo.ConsolidatedLines);
        Assert.Equal(["00", "01"], cargo.NeverFlyGroups);
        Assert.Equal("WORD", cargo.NeverFlyWord);
        Assert.Equal(6, cargo.NeverFlyDigits);
        Assert.Null(QmsConfig.Parse("").CargoRules.NeverFlyDigits);
        Assert.Contains("never_fly_digits", Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[cargo]\nnever_fly_digits = 0\n")).Message);
        Assert.Equal((1.15, 1_400.0, 2_000.0, 250.0), (cargo.GrossFactor, cargo.NeverFlyDensity, cargo.ConsolidatedDensity, cargo.OtherDensity));
        Assert.Equal(200, cargo.MaxAirKg);
        Assert.Same(cargo.ConsolidatedLines.GetType(), config.ConsolidationSettings().Cargo!.ConsolidatedLines.GetType());
    }

    [Fact]
    public void The_port_charge_is_no_setting_but_a_tariff()
    {
        InvalidDataException refused = Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[consolidation]\ndomestic = 35000\n"));
        Assert.Contains("consolidation.domestic is no longer a setting.", refused.Message);
        Assert.Contains("Vessel charges at port port", refused.Message);
    }

    [Fact]
    public void An_option_wins_over_the_file_and_the_file_over_the_default()
    {
        QmsConfig config = QmsConfig.Parse("[consolidation]\nhub = \"H\"\nhorizon = 10\n");

        ConsolidationSettings fromFile = config.ConsolidationSettings();
        ConsolidationSettings overridden = config.ConsolidationSettings(hub: "X", horizon: 12);

        Assert.Equal(("H", PortCharges.Assumed, 10, 1.0), (fromFile.Hub, fromFile.Domestic, fromFile.Horizon, fromFile.SafetyScale));
        Assert.Equal(("X", 12), (overridden.Hub, overridden.Horizon));
        ConsolidationSettings empty = QmsConfig.Empty.ConsolidationSettings();
        Assert.Equal(new ConsolidationSettings(Cargo: CargoRules.None), empty with { Forecast = null, Mrp = null });
        Assert.Equal(new MrpParams(), empty.Mrp);
        Assert.Equal(new ForecastParams().MethodsByType, empty.Forecast!.MethodsByType);
    }

    [Fact]
    public void Demand_counts_on_the_day_wanted_unless_the_settings_say_the_day_ordered()
    {
        Assert.Equal(DemandDate.Requested, QmsConfig.Parse(Sample).DemandDate);
        Assert.Equal(DemandDate.Requested, QmsConfig.Parse("").DemandDate);
        Assert.Equal(DemandDate.Ordered, QmsConfig.Parse("[forecast]\ndemand_date = \"ordered\"\n").DemandDate);
        Assert.Contains("demand_date", Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[forecast]\ndemand_date = \"shipped\"\n")).Message);
    }

    [Fact]
    public void Known_orders_consume_three_months_back_none_forward_and_without_limit_unless_set()
    {
        ForecastParams sample = QmsConfig.Parse(Sample).ForecastParams, set = QmsConfig.Parse(
            "[forecast]\nconsumption_backward_weeks = 4\nconsumption_forward_weeks = 2\nconsumption_outlier_share = 0.5\n").ForecastParams;

        Assert.Equal((13, 0, (double?)null), (sample.ConsumeBackwardWeeks, sample.ConsumeForwardWeeks, sample.ConsumeOutlierShare));
        Assert.Equal((new ForecastParams().ConsumeBackwardWeeks, new ForecastParams().ConsumeForwardWeeks), (13, 0));
        Assert.Equal((4, 2, (double?)0.5), (set.ConsumeBackwardWeeks, set.ConsumeForwardWeeks, set.ConsumeOutlierShare));
        Assert.Contains("consumption_outlier_share", Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[forecast]\nconsumption_outlier_share = 0\n")).Message);
        Assert.Contains("consumption_backward_weeks", Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[forecast]\nconsumption_backward_weeks = -1\n")).Message);
    }

    [Fact]
    public void The_planning_horizon_is_the_forecasts_and_consolidation_stays_within_it()
    {
        Assert.Equal(26, QmsConfig.Parse(Sample).ForecastParams.HorizonWeeks);
        Assert.Equal(ForecastParams.DefaultHorizonWeeks, QmsConfig.Parse("").ForecastParams.HorizonWeeks);
        QmsConfig longer = QmsConfig.Parse("[forecast]\nhorizon_weeks = 30\n[consolidation]\nhorizon = 27\n");
        Assert.Equal((30, 30), (longer.ForecastParams.HorizonWeeks, longer.ConsolidationSettings().Forecast!.HorizonWeeks));

        Assert.Contains("horizon_weeks", Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[forecast]\nhorizon_weeks = 0\n")).Message);
        Assert.Contains("consolidation.horizon", Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[consolidation]\nhorizon = 27\n")).Message);
        // An option past it is refused by the step itself.
        ConsolidationSettings past = QmsConfig.Parse("").ConsolidationSettings(horizon: 27);
        Assert.Contains("planning horizon", Assert.Throws<ArgumentException>(() => ConsolidationTable.Update(new RawTables(), new(2025, 7, 18), past)).Message);
    }

    [Fact]
    public void The_calendar_weeks_begin_on_the_day_named()
    {
        Assert.Equal(new CalendarSettings(), QmsConfig.Parse("").CalendarSettings);
        Assert.Equal(new CalendarSettings(), QmsConfig.Parse(Sample).CalendarSettings);
        Assert.Equal(new CalendarSettings { WeekStart = DayOfWeek.Sunday }, QmsConfig.Parse("[calendar]\nweek_start = \"Sunday\"\n").CalendarSettings);
        Assert.Contains("calendar.week_start", Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[calendar]\nweek_start = \"3\"\n")).Message);
        // Plans are kept by partial week: the bucket is the reader's to choose.
        Assert.Contains("calendar.bucket", Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[calendar]\nbucket = \"month\"\n")).Message);
    }

    [Fact]
    public void Goods_wait_for_a_container_two_weeks_and_are_counted_on_for_35_days_unless_told_otherwise()
    {
        foreach (string text in new[] { "", Sample })
            Assert.Equal((2, 35), (QmsConfig.Parse(text).ConsolidationSettings().MaxWait, QmsConfig.Parse(text).ConsolidationSettings().StuckDays));
        ConsolidationSettings set = QmsConfig.Parse("[consolidation]\nmax_wait = 0\nstuck_days = 60\n").ConsolidationSettings();
        Assert.Equal((0, 60), (set.MaxWait, set.StuckDays));
        Assert.Contains("max_wait", Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[consolidation]\nmax_wait = -1\n")).Message);
        Assert.Contains("stuck_days", Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[consolidation]\nstuck_days = -1\n")).Message);
    }

    [Fact]
    public void Netting_serves_an_order_in_hand_before_new_forecast_unless_told_otherwise()
    {
        string[] normal = ["COM_ORDER", "COM_FCST", "NEW_ORDER", "UNF_ORDER", "NEW_FCST"], last = ["COM_ORDER", "COM_FCST", "NEW_ORDER", "NEW_FCST", "UNF_ORDER"];
        Assert.Equal(normal, QmsConfig.Parse("").NettingParams.Priority);
        Assert.Equal(normal, QmsConfig.Parse(Sample).NettingParams.Priority);
        static string Toml(IEnumerable<string> classes) => $"[netting]\npriority = [{string.Join(", ", classes.Select(c => $"\"{c}\""))}]\n";
        Assert.Equal(last, QmsConfig.Parse(Toml(last)).NettingParams.Priority);
        // A class left out, twice, or unknown.
        foreach (string[] wrong in new string[][] { last[..4], [.. last, "UNF_ORDER"], [.. last[..4], "OLD_ORDER"] })
            Assert.Contains("netting.priority", Assert.Throws<InvalidDataException>(() => QmsConfig.Parse(Toml(wrong))).Message);
    }

    [Fact]
    public void The_return_to_forecast_counts_planned_orders_unless_told_not_to()
    {
        Assert.True(QmsConfig.Parse("").RtfParams.Planned);
        Assert.True(QmsConfig.Parse(Sample).RtfParams.Planned);
        Assert.False(QmsConfig.Parse("[rtf]\nplanned = false\n").RtfParams.Planned);
        Assert.Contains("rtf.firm", Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[rtf]\nfirm = true\n")).Message);
    }

    [Fact]
    public void A_typo_is_an_error_not_a_default()
    {
        var unknownKey = Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[consolidation]\ncontainer_prize = 1\n"));
        var unknownSection = Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[consolidate]\nhub = \"H\"\n"));
        var wrongType = Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[consolidation]\nhorizon = \"8\"\n"));
        var notTexts = Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[cargo]\nconsolidated_lines = [1, 2]\n"));
        Assert.Contains("consolidated_lines", notTexts.Message);

        Assert.Contains("consolidation.container_prize", unknownKey.Message);
        Assert.Contains("consolidate", unknownSection.Message);
        Assert.Contains("horizon", wrongType.Message);
    }

    [Fact]
    public void The_samples_safety_is_the_codes_default()
    {
        SafetyParams sample = QmsConfig.Parse(Sample).SafetyParams, code = new();

        Assert.Equal((code.Scale, code.MinServiceLevel, code.MaxServiceLevel), (sample.Scale, sample.MinServiceLevel, sample.MaxServiceLevel));
        Assert.Equal(code.MethodsByType, sample.MethodsByType);
        Assert.Equal(code with { MethodsByType = sample.MethodsByType }, sample);
    }

    [Fact]
    public void Safety_methods_replace_the_default_whole_and_are_checked()
    {
        SafetyParams own = QmsConfig.Parse("[safety]\nscale = 1.1\n[safety.methods_by_type]\n").SafetyParams;
        SafetyParams burst = QmsConfig.Parse("[safety.methods_by_type]\n\"Burst Demand\" = \"Intermittent Demand\"\n").SafetyParams;

        Assert.Equal((1.1, 0), (own.Scale, own.MethodsByType.Count));
        Assert.Equal(new Dictionary<string, string> { ["Burst Demand"] = "Intermittent Demand" }, burst.MethodsByType);
        Assert.Equal(1, burst.Scale);
        Assert.Contains("\"Trend\"", Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[safety.methods_by_type]\n\"Trend\" = \"Steady Demand\"\n")).Message);
        Assert.Contains("0 < min ≤ max < 1", Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[safety]\nmin_service_level = 0.97\n")).Message);
        Assert.Contains("scale", Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[safety]\nscale = 0\n")).Message);
        Assert.Equal(0.25, QmsConfig.Parse("[safety]\nsource_wait = 0.25\n").SafetyParams.SourceWait);
        Assert.Contains("source_wait", Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[safety]\nsource_wait = 1.5\n")).Message);
    }

    [Fact]
    public void The_samples_forecast_is_the_codes_default_and_its_names_are_checked()
    {
        ForecastParams sample = QmsConfig.Parse(Sample).ForecastParams, code = new();

        Assert.Equal(code.MethodsByType, sample.MethodsByType);
        Assert.Equal(code with { MethodsByType = sample.MethodsByType }, sample);
        Assert.Empty(QmsConfig.Parse("[forecast.methods_by_type]\n").ForecastParams.MethodsByType);
        Assert.Equal(DemandForecast.Tsb, QmsConfig.Parse("[forecast.methods_by_type]\n\"Intermittent Demand\" = \"TSB\"\n").ForecastParams.MethodsByType["Intermittent Demand"]);
        string bad = Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[forecast.methods_by_type]\n\"Steady\" = \"Mean\"\n")).Message;
        Assert.Contains("\"Steady\"", bad);
        Assert.Contains("\"Mean\"", bad);
    }

    [Fact]
    public void The_lake_lies_where_the_settings_file_says_from_its_folder()
    {
        string file = Path.Combine(Path.GetTempPath(), "settings", "qms.toml");

        Assert.Equal(Path.Combine(Path.GetTempPath(), "settings", "data", "lake"), QmsConfig.Parse("[lake]\npath = \"data/lake\"\n", file).PlanLake!.Root);
        Assert.Null(QmsConfig.Parse("[mrp]\nmin_moq = 1\n", file).PlanLake);
        Assert.Contains("lake.where", Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[lake]\nwhere = \"x\"\n")).Message);
        // The keys of the DuckDB days are gone: a file that still has them is told so.
        Assert.Contains("lake.primary", Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[lake]\npath = \"l\"\nprimary = true\n")).Message);
    }

    [Fact]
    public void The_samples_mrp_is_the_codes_default_and_its_values_are_checked()
    {
        Assert.Equal(new MrpParams(), QmsConfig.Parse(Sample).MrpParams);
        Assert.Equal(new MrpParams() { UseLots = true, RoundUpToLots = true }, QmsConfig.Parse("[mrp]\nuse_lots = true\nround_up_to_lots = true\n").MrpParams);
        Assert.Contains("min_moq", Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[mrp]\nmin_moq = 0\n")).Message);
        Assert.Equal(0, QmsConfig.Parse("[mrp]\nbridge_to = 0\n").MrpParams.BridgeTo);
        Assert.Contains("bridge_to", Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[mrp]\nbridge_to = 1.5\n")).Message);
        Assert.Equal(0.95, QmsConfig.Parse("[mrp]\noverstock_quantile = 0.95\n").MrpParams.OverstockQuantile);
        Assert.Contains("overstock_quantile", Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[mrp]\noverstock_quantile = 1\n")).Message);
        Assert.Contains("use_moq", Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[mrp]\nuse_moq = \"yes\"\n")).Message);
    }

    [Fact]
    public void A_file_given_must_exist()
    {
        Assert.Throws<FileNotFoundException>(() => QmsConfig.Find(new FileInfo(Path.Combine(Path.GetTempPath(), "no-such-qms.toml"))));
    }
}
