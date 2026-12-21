using System.Reflection;
using Bunit;
using Bunit.TestDoubles;
using Microsoft.AspNetCore.Components;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using QMS.Core.Accounts;
using QMS.Web.Components.Layout;

namespace QMS.Tests;

/// <summary>The tabs: the work from left to right, and every page under one of them.</summary>
public sealed class LayoutTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("qms-layout-").FullName;
    private readonly BunitContext _page = new();
    private Person _who = Someone.Admin;

    public void Dispose()
    {
        _page.Dispose();
        PageWaits.DeleteFolder(_root);
    }

    [Fact]
    public void Every_page_is_under_one_tab_and_the_tabs_are_the_workflow()
    {
        _page.JSInterop.Mode = JSRuntimeMode.Loose;
        Someone.AtDesk(_page.Services, Path.Combine(_root, "lake"), Path.Combine(_root, "overrides.db"), who: () => _who);
        _page.Services.AddSingleton<IConfiguration>(new ConfigurationBuilder().Build());
        NavigationManager navigation = _page.Services.GetRequiredService<NavigationManager>();
        string[] routes = [.. typeof(MainLayout).Assembly.GetTypes().SelectMany(t => t.GetCustomAttributes<RouteAttribute>()).Select(r => r.Template).Except(["/sign-in", "/password"])];
        Assert.Contains("/backtest", routes);
        foreach (string route in routes)
        {
            navigation.NavigateTo(route);
            IRenderedComponent<MainLayout> shown = _page.Render<MainLayout>();
            Assert.True(shown.FindAll(".top a.active").Count == 1, $"{route} is under {shown.FindAll(".top a.active").Count} tabs");
        }

        navigation.NavigateTo("/");
        IRenderedComponent<MainLayout> orders = _page.Render<MainLayout>();
        Assert.Equal(["Input", "Plan", "Orders", "Loading", "Shipments", "Order release", "BI"], orders.FindAll(".top nav a").Select(a => a.TextContent));
        Assert.Equal(["Order proposals", "Large orders", "Air freight"], orders.FindAll(".side a").Select(a => a.TextContent));
        Assert.Equal(["Approvals", "Settings"], orders.FindAll(".who a").Take(2).Select(a => a.TextContent)); // nothing waits: no count

        navigation.NavigateTo("/approvals");
        Assert.Empty(_page.Render<MainLayout>().FindAll(".side")); // a page alone needs no list

        navigation.NavigateTo("/release");
        Assert.Equal(["Run and publish", "Flagged plans", "Scenarios", "Published plan", "ERP change requests"], _page.Render<MainLayout>().FindAll(".side a").Select(a => a.TextContent));

        // The accounts are for administrators, the other lists for everyone to see.
        navigation.NavigateTo("/reasons");
        Assert.Equal(["Reason codes", "Exception texts", "Accounts", "Approvers"], _page.Render<MainLayout>().FindAll(".side a").Select(a => a.TextContent));
        _who = Someone.Planner;
        _ = _page.Services.GetRequiredService<QMS.Web.Session>().Now;
        Assert.Equal(["Reason codes", "Exception texts"], _page.Render<MainLayout>().FindAll(".side a").Select(a => a.TextContent));
    }
}
