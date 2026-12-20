using System.Net.Http.Headers;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using QMS.Core.Accounts;
using QMS.Web;

namespace QMS.Tests;

/// <summary>Who is at the pages in a test: an administrator, unless it is about who may do what.</summary>
internal static class Someone
{
    public static readonly Person Viewer = Of(Role.Viewer), Planner = Of(Role.Planner), Manager = Of(Role.Manager), Admin = Of(Role.Admin);

    private static Person Of(Role role) => new($"{role.ToString().ToLowerInvariant()}@example.org", $"A {role}", role);

    /// <summary>A client of the API with the token of someone in that planners' file: a planner, unless it is about who may do what.</summary>
    public static HttpClient Asking(this WebApplicationFactory<Program> api, string overrides, Role role = Role.Planner)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(overrides)!);
        AccountStore accounts = new(overrides);
        Person who = Of(role);
        accounts.Save(who.Login, who.Name, role, "test");
        HttpClient client = api.CreateClient();
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", accounts.NewToken(who.Login, "test"));
        return client;
    }

    private sealed class Seated(Func<Person> who) : Session
    {
        protected override Person Look() => who();
    }

    /// <summary>The desks, with someone at them: who, asked each time.</summary>
    public static void AtDesk(IServiceCollection services, string lake, string overrides, string? settings = null, Func<Person>? who = null)
    {
        Web.Web.AddDesk(services, lake, overrides, settings);
        services.AddSingleton<Session>(new Seated(who ?? (() => Admin)));
    }
}
