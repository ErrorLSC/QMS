using System.Security.Claims;
using System.Security.Cryptography;
using System.Text;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Authentication.Cookies;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Components.Authorization;
using Microsoft.AspNetCore.Components.Server;
using Microsoft.AspNetCore.DataProtection;
using QMS.Core.Accounts;

namespace QMS.Web;

/// <summary>Signing in to the pages: with an account, or on trial where the environment is one to try things in.</summary>
/// <param name="trial">Whether anyone may come in as any role, without a password (<c>Qms:Trial</c>).</param>
public sealed class SignIns(string overrides, bool trial)
{
    public const string Page = "/sign-in", PasswordPage = "/password", Return = "to";

    private const string Stamp = "stamp", Trial = "trial";

    private readonly Lazy<AccountStore> _accounts = new(() => new(overrides));

    public AccountStore Accounts => _accounts.Value;

    public bool TrialOpen => trial;

    /// <summary>Who one is on trial. The manager is the mock's director, who may approve.</summary>
    public static Person OnTrial(Role role) => new(role == Role.Manager ? "director@example.com" : $"{role.ToString().ToLowerInvariant()}@example.com", $"Trial {role.ToString().ToLowerInvariant()}", role);

    private static ClaimsPrincipal Principal(Person person, params Claim[] more) => new(new ClaimsIdentity(
        [new(ClaimTypes.NameIdentifier, person.Login), new(ClaimTypes.Name, person.Name), new(ClaimTypes.Role, person.Role.ToString()), .. more], CookieAuthenticationDefaults.AuthenticationScheme));

    public static ClaimsPrincipal Principal(Account account) => Principal(account.Person, new Claim(Stamp, account.Stamp));

    public static ClaimsPrincipal Principal(Role role) => Principal(OnTrial(role), new Claim(Trial, role.ToString()));

    /// <summary>The account signed in with, if it still is as it was.</summary>
    private Account? Kept(ClaimsPrincipal user) =>
        user.FindFirstValue(Stamp) is string stamp && user.FindFirstValue(ClaimTypes.NameIdentifier) is string login && Accounts.Find(login) is Account a && a.Stamp == stamp ? a : null;

    /// <summary>Who it is now: the role is the account's, not the one it had when it signed in. Null where the sign-in is no longer good, or the password is still to be changed.</summary>
    public Person? Of(ClaimsPrincipal user) =>
        user.FindFirstValue(Trial) is string role ? trial && Enum.TryParse(role, out Role tried) && Enum.IsDefined(tried) ? OnTrial(tried) : null
            : Kept(user) is { MustChange: false } account ? account.Person : null;

    /// <summary>Whether the password was given by someone else, and is to be changed first.</summary>
    public bool MustChange(ClaimsPrincipal user) => Kept(user) is { MustChange: true };

    public static bool IsTrial(ClaimsPrincipal user) => user.HasClaim(c => c.Type == Trial);

    /// <summary>Whether the sign-in says who it is as they are now: another role or name is to be signed in anew.</summary>
    internal bool Current(ClaimsPrincipal user) =>
        MustChange(user) || Of(user) is Person p && user.FindFirstValue(ClaimTypes.Role) == p.Role.ToString() && user.FindFirstValue(ClaimTypes.Name) == p.Name;

    /// <summary>Looks at each request's sign-in: one no longer good is none, and one of another role since is that role's.</summary>
    private async Task Validate(CookieValidatePrincipalContext context)
    {
        if (context.Principal is not ClaimsPrincipal user || Current(user)) return;
        if (!IsTrial(user) && Kept(user) is Account account)
        {
            context.ReplacePrincipal(Principal(account));
            context.ShouldRenew = true;
            return;
        }
        context.RejectPrincipal();
        await context.HttpContext.SignOutAsync();
    }

    /// <summary>Where to go after signing in: a page of this site, whatever the address says.</summary>
    public static string Local(string? to) =>
        to is ['/', ..] && to is not ['/', '/' or '\\', ..] && !to.Any(char.IsControl) && !to.StartsWith(Page, StringComparison.OrdinalIgnoreCase) && !to.StartsWith("/sign-out", StringComparison.OrdinalIgnoreCase) ? to : "/";

    public static void Add(IServiceCollection services, string overrides, bool trial)
    {
        SignIns signIns = new(overrides, trial);
        services.AddSingleton(signIns);
        services.AddScoped<Session, PageSession>();
        services.AddScoped<AuthenticationStateProvider, CircuitSignIn>();
        services.AddCascadingAuthenticationState();
        // A browser sends a machine's cookies to every port of it. Each environment has its own name and keys, by its
        // planners' file, so that a sign-in to the test data is none to production.
        string file = Path.GetFullPath(overrides), mark = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(file)))[..12];
        services.AddDataProtection().SetApplicationName("QMS " + file);
        services.AddAuthentication(CookieAuthenticationDefaults.AuthenticationScheme).AddCookie(options =>
        {
            options.Cookie.Name = "qms-" + mark;
            options.Cookie.HttpOnly = true;
            options.Cookie.SameSite = SameSiteMode.Lax;
            options.ExpireTimeSpan = TimeSpan.FromHours(12);
            options.SlidingExpiration = true;
            (options.LoginPath, options.AccessDeniedPath, options.ReturnUrlParameter) = (Page, "/", Return);
            options.Events.OnValidatePrincipal = signIns.Validate;
        });
        // Whatever is served is for those signed in, unless it says otherwise.
        services.AddAuthorizationBuilder().SetFallbackPolicy(new AuthorizationPolicyBuilder().RequireAuthenticatedUser().Build());
    }

    /// <summary>After who it is, and before any page: a password given by someone else is changed first; and the way out.</summary>
    public static void Use(WebApplication app)
    {
        app.UseAuthentication();
        app.UseAuthorization();
        app.Use(async (context, next) =>
        {
            if (context.User.Identity?.IsAuthenticated == true && context.GetEndpoint()?.Metadata.GetMetadata<IAllowAnonymous>() == null
                && !context.Request.Path.StartsWithSegments(PasswordPage) && context.RequestServices.GetRequiredService<SignIns>().MustChange(context.User))
                context.Response.Redirect(PasswordPage);
            else await next(context);
        });
    }
}

/// <summary>The sign-in of an open page, looked at again every minute: one no longer good closes the page.</summary>
internal sealed class CircuitSignIn(ILoggerFactory logs, SignIns signIns) : RevalidatingServerAuthenticationStateProvider(logs)
{
    protected override TimeSpan RevalidationInterval => TimeSpan.FromMinutes(1);

    protected override Task<bool> ValidateAuthenticationStateAsync(AuthenticationState state, CancellationToken cancellation) => Task.FromResult(signIns.Current(state.User) && !signIns.MustChange(state.User));
}
