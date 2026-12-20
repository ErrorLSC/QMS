using System.Security.Cryptography;
using System.Text;
using Microsoft.Data.Sqlite;
using QMS.Core.Decisions;

namespace QMS.Core.Accounts;

/// <summary>Who may sign in.</summary>
/// <param name="Stamp">Another with each password: who signed in before it is signed out.</param>
/// <param name="MustChange">The password was given by someone else: to be changed before anything is done.</param>
/// <param name="Token">Whether a program may ask the API in their name.</param>
public sealed record Account(string Email, string Name, Role Role, string Stamp, bool HasPassword, bool MustChange, bool Token, DateTime? RetiredAt, DateTime? LastSignIn)
{
    public Person Person => new(Email, Name, Role);
}

/// <summary>What was done to an account, by whom.</summary>
public sealed record AccountEvent(string Email, string What, string By, DateTime At);

/// <summary>The accounts of the pages and the API, in the planners' file.</summary>
/// <remarks>
/// A password is kept only as its hash, a token too. Five wrong passwords in a row close the account for a quarter of an
/// hour. An account is retired, never deleted, for the records name it; what was done to it is kept (append-only).
/// </remarks>
public sealed class AccountStore(string path)
{
    public const int ShortestPassword = 10, LongestPassword = 200, Tries = 5;

    private static readonly TimeSpan Closed = TimeSpan.FromMinutes(15);

    /// <summary>The twenty-eighth migration.</summary>
    public const string Schema = """
        CREATE TABLE account (
            email TEXT PRIMARY KEY COLLATE NOCASE CHECK (email <> ''),
            name TEXT NOT NULL CHECK (name <> ''),
            role TEXT NOT NULL CHECK (role IN ('Viewer', 'Planner', 'Manager', 'Admin')),
            password TEXT,
            must_change INTEGER NOT NULL DEFAULT 0 CHECK (must_change IN (0, 1)),
            stamp TEXT NOT NULL,
            token TEXT UNIQUE,
            failures INTEGER NOT NULL DEFAULT 0,
            closed_until TEXT,
            last_sign_in TEXT,
            retired_at TEXT
        ) STRICT;
        CREATE TRIGGER account_no_delete BEFORE DELETE ON account BEGIN SELECT RAISE(ABORT, 'an account is retired, not deleted'); END;
        CREATE TABLE account_event (
            id INTEGER PRIMARY KEY,
            email TEXT NOT NULL REFERENCES account (email),
            what TEXT NOT NULL CHECK (what <> ''),
            done_by TEXT NOT NULL CHECK (done_by <> ''),
            done_at TEXT NOT NULL
        ) STRICT;
        CREATE TRIGGER account_event_no_update BEFORE UPDATE ON account_event BEGIN SELECT RAISE(ABORT, 'account_event is append-only'); END;
        CREATE TRIGGER account_event_no_delete BEFORE DELETE ON account_event BEGIN SELECT RAISE(ABORT, 'account_event is append-only'); END;
        """;

    private const string Columns = "email, name, role, stamp, password IS NOT NULL, must_change, token IS NOT NULL, retired_at, last_sign_in";

    private readonly OverridesFile _file = new(path);

    private static Account Read(SqliteDataReader r) => new(r.GetString(0), r.GetString(1), Enum.Parse<Role>(r.GetString(2)), r.GetString(3), r.GetInt64(4) == 1, r.GetInt64(5) == 1, r.GetInt64(6) == 1,
        r.TextOrNull(7) is string retired ? PlannersSql.Time(retired) : null, r.TextOrNull(8) is string last ? PlannersSql.Time(last) : null);

    /// <summary>The accounts by name; the retired too with <paramref name="retired"/>.</summary>
    public List<Account> All(bool retired = false)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command($"SELECT {Columns} FROM account {(retired ? "" : "WHERE retired_at IS NULL")} ORDER BY name, email");
        return command.Rows(Read);
    }

    /// <summary>The account of an e-mail that may be used; null where there is none, or it is retired.</summary>
    public Account? Find(string email)
    {
        using SqliteConnection connection = _file.Open();
        return Find(connection, email) is { RetiredAt: null } found ? found : null;
    }

    private static Account? Find(SqliteConnection connection, string email)
    {
        using SqliteCommand command = connection.Command($"SELECT {Columns} FROM account WHERE email = $email", ("$email", email.Trim()));
        return command.Rows(Read).FirstOrDefault();
    }

    /// <summary>What was done to the accounts, the newest first.</summary>
    public List<AccountEvent> Events(string? email = null)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command("SELECT email, what, done_by, done_at FROM account_event WHERE $email IS NULL OR email = $email COLLATE NOCASE ORDER BY id DESC", ("$email", email?.Trim()));
        return command.Rows(r => new AccountEvent(r.GetString(0), r.GetString(1), r.GetString(2), PlannersSql.Time(r.GetString(3))));
    }

    /// <summary>Makes an account, or gives the one of that e-mail another name or role; a retired one comes back, with a password to be given anew.</summary>
    /// <exception cref="ArgumentException">The e-mail is none, the name is empty, or no administrator would be left.</exception>
    public Account Save(string email, string name, Role role, string by)
    {
        (email, name) = (email.Trim().ToLowerInvariant(), name.Trim());
        int at = email.IndexOf('@');
        if (at < 1 || at == email.Length - 1 || email.Any(char.IsWhiteSpace)) throw new ArgumentException($"'{email}' is not a valid email address.", nameof(email));
        if (name.Length == 0) throw new ArgumentException("Name is required.", nameof(name));
        if (!Enum.IsDefined(role)) throw new ArgumentException($"Role {role} does not exist.", nameof(role));
        return Change(connection =>
        {
            Account? before = Find(connection, email);
            if (before is { RetiredAt: null } && before.Name == name && before.Role == role) return before;
            if (before is { RetiredAt: null, Role: Role.Admin } && role != Role.Admin) KeepAnAdmin(connection, before);
            connection.Run("""
                INSERT INTO account (email, name, role, stamp) VALUES ($email, $name, $role, $stamp)
                ON CONFLICT (email) DO UPDATE SET name = excluded.name, role = excluded.role, retired_at = NULL
                """, ("$email", email), ("$name", name), ("$role", role.ToString()), ("$stamp", NewStamp()));
            Note(connection, email, (before == null ? "created" : before.RetiredAt != null ? "reactivated" : "changed") + $": {name}, {role}", by);
            return Find(connection, email)!;
        });
    }

    /// <summary>Gives an account a password: whoever was signed in with the one before is signed out.</summary>
    /// <param name="mustChange">It is not their own: they are to change it when they sign in.</param>
    /// <exception cref="ArgumentException">There is no such account, or the password is too short or too long.</exception>
    public Account SetPassword(string email, string password, bool mustChange, string by)
    {
        if (password.Length < ShortestPassword) throw new ArgumentException($"The password must have at least {ShortestPassword} characters.", nameof(password));
        if (password.Length > LongestPassword) throw new ArgumentException($"The password must not exceed {LongestPassword} characters.", nameof(password));
        string hash = Passwords.Hash(password);
        return Change(connection =>
        {
            Account account = Known(connection, email);
            connection.Run("UPDATE account SET password = $password, must_change = $change, stamp = $stamp, failures = 0, closed_until = NULL WHERE email = $email",
                ("$password", hash), ("$change", mustChange ? 1 : 0), ("$stamp", NewStamp()), ("$email", account.Email));
            Note(connection, account.Email, "password " + (mustChange ? "reset" : "changed"), by);
            return Find(connection, account.Email)!;
        });
    }

    /// <summary>Changes one's own password, knowing the one before; what is wrong, else null.</summary>
    public (Account? Account, string? Refusal) ChangePassword(string email, string before, string after)
    {
        (Account? account, string? refusal) = SignIn(email, before);
        if (account == null) return (null, refusal);
        if (before == after) return (null, "The new password must differ from the current password.");
        try { return (SetPassword(email, after, mustChange: false, account.Email), null); }
        catch (ArgumentException e) { return (null, e.Message.Replace($" (Parameter '{e.ParamName}')", "")); }
    }

    /// <summary>The account, where the password is its; else why not, without telling whether there is such an account.</summary>
    public (Account? Account, string? Refusal) SignIn(string email, string password, DateTime? at = null)
    {
        const string Wrong = "Incorrect email or password.";
        DateTime now = at ?? DateTime.UtcNow;
        if (password.Length > LongestPassword) return (null, Wrong);
        string? kept;
        using (SqliteConnection connection = _file.Open())
        using (SqliteCommand command = connection.Command("SELECT password, closed_until FROM account WHERE email = $email AND retired_at IS NULL", ("$email", email.Trim())))
        {
            var found = command.Rows(r => (Password: r.TextOrNull(0), Until: r.TextOrNull(1))).FirstOrDefault();
            // Closed, it is not looked at: the password may be right, and still the guessing has to stop.
            kept = found.Until is string until && PlannersSql.Time(until) > now ? null : found.Password;
        }
        bool right = Passwords.Match(password, kept);
        return Change<(Account?, string?)>(connection =>
        {
            if (!right)
            {
                if (kept == null) return (null, Wrong + $" After {Tries} failed attempts, the account is locked for {Closed.TotalMinutes:0} minutes.");
                connection.Run("""
                    UPDATE account SET closed_until = CASE WHEN failures + 1 >= $tries THEN $until ELSE closed_until END,
                        failures = CASE WHEN failures + 1 >= $tries THEN 0 ELSE failures + 1 END WHERE email = $email
                    """, ("$tries", Tries), ("$until", PlannersSql.Text(now + Closed)), ("$email", email.Trim()));
                return (null, Wrong + $" After {Tries} failed attempts, the account is locked for {Closed.TotalMinutes:0} minutes.");
            }
            // The same password still: not one changed while it was looked at.
            return connection.Run("UPDATE account SET failures = 0, closed_until = NULL, last_sign_in = $at WHERE email = $email AND password = $password AND retired_at IS NULL",
                ("$at", PlannersSql.Text(now)), ("$email", email.Trim()), ("$password", kept)) == 1 ? (Find(connection, email), null) : (null, Wrong);
        });
    }

    /// <summary>Retires an account: its sign-ins and its token end. False where it was already.</summary>
    /// <exception cref="ArgumentException">There is no such account, or no administrator would be left.</exception>
    public bool Retire(string email, string by) => Change(connection =>
    {
        Account account = Find(connection, email) ?? throw new ArgumentException($"Account {email} does not exist.", nameof(email));
        if (account.RetiredAt != null) return false;
        if (account.Role == Role.Admin) KeepAnAdmin(connection, account);
        // Taken back, it begins with a password given anew.
        connection.Run("UPDATE account SET retired_at = $at, stamp = $stamp, token = NULL, password = NULL WHERE email = $email", ("$at", PlannersSql.Now()), ("$stamp", NewStamp()), ("$email", account.Email));
        Note(connection, account.Email, "deactivated", by);
        return true;
    });

    /// <summary>A new token for programs that ask the API in the account's name, in place of the one before: told once, as only its hash is kept.</summary>
    public string NewToken(string email, string by)
    {
        string token = "qms_" + Convert.ToHexStringLower(RandomNumberGenerator.GetBytes(32));
        Change(connection =>
        {
            Account account = Known(connection, email);
            connection.Run("UPDATE account SET token = $token WHERE email = $email", ("$token", Hashed(token)), ("$email", account.Email));
            Note(connection, account.Email, "API token created", by);
            return true;
        });
        return token;
    }

    /// <summary>Takes the account's token away; false where it had none.</summary>
    public bool EndToken(string email, string by) => Change(connection =>
    {
        Account account = Known(connection, email);
        if (!account.Token) return false;
        connection.Run("UPDATE account SET token = NULL WHERE email = $email", ("$email", account.Email));
        Note(connection, account.Email, "API token revoked", by);
        return true;
    });

    /// <summary>Whose token it is; null where it is nobody's.</summary>
    public Account? OfToken(string token)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command($"SELECT {Columns} FROM account WHERE token = $token AND retired_at IS NULL", ("$token", Hashed(token)));
        return command.Rows(Read).FirstOrDefault();
    }

    /// <summary>A token is as random as its hash: no salt is needed to keep it.</summary>
    private static string Hashed(string token) => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(token)));

    private static string NewStamp() => Convert.ToHexStringLower(RandomNumberGenerator.GetBytes(16));

    private static Account Known(SqliteConnection connection, string email) =>
        Find(connection, email) is { RetiredAt: null } found ? found : throw new ArgumentException($"Account {email} does not exist.", nameof(email));

    private static void KeepAnAdmin(SqliteConnection connection, Account but)
    {
        using SqliteCommand command = connection.Command("SELECT COUNT(*) FROM account WHERE role = 'Admin' AND retired_at IS NULL AND email <> $email", ("$email", but.Email));
        if ((long)command.ExecuteScalar()! == 0) throw new ArgumentException($"{but.Email} is the only administrator. Create another administrator first.", nameof(but));
    }

    private static void Note(SqliteConnection connection, string email, string what, string by) =>
        connection.Run("INSERT INTO account_event (email, what, done_by, done_at) VALUES ($email, $what, $by, $at)", ("$email", email), ("$what", what), ("$by", by), ("$at", PlannersSql.Now()));

    /// <summary>Does it in one transaction: what was looked at is what is changed.</summary>
    private T Change<T>(Func<SqliteConnection, T> work)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        T done = work(connection);
        transaction.Commit();
        return done;
    }
}
