using System.Globalization;
using System.Security.Cryptography;

namespace QMS.Core.Accounts;

/// <summary>Passwords as they are kept: PBKDF2 with SHA-256 and a salt of their own, written with its iterations so that these can grow.</summary>
internal static class Passwords
{
    private const int Iterations = 600_000, Salt = 16, Size = 32;

    private static readonly Lazy<string> Nobodys = new(() => Hash(Convert.ToHexString(RandomNumberGenerator.GetBytes(16))));

    public static string Hash(string password)
    {
        byte[] salt = RandomNumberGenerator.GetBytes(Salt);
        return string.Join('$', "pbkdf2-sha256", Iterations.ToString(CultureInfo.InvariantCulture), Convert.ToBase64String(salt),
            Convert.ToBase64String(Rfc2898DeriveBytes.Pbkdf2(password, salt, Iterations, HashAlgorithmName.SHA256, Size)));
    }

    /// <summary>Whether it is the password kept. With none kept it takes as long, and is not: the time tells nobody which accounts there are.</summary>
    public static bool Match(string password, string? kept)
    {
        string[] parts = (kept ?? Nobodys.Value).Split('$');
        byte[] hash = Convert.FromBase64String(parts[3]);
        byte[] given = Rfc2898DeriveBytes.Pbkdf2(password, Convert.FromBase64String(parts[2]), int.Parse(parts[1], CultureInfo.InvariantCulture), HashAlgorithmName.SHA256, hash.Length);
        return CryptographicOperations.FixedTimeEquals(given, hash) && kept != null;
    }
}
