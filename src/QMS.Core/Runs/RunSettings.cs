namespace QMS.Core.Runs;

/// <summary>The stores the pages and the API work on, and the settings file their runs take: the one the command line reads (Qms:Settings).</summary>
public sealed record RunSettings(string Lake, string Overrides, string? File)
{
    /// <summary>The settings file's, on the application's own lake and planners' file.</summary>
    /// <exception cref="InvalidOperationException">There is none.</exception>
    public QmsConfig Config()
    {
        if (File is not string file || !System.IO.File.Exists(file))
            throw new InvalidOperationException($"Settings file {File ?? "(Qms:Settings)"} not found. The application uses the same file as the command line.");
        QmsConfig read = QmsConfig.Load(file);
        return read with { Lake = new(Lake, read.Lake?.Review), Overrides = new(Overrides) };
    }
}
