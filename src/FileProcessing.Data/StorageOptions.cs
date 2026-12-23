namespace FileProcessing.Data;

public sealed class StorageOptions
{
    public string RootPath { get; }
    public string DatabasePath { get; }
    public string UploadsDir { get; }
    public string ResultsDir { get; }

    public StorageOptions(string? configuredRootPath = null, string? configuredDbPath = null)
    {
        var envRoot = Environment.GetEnvironmentVariable("STORAGE_ROOT_PATH");
        var root = !string.IsNullOrWhiteSpace(configuredRootPath)
            ? configuredRootPath
            : !string.IsNullOrWhiteSpace(envRoot)
                ? envRoot
                : ResolveDefaultStorageRoot();

        RootPath = Path.GetFullPath(root);
        UploadsDir = Path.Combine(RootPath, "uploads");
        ResultsDir = Path.Combine(RootPath, "results");

        var envDb = Environment.GetEnvironmentVariable("DATABASE_PATH");
        var dbPath = !string.IsNullOrWhiteSpace(configuredDbPath)
            ? configuredDbPath
            : !string.IsNullOrWhiteSpace(envDb)
                ? envDb
                : Path.Combine(RootPath, "fileprocessing.db");

        DatabasePath = Path.GetFullPath(dbPath);
    }

    public void EnsureDirectories()
    {
        Directory.CreateDirectory(RootPath);
        Directory.CreateDirectory(UploadsDir);
        Directory.CreateDirectory(ResultsDir);

        var dbDir = Path.GetDirectoryName(DatabasePath);
        if (!string.IsNullOrWhiteSpace(dbDir))
        {
            Directory.CreateDirectory(dbDir);
        }
    }

    private static string ResolveDefaultStorageRoot()
    {
        var candidates = new[] { Directory.GetCurrentDirectory(), AppContext.BaseDirectory };
        foreach (var start in candidates)
        {
            var dir = new DirectoryInfo(start);
            while (dir is not null)
            {
                if (File.Exists(Path.Combine(dir.FullName, "AsyncFileProcessingSystem.slnx")))
                {
                    return Path.Combine(dir.FullName, "storage");
                }

                dir = dir.Parent;
            }
        }

        return Path.Combine(Directory.GetCurrentDirectory(), "storage");
    }
}
