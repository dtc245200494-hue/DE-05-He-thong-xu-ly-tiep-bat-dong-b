using System.Security.Cryptography;

namespace FileProcessing.Data;

public sealed class LocalFileStorage(StorageOptions options)
{
    public StorageOptions Options { get; } = options;

    public async Task<(string RelativePath, string FullPath, long SizeBytes, string Sha256)> SaveUploadAsync(
        string fileId,
        string originalFileName,
        Stream contentStream,
        CancellationToken ct = default)
    {
        Options.EnsureDirectories();
        var safeName = SanitizeFileName(originalFileName);
        var storedFileName = $"{fileId}_{safeName}";
        var fullPath = Path.Combine(Options.UploadsDir, storedFileName);
        var relativePath = Path.Combine("uploads", storedFileName).Replace('\\', '/');

        using var sha256 = SHA256.Create();
        await using var fileStream = new FileStream(fullPath, FileMode.Create, FileAccess.Write, FileShare.None, 81920, useAsync: true);

        var buffer = new byte[81920];
        long totalBytes = 0;
        int bytesRead;
        while ((bytesRead = await contentStream.ReadAsync(buffer, ct)) > 0)
        {
            await fileStream.WriteAsync(buffer.AsMemory(0, bytesRead), ct);
            sha256.TransformBlock(buffer, 0, bytesRead, null, 0);
            totalBytes += bytesRead;
        }

        sha256.TransformFinalBlock([], 0, 0);
        var hashHex = Convert.ToHexStringLower(sha256.Hash ?? []);
        return (relativePath, fullPath, totalBytes, hashHex);
    }

    public (string RelativePath, string FullPath) PrepareResultPath(string jobId, string resultFileName)
    {
        Options.EnsureDirectories();
        var safeName = SanitizeFileName(resultFileName);
        var storedFileName = $"{jobId}_{safeName}";
        var fullPath = Path.Combine(Options.ResultsDir, storedFileName);
        var relativePath = Path.Combine("results", storedFileName).Replace('\\', '/');
        return (relativePath, fullPath);
    }

    public string ResolveFullPath(string relativeOrFullPath)
    {
        var candidate = Path.IsPathRooted(relativeOrFullPath)
            ? Path.GetFullPath(relativeOrFullPath)
            : Path.GetFullPath(Path.Combine(Options.RootPath, relativeOrFullPath));

        var rootPrefix = Options.RootPath.EndsWith(Path.DirectorySeparatorChar)
            ? Options.RootPath
            : Options.RootPath + Path.DirectorySeparatorChar;

        if (!candidate.StartsWith(rootPrefix, StringComparison.Ordinal))
        {
            throw new InvalidOperationException("Duong dan tep nam ngoai thu muc luu tru hop le.");
        }

        return candidate;
    }

    public static string SanitizeFileName(string fileName)
    {
        var nameOnly = Path.GetFileName(fileName.Trim());
        if (string.IsNullOrWhiteSpace(nameOnly))
        {
            return "file.bin";
        }

        var invalid = Path.GetInvalidFileNameChars();
        var chars = nameOnly
            .Select(ch => invalid.Contains(ch) || char.IsWhiteSpace(ch) ? '_' : ch)
            .ToArray();

        var sanitized = new string(chars);
        return sanitized.Length > 120 ? sanitized[^120..] : sanitized;
    }
}
