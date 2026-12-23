using System.IO.Compression;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using FileProcessing.Contracts;
using FileProcessing.Data;
using SkiaSharp;

namespace Processing.Worker;

public sealed record ProcessedArtifact(
    string RelativePath,
    string FileName,
    string ContentType,
    long SizeBytes);

public sealed class FileProcessorEngine(LocalFileStorage storage)
{
    private static readonly JsonSerializerOptions PrettyJson = new() { WriteIndented = true };
    private static readonly UTF8Encoding Utf8NoBom = new(encoderShouldEmitUTF8Identifier: false);

    public async Task<ProcessedArtifact> ProcessAsync(FileProcessingJobMessage job, CancellationToken ct)
    {
        var sourcePath = storage.ResolveFullPath(job.SourceStoragePath);
        if (!File.Exists(sourcePath))
        {
            throw new FileNotFoundException($"Khong tim thay tep nguon trong File Storage: {job.SourceStoragePath}", sourcePath);
        }

        return OperationTypes.Normalize(job.Operation) switch
        {
            OperationTypes.Compress => await CompressAsync(job, sourcePath, ct),
            OperationTypes.Thumbnail => await CreateThumbnailAsync(job, sourcePath, ct),
            OperationTypes.Convert => await ConvertFormatAsync(job, sourcePath, ct),
            OperationTypes.Analyze => await AnalyzeAsync(job, sourcePath, ct),
            _ => throw new InvalidOperationException($"Loai xu ly khong duoc ho tro: '{job.Operation}'.")
        };
    }

    private async Task<ProcessedArtifact> CompressAsync(
        FileProcessingJobMessage job,
        string sourcePath,
        CancellationToken ct)
    {
        var baseName = Path.GetFileNameWithoutExtension(job.OriginalFileName);
        var resultFileName = $"{baseName}.zip";
        var (relativePath, fullPath) = storage.PrepareResultPath(job.JobId, resultFileName);

        await using (var zipStream = new FileStream(fullPath, FileMode.Create, FileAccess.Write, FileShare.None))
        using (var archive = new ZipArchive(zipStream, ZipArchiveMode.Create, leaveOpen: false))
        {
            var dataEntry = archive.CreateEntry(job.OriginalFileName, CompressionLevel.Optimal);
            await using (var sourceStream = File.OpenRead(sourcePath))
            await using (var entryStream = dataEntry.Open())
            {
                await sourceStream.CopyToAsync(entryStream, ct);
            }

            var metaEntry = archive.CreateEntry("processing-info.json", CompressionLevel.Optimal);
            var metadata = new
            {
                job.JobId,
                job.FileId,
                job.OriginalFileName,
                operation = OperationTypes.Compress,
                originalSizeBytes = new FileInfo(sourcePath).Length,
                processedAtUtc = DateTimeOffset.UtcNow
            };
            await using (var metaStream = metaEntry.Open())
            {
                await JsonSerializer.SerializeAsync(metaStream, metadata, PrettyJson, ct);
            }
        }

        var info = new FileInfo(fullPath);
        return new ProcessedArtifact(relativePath, resultFileName, "application/zip", info.Length);
    }

    private async Task<ProcessedArtifact> CreateThumbnailAsync(
        FileProcessingJobMessage job,
        string sourcePath,
        CancellationToken ct)
    {
        var maxWidth = job.ThumbnailWidth ?? 256;
        var maxHeight = job.ThumbnailHeight ?? 256;
        var baseName = Path.GetFileNameWithoutExtension(job.OriginalFileName);
        var resultFileName = $"{baseName}_thumb_{maxWidth}x{maxHeight}.png";
        var (relativePath, fullPath) = storage.PrepareResultPath(job.JobId, resultFileName);

        var bytes = await File.ReadAllBytesAsync(sourcePath, ct);
        using var original = DecodeBitmapOrThrow(bytes, job.OriginalFileName);

        var ratio = Math.Min((double)maxWidth / original.Width, (double)maxHeight / original.Height);
        ratio = Math.Min(ratio, 1.0);
        var targetWidth = Math.Max(1, (int)Math.Round(original.Width * ratio));
        var targetHeight = Math.Max(1, (int)Math.Round(original.Height * ratio));

        using var resized = original.Resize(new SKImageInfo(targetWidth, targetHeight), SKSamplingOptions.Default)
            ?? throw new InvalidOperationException("Khong the thay doi kich thuoc anh de tao thumbnail.");

        using var image = SKImage.FromBitmap(resized);
        using var encoded = image.Encode(SKEncodedImageFormat.Png, 100);
        await using (var outStream = File.Open(fullPath, FileMode.Create, FileAccess.Write, FileShare.None))
        {
            encoded.SaveTo(outStream);
        }

        var info = new FileInfo(fullPath);
        return new ProcessedArtifact(relativePath, resultFileName, "image/png", info.Length);
    }

    private async Task<ProcessedArtifact> ConvertFormatAsync(
        FileProcessingJobMessage job,
        string sourcePath,
        CancellationToken ct)
    {
        var ext = Path.GetExtension(job.OriginalFileName).ToLowerInvariant();
        var baseName = Path.GetFileNameWithoutExtension(job.OriginalFileName);
        var requestedFormat = job.TargetFormat?.Trim().TrimStart('.').ToLowerInvariant();

        // 1. Chuyển đổi định dạng ảnh (PNG <-> JPEG <-> WEBP)
        if (ext is ".png" or ".jpg" or ".jpeg" or ".webp" or ".bmp" or ".gif")
        {
            var target = string.IsNullOrWhiteSpace(requestedFormat)
                ? (ext == ".png" ? "jpg" : "png")
                : requestedFormat;

            var (outExt, contentType, skFormat) = target switch
            {
                "jpg" or "jpeg" => (".jpg", "image/jpeg", SKEncodedImageFormat.Jpeg),
                "png" => (".png", "image/png", SKEncodedImageFormat.Png),
                "webp" => (".webp", "image/webp", SKEncodedImageFormat.Webp),
                _ => throw new InvalidOperationException(
                    $"Dinh dang dich '{target}' khong ho tro cho anh (ho tro: png, jpg, webp).")
            };

            var resultFileName = $"{baseName}{outExt}";
            var (relativePath, fullPath) = storage.PrepareResultPath(job.JobId, resultFileName);

            var bytes = await File.ReadAllBytesAsync(sourcePath, ct);
            using var bitmap = DecodeBitmapOrThrow(bytes, job.OriginalFileName);
            using var image = SKImage.FromBitmap(bitmap);
            using var encoded = image.Encode(skFormat, 85);

            await using (var outStream = File.Open(fullPath, FileMode.Create, FileAccess.Write, FileShare.None))
            {
                encoded.SaveTo(outStream);
            }

            var info = new FileInfo(fullPath);
            return new ProcessedArtifact(relativePath, resultFileName, contentType, info.Length);
        }

        // 2. Chuyển đổi CSV -> JSON
        if (ext == ".csv")
        {
            var lines = await File.ReadAllLinesAsync(sourcePath, ct);
            var nonEmpty = lines.Where(l => !string.IsNullOrWhiteSpace(l)).ToArray();
            if (nonEmpty.Length == 0)
            {
                throw new InvalidOperationException("Tep CSV rong, khong the chuyen doi sang JSON.");
            }

            var headers = SplitCsvLine(nonEmpty[0]);
            var rows = new List<Dictionary<string, string>>();
            for (var i = 1; i < nonEmpty.Length; i++)
            {
                var cols = SplitCsvLine(nonEmpty[i]);
                var row = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
                for (var c = 0; c < headers.Length; c++)
                {
                    row[headers[c]] = c < cols.Length ? cols[c] : string.Empty;
                }
                rows.Add(row);
            }

            var resultFileName = $"{baseName}.json";
            var (relativePath, fullPath) = storage.PrepareResultPath(job.JobId, resultFileName);
            var json = JsonSerializer.Serialize(new
            {
                sourceFile = job.OriginalFileName,
                rowCount = rows.Count,
                columns = headers,
                rows
            }, PrettyJson);
            await File.WriteAllTextAsync(fullPath, json, Utf8NoBom, ct);

            var info = new FileInfo(fullPath);
            return new ProcessedArtifact(relativePath, resultFileName, "application/json", info.Length);
        }

        // 3. Chuyển đổi TXT / MD / LOG / JSON -> HTML hoặc JSON
        if (ext is ".txt" or ".md" or ".log" or ".json")
        {
            var text = await File.ReadAllTextAsync(sourcePath, ct);
            if (requestedFormat == "json")
            {
                var resultFileName = $"{baseName}_converted.json";
                var (relativePath, fullPath) = storage.PrepareResultPath(job.JobId, resultFileName);
                var lines = text.Split('\n');
                var payload = JsonSerializer.Serialize(new
                {
                    sourceFile = job.OriginalFileName,
                    lineCount = lines.Length,
                    characterCount = text.Length,
                    content = text
                }, PrettyJson);
                await File.WriteAllTextAsync(fullPath, payload, Utf8NoBom, ct);
                return new ProcessedArtifact(relativePath, resultFileName, "application/json", new FileInfo(fullPath).Length);
            }

            var htmlFileName = $"{baseName}.html";
            var (htmlRelPath, htmlFullPath) = storage.PrepareResultPath(job.JobId, htmlFileName);
            var escapedTitle = WebUtility.HtmlEncode(job.OriginalFileName);
            var escapedBody = WebUtility.HtmlEncode(text);
            var html = $$"""
                <!DOCTYPE html>
                <html lang="vi">
                <head>
                  <meta charset="UTF-8" />
                  <title>{{escapedTitle}}</title>
                  <style>
                    body { font-family: system-ui, sans-serif; max-width: 820px; margin: 32px auto; padding: 0 16px; background: #0f172a; color: #e2e8f0; }
                    pre { background: #1e293b; padding: 16px; border-radius: 8px; overflow-x: auto; white-space: pre-wrap; }
                  </style>
                </head>
                <body>
                  <h1>{{escapedTitle}}</h1>
                  <p>Converted asynchronously by Processing.Worker (Job: {{WebUtility.HtmlEncode(job.JobId)}})</p>
                  <pre>{{escapedBody}}</pre>
                </body>
                </html>
                """;
            await File.WriteAllTextAsync(htmlFullPath, html, Utf8NoBom, ct);
            return new ProcessedArtifact(htmlRelPath, htmlFileName, "text/html; charset=utf-8", new FileInfo(htmlFullPath).Length);
        }

        throw new InvalidOperationException(
            $"Chua ho tro chuyen doi dinh dang cho tep '{job.OriginalFileName}' (ho tro: png/jpg/webp/bmp/gif, csv, txt/md/log/json).");
    }

    private async Task<ProcessedArtifact> AnalyzeAsync(
        FileProcessingJobMessage job,
        string sourcePath,
        CancellationToken ct)
    {
        var bytes = await File.ReadAllBytesAsync(sourcePath, ct);
        var sha256 = Convert.ToHexStringLower(SHA256.HashData(bytes));
        var md5 = Convert.ToHexStringLower(MD5.HashData(bytes));

        SKCodec? codec = null;
        try
        {
            using var ms = new MemoryStream(bytes);
            codec = SKCodec.Create(ms);
        }
        catch
        {
            // Không phải tệp ảnh, bỏ qua
        }

        var imageMetadata = codec is null
            ? null
            : new
            {
                width = codec.Info.Width,
                height = codec.Info.Height,
                encodedFormat = codec.EncodedFormat.ToString()
            };
        codec?.Dispose();

        var isLikelyText = imageMetadata is null && !bytes.Take(Math.Min(bytes.Length, 4096)).Contains((byte)0);
        int? lineCount = null;
        int? wordCount = null;
        string? preview = null;

        if (isLikelyText)
        {
            var text = Encoding.UTF8.GetString(bytes);
            lineCount = text.Split('\n').Length;
            wordCount = text.Split([' ', '\t', '\r', '\n'], StringSplitOptions.RemoveEmptyEntries).Length;
            preview = text.Length > 200 ? text[..200] + "..." : text;
        }

        var report = new
        {
            job.JobId,
            job.FileId,
            job.OriginalFileName,
            job.ContentType,
            sizeBytes = bytes.Length,
            sha256,
            md5,
            image = imageMetadata,
            textStats = isLikelyText
                ? new { lineCount, wordCount, preview }
                : null,
            analyzedAtUtc = DateTimeOffset.UtcNow
        };

        var baseName = Path.GetFileNameWithoutExtension(job.OriginalFileName);
        var resultFileName = $"{baseName}_analysis.json";
        var (relativePath, fullPath) = storage.PrepareResultPath(job.JobId, resultFileName);

        await File.WriteAllTextAsync(fullPath, JsonSerializer.Serialize(report, PrettyJson), Utf8NoBom, ct);
        return new ProcessedArtifact(relativePath, resultFileName, "application/json", new FileInfo(fullPath).Length);
    }

    private static SKBitmap DecodeBitmapOrThrow(byte[] bytes, string fileName)
    {
        using var ms = new MemoryStream(bytes);
        using var codec = SKCodec.Create(ms);
        if (codec is null)
        {
            throw new InvalidOperationException(
                $"Tep '{fileName}' khong phai dinh dang anh hop le (ho tro PNG, JPEG, WEBP, GIF, BMP).");
        }

        var bitmap = SKBitmap.Decode(codec);
        return bitmap ?? throw new InvalidOperationException($"Khong the giai ma tep anh '{fileName}'.");
    }

    private static string[] SplitCsvLine(string line)
    {
        var fields = new List<string>();
        var current = new StringBuilder();
        var inQuotes = false;

        for (var i = 0; i < line.Length; i++)
        {
            var ch = line[i];
            if (ch == '"')
            {
                if (inQuotes && i + 1 < line.Length && line[i + 1] == '"')
                {
                    current.Append('"');
                    i++;
                }
                else
                {
                    inQuotes = !inQuotes;
                }
            }
            else if (ch == ',' && !inQuotes)
            {
                fields.Add(current.ToString().Trim());
                current.Clear();
            }
            else
            {
                current.Append(ch);
            }
        }

        fields.Add(current.ToString().Trim());
        return fields.ToArray();
    }
}
