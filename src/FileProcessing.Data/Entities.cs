namespace FileProcessing.Data;

public sealed record FileEntity(
    string FileId,
    string OriginalFileName,
    string ContentType,
    long SizeBytes,
    string Sha256,
    string StoragePath,
    DateTimeOffset UploadedAt);

public sealed record JobEntity(
    string JobId,
    string FileId,
    string OriginalFileName,
    string Operation,
    string? OptionsJson,
    string Status,
    int Priority,
    string? WorkerName,
    int AttemptCount,
    string? ResultPath,
    string? ResultFileName,
    string? ResultContentType,
    long? ResultSizeBytes,
    string? ErrorMessage,
    DateTimeOffset CreatedAt,
    DateTimeOffset? StartedAt,
    DateTimeOffset? CompletedAt,
    DateTimeOffset UpdatedAt);
