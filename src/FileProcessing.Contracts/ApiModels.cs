namespace FileProcessing.Contracts;

public sealed record RegisterFileRequest(
    string FileName,
    string? ContentBase64 = null,
    string? TextContent = null,
    string? ContentType = null);

public sealed record FileRecordResponse(
    string FileId,
    string OriginalFileName,
    string ContentType,
    long SizeBytes,
    string Sha256,
    string StoragePath,
    DateTimeOffset UploadedAt);

public sealed record CreateJobRequest(
    string FileId,
    string Operation,
    string? TargetFormat = null,
    int? ThumbnailWidth = null,
    int? ThumbnailHeight = null,
    int Priority = 1,
    bool SimulateTransientFailure = false);

public sealed record JobAcceptedResponse(
    string JobId,
    string FileId,
    string Operation,
    string Status,
    int Priority,
    string StatusUrl,
    string ResultUrl,
    DateTimeOffset CreatedAt);

public sealed record JobDetailResponse(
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
    string ResultUrl,
    DateTimeOffset CreatedAt,
    DateTimeOffset? StartedAt,
    DateTimeOffset? CompletedAt,
    DateTimeOffset UpdatedAt);

public sealed record SystemSummaryResponse(
    int TotalFiles,
    int PendingJobs,
    int ProcessingJobs,
    int CompletedJobs,
    int FailedJobs);
