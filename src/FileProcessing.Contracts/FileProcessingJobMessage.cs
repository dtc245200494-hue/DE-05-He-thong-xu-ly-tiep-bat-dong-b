namespace FileProcessing.Contracts;

public sealed record FileProcessingJobMessage(
    string JobId,
    string FileId,
    string OriginalFileName,
    string SourceStoragePath,
    string ContentType,
    string Operation,
    string? TargetFormat,
    int? ThumbnailWidth,
    int? ThumbnailHeight,
    int Priority,
    bool SimulateTransientFailure,
    DateTimeOffset EnqueuedAt);
