namespace FileProcessing.Contracts;

public static class OperationTypes
{
    public const string Compress = "compress";
    public const string Thumbnail = "thumbnail";
    public const string Convert = "convert";
    public const string Analyze = "analyze";

    public static readonly string[] All = [Compress, Thumbnail, Convert, Analyze];

    public static bool IsSupported(string? operation) =>
        !string.IsNullOrWhiteSpace(operation) &&
        All.Any(op => string.Equals(op, operation.Trim(), StringComparison.OrdinalIgnoreCase));

    public static string Normalize(string operation) => operation.Trim().ToLowerInvariant();
}
