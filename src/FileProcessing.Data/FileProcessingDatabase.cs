using FileProcessing.Contracts;
using Microsoft.Data.Sqlite;

namespace FileProcessing.Data;

public sealed class FileProcessingDatabase
{
    private readonly string _connectionString;
    private readonly StorageOptions _options;

    public FileProcessingDatabase(StorageOptions options)
    {
        _options = options;
        _connectionString = new SqliteConnectionStringBuilder
        {
            DataSource = options.DatabasePath,
            Mode = SqliteOpenMode.ReadWriteCreate,
            Cache = SqliteCacheMode.Shared
        }.ToString();
    }

    public async Task InitializeAsync(CancellationToken ct = default)
    {
        _options.EnsureDirectories();
        await using var conn = await OpenConnectionAsync(ct);

        const string ddl = """
            PRAGMA journal_mode = WAL;
            PRAGMA busy_timeout = 5000;
            PRAGMA foreign_keys = ON;

            CREATE TABLE IF NOT EXISTS Files (
                FileId TEXT PRIMARY KEY,
                OriginalFileName TEXT NOT NULL,
                ContentType TEXT NOT NULL,
                SizeBytes INTEGER NOT NULL,
                Sha256 TEXT NOT NULL,
                StoragePath TEXT NOT NULL,
                UploadedAt TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS Jobs (
                JobId TEXT PRIMARY KEY,
                FileId TEXT NOT NULL,
                OriginalFileName TEXT NOT NULL,
                Operation TEXT NOT NULL,
                OptionsJson TEXT NULL,
                Status TEXT NOT NULL,
                Priority INTEGER NOT NULL DEFAULT 1,
                WorkerName TEXT NULL,
                AttemptCount INTEGER NOT NULL DEFAULT 0,
                ResultPath TEXT NULL,
                ResultFileName TEXT NULL,
                ResultContentType TEXT NULL,
                ResultSizeBytes INTEGER NULL,
                ErrorMessage TEXT NULL,
                CreatedAt TEXT NOT NULL,
                StartedAt TEXT NULL,
                CompletedAt TEXT NULL,
                UpdatedAt TEXT NOT NULL,
                FOREIGN KEY (FileId) REFERENCES Files(FileId)
            );

            CREATE INDEX IF NOT EXISTS IX_Jobs_FileId ON Jobs(FileId);
            CREATE INDEX IF NOT EXISTS IX_Jobs_Status ON Jobs(Status);
            CREATE INDEX IF NOT EXISTS IX_Jobs_CreatedAt ON Jobs(CreatedAt DESC);
            """;

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = ddl;
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task InsertFileAsync(FileEntity file, CancellationToken ct = default)
    {
        await using var conn = await OpenConnectionAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            INSERT INTO Files (FileId, OriginalFileName, ContentType, SizeBytes, Sha256, StoragePath, UploadedAt)
            VALUES ($fileId, $originalFileName, $contentType, $sizeBytes, $sha256, $storagePath, $uploadedAt);
            """;
        cmd.Parameters.AddWithValue("$fileId", file.FileId);
        cmd.Parameters.AddWithValue("$originalFileName", file.OriginalFileName);
        cmd.Parameters.AddWithValue("$contentType", file.ContentType);
        cmd.Parameters.AddWithValue("$sizeBytes", file.SizeBytes);
        cmd.Parameters.AddWithValue("$sha256", file.Sha256);
        cmd.Parameters.AddWithValue("$storagePath", file.StoragePath);
        cmd.Parameters.AddWithValue("$uploadedAt", file.UploadedAt.ToString("O"));
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task<FileEntity?> GetFileAsync(string fileId, CancellationToken ct = default)
    {
        await using var conn = await OpenConnectionAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT FileId, OriginalFileName, ContentType, SizeBytes, Sha256, StoragePath, UploadedAt
            FROM Files
            WHERE FileId = $fileId;
            """;
        cmd.Parameters.AddWithValue("$fileId", fileId);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
        {
            return null;
        }

        return ReadFile(reader);
    }

    public async Task<List<FileEntity>> ListFilesAsync(CancellationToken ct = default)
    {
        await using var conn = await OpenConnectionAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT FileId, OriginalFileName, ContentType, SizeBytes, Sha256, StoragePath, UploadedAt
            FROM Files
            ORDER BY UploadedAt DESC;
            """;

        var list = new List<FileEntity>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            list.Add(ReadFile(reader));
        }

        return list;
    }

    public async Task InsertJobAsync(JobEntity job, CancellationToken ct = default)
    {
        await using var conn = await OpenConnectionAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            INSERT INTO Jobs (
                JobId, FileId, OriginalFileName, Operation, OptionsJson, Status, Priority,
                WorkerName, AttemptCount, ResultPath, ResultFileName, ResultContentType,
                ResultSizeBytes, ErrorMessage, CreatedAt, StartedAt, CompletedAt, UpdatedAt
            )
            VALUES (
                $jobId, $fileId, $originalFileName, $operation, $optionsJson, $status, $priority,
                $workerName, $attemptCount, $resultPath, $resultFileName, $resultContentType,
                $resultSizeBytes, $errorMessage, $createdAt, $startedAt, $completedAt, $updatedAt
            );
            """;
        cmd.Parameters.AddWithValue("$jobId", job.JobId);
        cmd.Parameters.AddWithValue("$fileId", job.FileId);
        cmd.Parameters.AddWithValue("$originalFileName", job.OriginalFileName);
        cmd.Parameters.AddWithValue("$operation", job.Operation);
        cmd.Parameters.AddWithValue("$optionsJson", (object?)job.OptionsJson ?? DBNull.Value);
        cmd.Parameters.AddWithValue("$status", job.Status);
        cmd.Parameters.AddWithValue("$priority", job.Priority);
        cmd.Parameters.AddWithValue("$workerName", (object?)job.WorkerName ?? DBNull.Value);
        cmd.Parameters.AddWithValue("$attemptCount", job.AttemptCount);
        cmd.Parameters.AddWithValue("$resultPath", (object?)job.ResultPath ?? DBNull.Value);
        cmd.Parameters.AddWithValue("$resultFileName", (object?)job.ResultFileName ?? DBNull.Value);
        cmd.Parameters.AddWithValue("$resultContentType", (object?)job.ResultContentType ?? DBNull.Value);
        cmd.Parameters.AddWithValue("$resultSizeBytes", (object?)job.ResultSizeBytes ?? DBNull.Value);
        cmd.Parameters.AddWithValue("$errorMessage", (object?)job.ErrorMessage ?? DBNull.Value);
        cmd.Parameters.AddWithValue("$createdAt", job.CreatedAt.ToString("O"));
        cmd.Parameters.AddWithValue("$startedAt", job.StartedAt.HasValue ? job.StartedAt.Value.ToString("O") : DBNull.Value);
        cmd.Parameters.AddWithValue("$completedAt", job.CompletedAt.HasValue ? job.CompletedAt.Value.ToString("O") : DBNull.Value);
        cmd.Parameters.AddWithValue("$updatedAt", job.UpdatedAt.ToString("O"));
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task<JobEntity?> GetJobAsync(string jobId, CancellationToken ct = default)
    {
        await using var conn = await OpenConnectionAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT JobId, FileId, OriginalFileName, Operation, OptionsJson, Status, Priority,
                   WorkerName, AttemptCount, ResultPath, ResultFileName, ResultContentType,
                   ResultSizeBytes, ErrorMessage, CreatedAt, StartedAt, CompletedAt, UpdatedAt
            FROM Jobs
            WHERE JobId = $jobId;
            """;
        cmd.Parameters.AddWithValue("$jobId", jobId);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
        {
            return null;
        }

        return ReadJob(reader);
    }

    public async Task<List<JobEntity>> ListJobsAsync(
        string? status = null,
        string? fileId = null,
        string? operation = null,
        CancellationToken ct = default)
    {
        await using var conn = await OpenConnectionAsync(ct);
        await using var cmd = conn.CreateCommand();

        var clauses = new List<string>();
        if (!string.IsNullOrWhiteSpace(status))
        {
            clauses.Add("LOWER(Status) = LOWER($status)");
            cmd.Parameters.AddWithValue("$status", status.Trim());
        }
        if (!string.IsNullOrWhiteSpace(fileId))
        {
            clauses.Add("FileId = $fileId");
            cmd.Parameters.AddWithValue("$fileId", fileId.Trim());
        }
        if (!string.IsNullOrWhiteSpace(operation))
        {
            clauses.Add("LOWER(Operation) = LOWER($operation)");
            cmd.Parameters.AddWithValue("$operation", operation.Trim());
        }

        var whereSql = clauses.Count > 0 ? "WHERE " + string.Join(" AND ", clauses) : string.Empty;
        cmd.CommandText = $"""
            SELECT JobId, FileId, OriginalFileName, Operation, OptionsJson, Status, Priority,
                   WorkerName, AttemptCount, ResultPath, ResultFileName, ResultContentType,
                   ResultSizeBytes, ErrorMessage, CreatedAt, StartedAt, CompletedAt, UpdatedAt
            FROM Jobs
            {whereSql}
            ORDER BY CreatedAt DESC;
            """;

        var list = new List<JobEntity>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            list.Add(ReadJob(reader));
        }

        return list;
    }

    public async Task<JobEntity?> GetLatestCompletedJobForFileAsync(string fileId, CancellationToken ct = default)
    {
        await using var conn = await OpenConnectionAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT JobId, FileId, OriginalFileName, Operation, OptionsJson, Status, Priority,
                   WorkerName, AttemptCount, ResultPath, ResultFileName, ResultContentType,
                   ResultSizeBytes, ErrorMessage, CreatedAt, StartedAt, CompletedAt, UpdatedAt
            FROM Jobs
            WHERE FileId = $fileId AND Status = $status
            ORDER BY CompletedAt DESC, UpdatedAt DESC
            LIMIT 1;
            """;
        cmd.Parameters.AddWithValue("$fileId", fileId);
        cmd.Parameters.AddWithValue("$status", JobStatuses.Completed);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        return await reader.ReadAsync(ct) ? ReadJob(reader) : null;
    }

    public async Task<JobEntity?> GetLatestJobForFileAsync(string fileId, CancellationToken ct = default)
    {
        await using var conn = await OpenConnectionAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT JobId, FileId, OriginalFileName, Operation, OptionsJson, Status, Priority,
                   WorkerName, AttemptCount, ResultPath, ResultFileName, ResultContentType,
                   ResultSizeBytes, ErrorMessage, CreatedAt, StartedAt, CompletedAt, UpdatedAt
            FROM Jobs
            WHERE FileId = $fileId
            ORDER BY CreatedAt DESC
            LIMIT 1;
            """;
        cmd.Parameters.AddWithValue("$fileId", fileId);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        return await reader.ReadAsync(ct) ? ReadJob(reader) : null;
    }

    public async Task MarkJobProcessingAsync(string jobId, string workerName, CancellationToken ct = default)
    {
        var now = DateTimeOffset.UtcNow.ToString("O");
        await using var conn = await OpenConnectionAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            UPDATE Jobs
            SET Status = $status,
                WorkerName = $workerName,
                AttemptCount = AttemptCount + 1,
                StartedAt = COALESCE(StartedAt, $now),
                ErrorMessage = NULL,
                UpdatedAt = $now
            WHERE JobId = $jobId;
            """;
        cmd.Parameters.AddWithValue("$status", JobStatuses.Processing);
        cmd.Parameters.AddWithValue("$workerName", workerName);
        cmd.Parameters.AddWithValue("$now", now);
        cmd.Parameters.AddWithValue("$jobId", jobId);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task MarkJobCompletedAsync(
        string jobId,
        string workerName,
        string resultPath,
        string resultFileName,
        string resultContentType,
        long resultSizeBytes,
        CancellationToken ct = default)
    {
        var now = DateTimeOffset.UtcNow.ToString("O");
        await using var conn = await OpenConnectionAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            UPDATE Jobs
            SET Status = $status,
                WorkerName = $workerName,
                ResultPath = $resultPath,
                ResultFileName = $resultFileName,
                ResultContentType = $resultContentType,
                ResultSizeBytes = $resultSizeBytes,
                ErrorMessage = NULL,
                CompletedAt = $now,
                UpdatedAt = $now
            WHERE JobId = $jobId;
            """;
        cmd.Parameters.AddWithValue("$status", JobStatuses.Completed);
        cmd.Parameters.AddWithValue("$workerName", workerName);
        cmd.Parameters.AddWithValue("$resultPath", resultPath);
        cmd.Parameters.AddWithValue("$resultFileName", resultFileName);
        cmd.Parameters.AddWithValue("$resultContentType", resultContentType);
        cmd.Parameters.AddWithValue("$resultSizeBytes", resultSizeBytes);
        cmd.Parameters.AddWithValue("$now", now);
        cmd.Parameters.AddWithValue("$jobId", jobId);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task MarkJobFailedAsync(
        string jobId,
        string? workerName,
        string errorMessage,
        CancellationToken ct = default)
    {
        var now = DateTimeOffset.UtcNow.ToString("O");
        await using var conn = await OpenConnectionAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            UPDATE Jobs
            SET Status = $status,
                WorkerName = COALESCE($workerName, WorkerName),
                ErrorMessage = $errorMessage,
                CompletedAt = $now,
                UpdatedAt = $now
            WHERE JobId = $jobId;
            """;
        cmd.Parameters.AddWithValue("$status", JobStatuses.Failed);
        cmd.Parameters.AddWithValue("$workerName", (object?)workerName ?? DBNull.Value);
        cmd.Parameters.AddWithValue("$errorMessage", errorMessage);
        cmd.Parameters.AddWithValue("$now", now);
        cmd.Parameters.AddWithValue("$jobId", jobId);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task<SystemSummaryResponse> GetSummaryAsync(CancellationToken ct = default)
    {
        await using var conn = await OpenConnectionAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT
                (SELECT COUNT(*) FROM Files) AS TotalFiles,
                (SELECT COUNT(*) FROM Jobs WHERE Status = 'Pending') AS PendingJobs,
                (SELECT COUNT(*) FROM Jobs WHERE Status = 'Processing') AS ProcessingJobs,
                (SELECT COUNT(*) FROM Jobs WHERE Status = 'Completed') AS CompletedJobs,
                (SELECT COUNT(*) FROM Jobs WHERE Status = 'Failed') AS FailedJobs;
            """;

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        await reader.ReadAsync(ct);
        return new SystemSummaryResponse(
            reader.GetInt32(0),
            reader.GetInt32(1),
            reader.GetInt32(2),
            reader.GetInt32(3),
            reader.GetInt32(4));
    }

    private async Task<SqliteConnection> OpenConnectionAsync(CancellationToken ct)
    {
        var conn = new SqliteConnection(_connectionString);
        await conn.OpenAsync(ct);
        await using var pragma = conn.CreateCommand();
        pragma.CommandText = "PRAGMA busy_timeout = 5000; PRAGMA foreign_keys = ON;";
        await pragma.ExecuteNonQueryAsync(ct);
        return conn;
    }

    private static FileEntity ReadFile(SqliteDataReader r) => new(
        FileId: r.GetString(0),
        OriginalFileName: r.GetString(1),
        ContentType: r.GetString(2),
        SizeBytes: r.GetInt64(3),
        Sha256: r.GetString(4),
        StoragePath: r.GetString(5),
        UploadedAt: DateTimeOffset.Parse(r.GetString(6)));

    private static JobEntity ReadJob(SqliteDataReader r) => new(
        JobId: r.GetString(0),
        FileId: r.GetString(1),
        OriginalFileName: r.GetString(2),
        Operation: r.GetString(3),
        OptionsJson: r.IsDBNull(4) ? null : r.GetString(4),
        Status: r.GetString(5),
        Priority: r.GetInt32(6),
        WorkerName: r.IsDBNull(7) ? null : r.GetString(7),
        AttemptCount: r.GetInt32(8),
        ResultPath: r.IsDBNull(9) ? null : r.GetString(9),
        ResultFileName: r.IsDBNull(10) ? null : r.GetString(10),
        ResultContentType: r.IsDBNull(11) ? null : r.GetString(11),
        ResultSizeBytes: r.IsDBNull(12) ? null : r.GetInt64(12),
        ErrorMessage: r.IsDBNull(13) ? null : r.GetString(13),
        CreatedAt: DateTimeOffset.Parse(r.GetString(14)),
        StartedAt: r.IsDBNull(15) ? null : DateTimeOffset.Parse(r.GetString(15)),
        CompletedAt: r.IsDBNull(16) ? null : DateTimeOffset.Parse(r.GetString(16)),
        UpdatedAt: DateTimeOffset.Parse(r.GetString(17)));
}
