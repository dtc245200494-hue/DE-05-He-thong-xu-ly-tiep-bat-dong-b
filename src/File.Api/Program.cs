using System.Text;
using System.Text.Json;
using File.Api.Services;
using FileProcessing.Contracts;
using FileProcessing.Data;
using Microsoft.AspNetCore.Http.Features;
using RabbitMQ.Client.Exceptions;

var builder = WebApplication.CreateBuilder(args);

var storageOptions = new StorageOptions(
    builder.Configuration["Storage:RootPath"],
    builder.Configuration["Database:Path"]);

builder.Services.AddSingleton(storageOptions);
builder.Services.AddSingleton<FileProcessingDatabase>();
builder.Services.AddSingleton<LocalFileStorage>();
builder.Services.AddSingleton<RabbitMqJobPublisher>();
builder.Services.AddGrpc();

builder.Services.Configure<FormOptions>(options =>
{
    options.MultipartBodyLengthLimit = 50 * 1024 * 1024; // 50 MB
});

var app = builder.Build();

var database = app.Services.GetRequiredService<FileProcessingDatabase>();
await database.InitializeAsync();

app.UseStaticFiles();
app.MapGrpcService<FileMonitorGrpcService>();

// Trang Dashboard giao diện trực quan
app.MapGet("/ui", () => Results.Redirect("/index.html"));

// Thông tin dịch vụ & tóm tắt trạng thái
app.MapGet("/", async (FileProcessingDatabase db, StorageOptions opts, CancellationToken ct) =>
{
    var summary = await db.GetSummaryAsync(ct);
    return Results.Ok(new
    {
        service = "File.Api",
        topic = "De tai 05 - He thong xu ly tep bat dong bo",
        queue = MessagingNames.JobsQueue,
        deadLetterQueue = MessagingNames.DeadLetterQueue,
        supportedOperations = OperationTypes.All,
        storageRoot = opts.RootPath,
        databasePath = opts.DatabasePath,
        dashboardUrl = "/ui",
        grpcEndpoint = "http://localhost:5205",
        summary,
        endpoints = new[]
        {
            "POST /files",
            "GET  /files",
            "GET  /files/{id}",
            "POST /jobs",
            "GET  /jobs",
            "GET  /jobs/{id}",
            "GET  /files/{id}/result"
        }
    });
});

// 1. POST /files - Hỗ trợ cả multipart/form-data (upload tệp thật) và application/json (đăng ký tệp)
app.MapPost("/files", async (
    HttpRequest httpRequest,
    LocalFileStorage storage,
    FileProcessingDatabase db,
    CancellationToken ct) =>
{
    string originalFileName;
    string contentType;
    Stream? uploadStream = null;
    MemoryStream? memoryStream = null;

    try
    {
        if (httpRequest.HasFormContentType)
        {
            var form = await httpRequest.ReadFormAsync(ct);
            var formFile = form.Files.GetFile("file") ?? form.Files.FirstOrDefault();
            if (formFile is null || formFile.Length == 0)
            {
                return Results.BadRequest(new { error = "Vui long dinh kem tep hop le trong truong 'file' (khong duoc rong)." });
            }

            originalFileName = Path.GetFileName(formFile.FileName);
            contentType = string.IsNullOrWhiteSpace(formFile.ContentType)
                ? GuessContentType(originalFileName)
                : formFile.ContentType;
            uploadStream = formFile.OpenReadStream();
        }
        else if (httpRequest.ContentType?.Contains("application/json", StringComparison.OrdinalIgnoreCase) == true)
        {
            RegisterFileRequest? body;
            try
            {
                body = await httpRequest.ReadFromJsonAsync<RegisterFileRequest>(cancellationToken: ct);
            }
            catch (JsonException)
            {
                return Results.BadRequest(new { error = "JSON dau vao khong hop le." });
            }

            if (body is null || string.IsNullOrWhiteSpace(body.FileName))
            {
                return Results.BadRequest(new { error = "fileName la bat buoc." });
            }

            byte[] bytes;
            if (!string.IsNullOrWhiteSpace(body.ContentBase64))
            {
                try
                {
                    bytes = Convert.FromBase64String(body.ContentBase64);
                }
                catch (FormatException)
                {
                    return Results.BadRequest(new { error = "contentBase64 khong dung dinh dang Base64." });
                }
            }
            else if (body.TextContent is not null)
            {
                bytes = Encoding.UTF8.GetBytes(body.TextContent);
            }
            else
            {
                return Results.BadRequest(new { error = "Can cung cap 'textContent' hoac 'contentBase64' khi dang ky tep qua JSON." });
            }

            if (bytes.Length == 0)
            {
                return Results.BadRequest(new { error = "Noi dung tep khong duoc rong." });
            }

            originalFileName = Path.GetFileName(body.FileName.Trim());
            contentType = string.IsNullOrWhiteSpace(body.ContentType)
                ? GuessContentType(originalFileName)
                : body.ContentType.Trim();
            memoryStream = new MemoryStream(bytes);
            uploadStream = memoryStream;
        }
        else
        {
            return Results.BadRequest(new
            {
                error = "Ho tro Content-Type 'multipart/form-data' (tai tep) hoac 'application/json' (dang ky tep)."
            });
        }

        var fileId = $"FILE-{Guid.NewGuid().ToString("N")[..10].ToUpperInvariant()}";
        var (relativePath, _, sizeBytes, sha256) = await storage.SaveUploadAsync(fileId, originalFileName, uploadStream, ct);

        var entity = new FileEntity(
            FileId: fileId,
            OriginalFileName: originalFileName,
            ContentType: contentType,
            SizeBytes: sizeBytes,
            Sha256: sha256,
            StoragePath: relativePath,
            UploadedAt: DateTimeOffset.UtcNow);

        await db.InsertFileAsync(entity, ct);

        var response = ToFileResponse(entity);
        return Results.Created($"/files/{fileId}", response);
    }
    finally
    {
        if (uploadStream is not null)
        {
            await uploadStream.DisposeAsync();
        }

        if (memoryStream is not null)
        {
            await memoryStream.DisposeAsync();
        }
    }
}).DisableAntiforgery();

// Danh sách tệp đã tải lên
app.MapGet("/files", async (FileProcessingDatabase db, CancellationToken ct) =>
{
    var files = await db.ListFilesAsync(ct);
    return Results.Ok(files.Select(ToFileResponse));
});

// Chi tiết 1 tệp
app.MapGet("/files/{id}", async (string id, FileProcessingDatabase db, CancellationToken ct) =>
{
    var file = await db.GetFileAsync(id, ct);
    return file is null
        ? Results.NotFound(new { error = $"Khong tim thay tep '{id}'." })
        : Results.Ok(ToFileResponse(file));
});

// 2. POST /jobs - Tạo job xử lý (Pending) + đẩy vào RabbitMQ -> trả 202 Accepted ngay
app.MapPost("/jobs", async (
    CreateJobRequest request,
    FileProcessingDatabase db,
    RabbitMqJobPublisher publisher,
    CancellationToken ct) =>
{
    // Kiểm tra đầu vào chặt chẽ ở cửa vào (tinh tuý BT1/PT1 từ Bài 6)
    if (string.IsNullOrWhiteSpace(request.FileId))
    {
        return Results.BadRequest(new { error = "fileId la bat buoc." });
    }

    if (!OperationTypes.IsSupported(request.Operation))
    {
        return Results.BadRequest(new
        {
            error = $"operation khong hop le. Ho tro: {string.Join(", ", OperationTypes.All)}."
        });
    }

    if (request.Priority is < 1 or > 3)
    {
        return Results.BadRequest(new { error = "priority chi nhan 1 (thuong), 2 (cao), 3 (khan)." });
    }

    if (request.ThumbnailWidth is < 16 or > 2048 || request.ThumbnailHeight is < 16 or > 2048)
    {
        return Results.BadRequest(new { error = "thumbnailWidth va thumbnailHeight phai trong khoang 16..2048." });
    }

    var file = await db.GetFileAsync(request.FileId.Trim(), ct);
    if (file is null)
    {
        return Results.NotFound(new { error = $"Khong tim thay tep '{request.FileId}'." });
    }

    var operation = OperationTypes.Normalize(request.Operation);
    var jobId = $"JOB-{Guid.NewGuid().ToString("N")[..10].ToUpperInvariant()}";
    var now = DateTimeOffset.UtcNow;

    var optionsJson = JsonSerializer.Serialize(new
    {
        targetFormat = request.TargetFormat,
        thumbnailWidth = request.ThumbnailWidth,
        thumbnailHeight = request.ThumbnailHeight,
        simulateTransientFailure = request.SimulateTransientFailure
    });

    var jobEntity = new JobEntity(
        JobId: jobId,
        FileId: file.FileId,
        OriginalFileName: file.OriginalFileName,
        Operation: operation,
        OptionsJson: optionsJson,
        Status: JobStatuses.Pending,
        Priority: request.Priority,
        WorkerName: null,
        AttemptCount: 0,
        ResultPath: null,
        ResultFileName: null,
        ResultContentType: null,
        ResultSizeBytes: null,
        ErrorMessage: null,
        CreatedAt: now,
        StartedAt: null,
        CompletedAt: null,
        UpdatedAt: now);

    // Bước 1: Lưu trạng thái ban đầu Pending vào Database
    await db.InsertJobAsync(jobEntity, ct);

    var queueMessage = new FileProcessingJobMessage(
        JobId: jobId,
        FileId: file.FileId,
        OriginalFileName: file.OriginalFileName,
        SourceStoragePath: file.StoragePath,
        ContentType: file.ContentType,
        Operation: operation,
        TargetFormat: request.TargetFormat,
        ThumbnailWidth: request.ThumbnailWidth,
        ThumbnailHeight: request.ThumbnailHeight,
        Priority: request.Priority,
        SimulateTransientFailure: request.SimulateTransientFailure,
        EnqueuedAt: now);

    // Bước 2: Đẩy thông điệp tự đủ vào RabbitMQ (Persistent = true)
    try
    {
        await publisher.PublishAsync(queueMessage, ct);
    }
    catch (BrokerUnreachableException ex)
    {
        await db.MarkJobFailedAsync(jobId, "File.Api", $"RabbitMQ khong kha dung: {ex.Message}", ct);
        return Results.Problem(
            title: "RabbitMQ Broker Unreachable",
            detail: $"Khong the day job {jobId} vao RabbitMQ: {ex.Message}",
            statusCode: StatusCodes.Status503ServiceUnavailable);
    }
    catch (Exception ex)
    {
        await db.MarkJobFailedAsync(jobId, "File.Api", $"Loi day job vao hang doi: {ex.Message}", ct);
        return Results.Problem(
            title: "Queue Publish Failed",
            detail: ex.Message,
            statusCode: StatusCodes.Status500InternalServerError);
    }

    var statusUrl = $"/jobs/{jobId}";
    var resultUrl = $"/files/{file.FileId}/result?jobId={jobId}";

    // Bước 3: Trả ngay HTTP 202 Accepted mà không chờ Worker xử lý xong
    return Results.Accepted(
        statusUrl,
        new JobAcceptedResponse(
            JobId: jobId,
            FileId: file.FileId,
            Operation: operation,
            Status: JobStatuses.Pending,
            Priority: request.Priority,
            StatusUrl: statusUrl,
            ResultUrl: resultUrl,
            CreatedAt: now));
});

// 3. GET /jobs/{id} - Tra cứu trạng thái chi tiết 1 job
app.MapGet("/jobs/{id}", async (string id, FileProcessingDatabase db, CancellationToken ct) =>
{
    var job = await db.GetJobAsync(id, ct);
    return job is null
        ? Results.NotFound(new { error = $"Khong tim thay job '{id}'." })
        : Results.Ok(ToJobDetailResponse(job));
});

// 4. GET /jobs - Tra cứu danh sách job (hỗ trợ lọc theo status, fileId, operation)
app.MapGet("/jobs", async (
    string? status,
    string? fileId,
    string? operation,
    FileProcessingDatabase db,
    CancellationToken ct) =>
{
    if (!string.IsNullOrWhiteSpace(status) && !JobStatuses.IsValid(status))
    {
        return Results.BadRequest(new
        {
            error = $"status khong hop le. Ho tro: {string.Join(", ", JobStatuses.All)}."
        });
    }

    if (!string.IsNullOrWhiteSpace(operation) && !OperationTypes.IsSupported(operation))
    {
        return Results.BadRequest(new
        {
            error = $"operation khong hop le. Ho tro: {string.Join(", ", OperationTypes.All)}."
        });
    }

    var jobs = await db.ListJobsAsync(status, fileId, operation, ct);
    return Results.Ok(jobs.Select(ToJobDetailResponse));
});

// 5. GET /files/{id}/result - Tải hoặc truy cập kết quả đã xử lý của tệp
app.MapGet("/files/{id}/result", async (
    string id,
    string? jobId,
    FileProcessingDatabase db,
    LocalFileStorage storage,
    CancellationToken ct) =>
{
    var file = await db.GetFileAsync(id, ct);
    if (file is null)
    {
        return Results.NotFound(new { error = $"Khong tim thay tep '{id}'." });
    }

    JobEntity? job;
    if (!string.IsNullOrWhiteSpace(jobId))
    {
        job = await db.GetJobAsync(jobId.Trim(), ct);
        if (job is null || !string.Equals(job.FileId, file.FileId, StringComparison.Ordinal))
        {
            return Results.NotFound(new { error = $"Khong tim thay job '{jobId}' thuoc tep '{id}'." });
        }
    }
    else
    {
        job = await db.GetLatestCompletedJobForFileAsync(file.FileId, ct)
              ?? await db.GetLatestJobForFileAsync(file.FileId, ct);
    }

    if (job is null)
    {
        return Results.NotFound(new { error = $"Tep '{id}' chua co job xu ly nao." });
    }

    if (string.Equals(job.Status, JobStatuses.Pending, StringComparison.OrdinalIgnoreCase) ||
        string.Equals(job.Status, JobStatuses.Processing, StringComparison.OrdinalIgnoreCase))
    {
        return Results.Conflict(new
        {
            error = "Job dang duoc xu ly, chua co ket qua.",
            jobId = job.JobId,
            fileId = job.FileId,
            status = job.Status,
            statusUrl = $"/jobs/{job.JobId}"
        });
    }

    if (string.Equals(job.Status, JobStatuses.Failed, StringComparison.OrdinalIgnoreCase))
    {
        return Results.UnprocessableEntity(new
        {
            error = "Job xu ly that bai, khong co tep ket qua.",
            jobId = job.JobId,
            fileId = job.FileId,
            status = job.Status,
            errorMessage = job.ErrorMessage
        });
    }

    if (string.IsNullOrWhiteSpace(job.ResultPath))
    {
        return Results.NotFound(new { error = $"Job '{job.JobId}' khong co duong dan ket qua." });
    }

    var fullPath = storage.ResolveFullPath(job.ResultPath);
    if (!System.IO.File.Exists(fullPath))
    {
        return Results.NotFound(new { error = $"Tep ket qua khong ton tai tren File Storage ({job.ResultPath})." });
    }

    var downloadName = string.IsNullOrWhiteSpace(job.ResultFileName)
        ? Path.GetFileName(fullPath)
        : job.ResultFileName;
    var downloadContentType = string.IsNullOrWhiteSpace(job.ResultContentType)
        ? "application/octet-stream"
        : job.ResultContentType;

    return Results.File(fullPath, downloadContentType, downloadName);
});

app.Run();

static FileRecordResponse ToFileResponse(FileEntity entity) => new(
    entity.FileId,
    entity.OriginalFileName,
    entity.ContentType,
    entity.SizeBytes,
    entity.Sha256,
    entity.StoragePath,
    entity.UploadedAt);

static JobDetailResponse ToJobDetailResponse(JobEntity job) => new(
    job.JobId,
    job.FileId,
    job.OriginalFileName,
    job.Operation,
    job.OptionsJson,
    job.Status,
    job.Priority,
    job.WorkerName,
    job.AttemptCount,
    job.ResultPath,
    job.ResultFileName,
    job.ResultContentType,
    job.ResultSizeBytes,
    job.ErrorMessage,
    $"/files/{job.FileId}/result?jobId={job.JobId}",
    job.CreatedAt,
    job.StartedAt,
    job.CompletedAt,
    job.UpdatedAt);

static string GuessContentType(string fileName) =>
    Path.GetExtension(fileName).ToLowerInvariant() switch
    {
        ".png" => "image/png",
        ".jpg" or ".jpeg" => "image/jpeg",
        ".webp" => "image/webp",
        ".gif" => "image/gif",
        ".bmp" => "image/bmp",
        ".txt" => "text/plain; charset=utf-8",
        ".md" => "text/markdown; charset=utf-8",
        ".csv" => "text/csv; charset=utf-8",
        ".json" => "application/json",
        ".html" or ".htm" => "text/html; charset=utf-8",
        ".zip" => "application/zip",
        ".pdf" => "application/pdf",
        _ => "application/octet-stream"
    };
