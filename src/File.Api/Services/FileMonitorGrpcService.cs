using FileProcessing.Contracts;
using FileProcessing.Data;
using FileProcessing.Grpc;
using Grpc.Core;

namespace File.Api.Services;

public sealed class FileMonitorGrpcService(
    FileProcessingDatabase database,
    ILogger<FileMonitorGrpcService> logger) : FileMonitor.FileMonitorBase
{
    public override async Task<JobStatusReply> GetJobStatus(JobStatusRequest request, ServerCallContext context)
    {
        if (string.IsNullOrWhiteSpace(request.JobId))
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "job_id khong duoc de trong."));
        }

        var job = await database.GetJobAsync(request.JobId.Trim(), context.CancellationToken);
        if (job is null)
        {
            throw new RpcException(new Status(StatusCode.NotFound, $"Khong tim thay job '{request.JobId}'."));
        }

        return ToReply(job);
    }

    public override async Task WatchJobProgress(
        JobStatusRequest request,
        IServerStreamWriter<JobProgressEvent> responseStream,
        ServerCallContext context)
    {
        if (string.IsNullOrWhiteSpace(request.JobId))
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "job_id khong duoc de trong."));
        }

        var jobId = request.JobId.Trim();
        var initial = await database.GetJobAsync(jobId, context.CancellationToken);
        if (initial is null)
        {
            throw new RpcException(new Status(StatusCode.NotFound, $"Khong tim thay job '{jobId}'."));
        }

        logger.LogInformation("gRPC client bat dau theo doi tien do job {JobId}", jobId);

        var step = 0;
        string? lastFingerprint = null;

        while (!context.CancellationToken.IsCancellationRequested)
        {
            var job = await database.GetJobAsync(jobId, context.CancellationToken);
            if (job is null)
            {
                throw new RpcException(new Status(StatusCode.NotFound, $"Job '{jobId}' khong con ton tai."));
            }

            var fingerprint = $"{job.Status}|{job.WorkerName}|{job.AttemptCount}|{job.UpdatedAt:O}";
            if (!string.Equals(fingerprint, lastFingerprint, StringComparison.Ordinal))
            {
                step++;
                lastFingerprint = fingerprint;

                var message = job.Status switch
                {
                    JobStatuses.Pending => "Job dang cho trong hang doi RabbitMQ.",
                    JobStatuses.Processing => $"Worker {job.WorkerName ?? "?"} dang xu ly tep (lan thu #{job.AttemptCount}).",
                    JobStatuses.Completed => $"Hoan tat: {job.ResultFileName} ({job.ResultSizeBytes ?? 0} bytes).",
                    JobStatuses.Failed => $"That bai: {job.ErrorMessage ?? "Loi khong xac dinh"}",
                    _ => job.Status
                };

                await responseStream.WriteAsync(new JobProgressEvent
                {
                    Step = step,
                    JobId = job.JobId,
                    Status = job.Status,
                    WorkerName = job.WorkerName ?? string.Empty,
                    Message = message,
                    Timestamp = DateTimeOffset.UtcNow.ToString("O")
                }, context.CancellationToken);
            }

            if (JobStatuses.IsTerminal(job.Status))
            {
                break;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(300), context.CancellationToken);
        }
    }

    public override async Task<SummaryReply> GetSystemSummary(SummaryRequest request, ServerCallContext context)
    {
        var summary = await database.GetSummaryAsync(context.CancellationToken);
        return new SummaryReply
        {
            TotalFiles = summary.TotalFiles,
            PendingJobs = summary.PendingJobs,
            ProcessingJobs = summary.ProcessingJobs,
            CompletedJobs = summary.CompletedJobs,
            FailedJobs = summary.FailedJobs
        };
    }

    private static JobStatusReply ToReply(JobEntity job) => new()
    {
        JobId = job.JobId,
        FileId = job.FileId,
        OriginalFileName = job.OriginalFileName,
        Operation = job.Operation,
        Status = job.Status,
        Priority = job.Priority,
        WorkerName = job.WorkerName ?? string.Empty,
        AttemptCount = job.AttemptCount,
        ResultFileName = job.ResultFileName ?? string.Empty,
        ResultSizeBytes = job.ResultSizeBytes ?? 0,
        ErrorMessage = job.ErrorMessage ?? string.Empty,
        UpdatedAt = job.UpdatedAt.ToString("O")
    };
}
