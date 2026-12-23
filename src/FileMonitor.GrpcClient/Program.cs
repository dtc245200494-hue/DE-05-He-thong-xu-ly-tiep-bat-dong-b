using FileProcessing.Grpc;
using Grpc.Core;
using Grpc.Net.Client;

var serverUrl = Environment.GetEnvironmentVariable("GRPC_SERVER_URL") ?? "http://localhost:5205";
var mode = args.Length > 0 ? args[0].ToLowerInvariant() : "demo";

using var channel = GrpcChannel.ForAddress(serverUrl);
var client = new FileMonitor.FileMonitorClient(channel);

Console.WriteLine($"Ket noi gRPC FileMonitor tai {serverUrl}...");

if (mode == "watch" && args.Length >= 2)
{
    var jobId = args[1];
    Console.WriteLine($"\n[Server Streaming] Dang theo doi tien do job {jobId} (deadline 60s)...");
    using var call = client.WatchJobProgress(
        new JobStatusRequest { JobId = jobId },
        deadline: DateTime.UtcNow.AddSeconds(60));

    try
    {
        await foreach (var ev in call.ResponseStream.ReadAllAsync())
        {
            Console.WriteLine($"  Buoc {ev.Step}: [{ev.Status}] (worker={ev.WorkerName}) {ev.Message} @ {ev.Timestamp}");
        }
    }
    catch (RpcException ex)
    {
        Console.WriteLine($"Loi RPC: {ex.StatusCode} - {ex.Status.Detail}");
    }
    return;
}

if (mode == "status" && args.Length >= 2)
{
    var jobId = args[1];
    try
    {
        var reply = await client.GetJobStatusAsync(
            new JobStatusRequest { JobId = jobId },
            deadline: DateTime.UtcNow.AddSeconds(5));
        Console.WriteLine($"Job {reply.JobId}: file={reply.OriginalFileName}, op={reply.Operation}, status={reply.Status}, worker={reply.WorkerName}, result={reply.ResultFileName} ({reply.ResultSizeBytes} B)");
    }
    catch (RpcException ex)
    {
        Console.WriteLine($"Loi RPC: {ex.StatusCode} - {ex.Status.Detail}");
    }
    return;
}

// Che do 'demo': Kiem thu Unary + 3 co che chong treo (tinh tuy Bai 5)
var summary = await client.GetSystemSummaryAsync(
    new SummaryRequest(),
    deadline: DateTime.UtcNow.AddSeconds(5));
Console.WriteLine($"[Unary GetSystemSummary] Files={summary.TotalFiles}, Pending={summary.PendingJobs}, Processing={summary.ProcessingJobs}, Completed={summary.CompletedJobs}, Failed={summary.FailedJobs}");

Console.WriteLine("\n--- Kiem thu 3 co che chong treo gRPC (tu Bai 5) ---");

// 1. Bat ma loi tu Server (NotFound & InvalidArgument)
try
{
    await client.GetJobStatusAsync(new JobStatusRequest { JobId = "JOB-KHONG-TON-TAI" });
}
catch (RpcException ex)
{
    Console.WriteLine($"1. [Ma loi RPC] {ex.StatusCode} - {ex.Status.Detail}");
}

// 2. Deadline qua han -> DeadlineExceeded
try
{
    await client.GetSystemSummaryAsync(
        new SummaryRequest(),
        deadline: DateTime.UtcNow.AddMilliseconds(-1));
}
catch (RpcException ex) when (ex.StatusCode == StatusCode.DeadlineExceeded)
{
    Console.WriteLine($"2. [Deadline] {ex.StatusCode}");
}

// 3. Huy yeu cau bang CancellationToken -> Cancelled
using var cts = new CancellationTokenSource();
cts.Cancel();
try
{
    await client.GetSystemSummaryAsync(
        new SummaryRequest(),
        cancellationToken: cts.Token);
}
catch (RpcException ex) when (ex.StatusCode == StatusCode.Cancelled)
{
    Console.WriteLine($"3. [CancellationToken] {ex.StatusCode}");
}
