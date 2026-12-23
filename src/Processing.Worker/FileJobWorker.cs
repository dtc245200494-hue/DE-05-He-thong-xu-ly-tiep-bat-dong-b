using System.Text;
using System.Text.Json;
using FileProcessing.Contracts;
using FileProcessing.Data;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Processing.Worker;

public sealed class FileJobWorker(
    IConnection connection,
    FileProcessingDatabase database,
    FileProcessorEngine processorEngine,
    IConfiguration configuration,
    ILogger<FileJobWorker> logger) : BackgroundService
{
    private readonly string _workerName =
        Environment.GetEnvironmentVariable("WORKER_NAME")
        ?? configuration["Worker:Name"]
        ?? "W1";

    private readonly int _delaySeconds =
        int.TryParse(Environment.GetEnvironmentVariable("WORKER_DELAY_SECONDS"), out var envDelay)
            ? envDelay
            : configuration.GetValue("Worker:DelaySeconds", 2);

    private readonly ushort _prefetchCount = configuration.GetValue<ushort>("Worker:PrefetchCount", 1);
    private int _processedCount;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await database.InitializeAsync(stoppingToken);

        await using var channel = await connection.CreateChannelAsync(cancellationToken: stoppingToken);

        // Khai báo DLX + DLQ và hàng đợi chính đồng nhất tham số với File.Api (tránh lỗi 406 PRECONDITION_FAILED)
        await channel.ExchangeDeclareAsync(
            exchange: MessagingNames.DeadLetterExchange,
            type: ExchangeType.Direct,
            durable: true,
            autoDelete: false,
            arguments: null,
            cancellationToken: stoppingToken);

        await channel.QueueDeclareAsync(
            queue: MessagingNames.DeadLetterQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null,
            cancellationToken: stoppingToken);

        await channel.QueueBindAsync(
            queue: MessagingNames.DeadLetterQueue,
            exchange: MessagingNames.DeadLetterExchange,
            routingKey: MessagingNames.DeadLetterRoutingKey,
            arguments: null,
            cancellationToken: stoppingToken);

        await channel.QueueDeclareAsync(
            queue: MessagingNames.JobsQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: MessagingNames.GetJobsQueueArguments(),
            cancellationToken: stoppingToken);

        // Prefetch = 1 đặt NGAY sau QueueDeclare, TRƯỚC BasicConsume để chia tải công bằng giữa nhiều Worker
        await channel.BasicQosAsync(
            prefetchSize: 0,
            prefetchCount: _prefetchCount,
            global: false,
            cancellationToken: stoppingToken);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            var json = Encoding.UTF8.GetString(ea.Body.Span);
            FileProcessingJobMessage? job;
            try
            {
                job = JsonSerializer.Deserialize<FileProcessingJobMessage>(json);
            }
            catch (JsonException)
            {
                job = null;
            }

            // Tình huống tin hỏng / thiếu dữ liệu bắt buộc -> nack(requeue: false) đẩy sang DLQ, không kẹt Unacked
            if (job is null ||
                string.IsNullOrWhiteSpace(job.JobId) ||
                string.IsNullOrWhiteSpace(job.SourceStoragePath) ||
                string.IsNullOrWhiteSpace(job.Operation))
            {
                logger.LogWarning("[{Worker}] Thong diep hong -> nack (requeue=false -> DLQ): {Json}", _workerName, json);
                await channel.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: false);
                return;
            }

            try
            {
                // Kiểm tra tính lũy đẳng (idempotency): nếu job đã Completed trước đó thì ack ngay
                var existing = await database.GetJobAsync(job.JobId, stoppingToken);
                if (existing is not null && string.Equals(existing.Status, JobStatuses.Completed, StringComparison.OrdinalIgnoreCase))
                {
                    logger.LogInformation("[{Worker}] Job {JobId} da Completed truoc do -> bo qua & ack.", _workerName, job.JobId);
                    await channel.BasicAckAsync(ea.DeliveryTag, multiple: false);
                    return;
                }

                // Cập nhật trạng thái DB: Pending -> Processing
                await database.MarkJobProcessingAsync(job.JobId, _workerName, stoppingToken);

                var redeliveredTag = ea.Redelivered ? " (GIAO LAI)" : string.Empty;
                logger.LogInformation(
                    "[{Worker}] Nhan {JobId} (file={File}, op={Op}, priority={Priority}){Redelivered} -> dang xu ly...",
                    _workerName, job.JobId, job.OriginalFileName, job.Operation, job.Priority, redeliveredTag);

                // Mô phỏng lỗi tạm thời ở lần giao đầu (tinh tuý Tình huống 2 của Bài 6)
                if ((job.SimulateTransientFailure || job.OriginalFileName.Contains("tam-thoi", StringComparison.OrdinalIgnoreCase))
                    && !ea.Redelivered)
                {
                    logger.LogWarning(
                        "[{Worker}] Job {JobId} gap loi tam thoi o lan giao dau -> nack (requeue=true) de thu lai.",
                        _workerName, job.JobId);
                    await channel.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: true);
                    return;
                }

                if (_delaySeconds > 0)
                {
                    await Task.Delay(TimeSpan.FromSeconds(_delaySeconds), stoppingToken);
                }

                // Thực thi thao tác xử lý tệp thật và lưu vào File Storage
                var artifact = await processorEngine.ProcessAsync(job, stoppingToken);

                // Cập nhật trạng thái DB: Processing -> Completed kèm thông tin kết quả
                await database.MarkJobCompletedAsync(
                    job.JobId,
                    _workerName,
                    artifact.RelativePath,
                    artifact.FileName,
                    artifact.ContentType,
                    artifact.SizeBytes,
                    stoppingToken);

                var total = Interlocked.Increment(ref _processedCount);

                // Xử lý xong + lưu Storage + cập nhật DB thành công mới gọi BasicAckAsync!
                await channel.BasicAckAsync(ea.DeliveryTag, multiple: false);

                logger.LogInformation(
                    "[{Worker}] Hoan tat {JobId} -> {ResultFile} ({Size} B) -> ack. Tong da xu ly: {Total}",
                    _workerName, job.JobId, artifact.FileName, artifact.SizeBytes, total);
            }
            catch (Exception ex) when (ex is InvalidOperationException or FileNotFoundException or ArgumentException)
            {
                // Lỗi nghiệp vụ / định dạng không hợp lệ (lỗi vĩnh viễn) -> Failed + nack(requeue: false -> DLQ)
                logger.LogError(ex, "[{Worker}] Job {JobId} that bai vinh vien -> Failed & nack(requeue=false)", _workerName, job.JobId);
                await database.MarkJobFailedAsync(job.JobId, _workerName, ex.Message, CancellationToken.None);
                await channel.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                // Worker đang tắt giữa chừng -> không ack để RabbitMQ trả lại hàng đợi giao cho worker khác
                logger.LogWarning("[{Worker}] Dang dung giua luc xu ly {JobId} -> khong ack de broker giao lai.", _workerName, job.JobId);
            }
            catch (Exception ex)
            {
                if (!ea.Redelivered)
                {
                    logger.LogError(ex, "[{Worker}] Loi tam thoi khi xu ly {JobId} -> nack(requeue=true)", _workerName, job.JobId);
                    await channel.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: true);
                }
                else
                {
                    logger.LogError(ex, "[{Worker}] Job {JobId} van loi sau khi giao lai -> Failed & nack(requeue=false -> DLQ)", _workerName, job.JobId);
                    await database.MarkJobFailedAsync(job.JobId, _workerName, ex.Message, CancellationToken.None);
                    await channel.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: false);
                }
            }
        };

        await channel.BasicConsumeAsync(
            queue: MessagingNames.JobsQueue,
            autoAck: false,
            consumer: consumer,
            cancellationToken: stoppingToken);

        logger.LogInformation(
            "[{Worker}] Processing.Worker dang lang nghe '{Queue}' (prefetch={Prefetch}, delay={Delay}s, DLQ='{Dlq}')...",
            _workerName, MessagingNames.JobsQueue, _prefetchCount, _delaySeconds, MessagingNames.DeadLetterQueue);

        try
        {
            await Task.Delay(Timeout.Infinite, stoppingToken);
        }
        catch (OperationCanceledException)
        {
            logger.LogInformation("[{Worker}] Dung Processing.Worker. Tong job hoan tat: {Total}.", _workerName, _processedCount);
        }
    }
}
