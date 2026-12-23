using System.Text;
using System.Text.Json;
using FileProcessing.Contracts;
using RabbitMQ.Client;

namespace File.Api.Services;

public sealed class RabbitMqJobPublisher(IConfiguration configuration, ILogger<RabbitMqJobPublisher> logger)
{
    private readonly string _hostName =
        configuration["RabbitMQ:HostName"]
        ?? configuration["RabbitMq:HostName"]
        ?? "localhost";

    private readonly int _port = configuration.GetValue("RabbitMQ:Port", 5672);
    private readonly string _userName = configuration["RabbitMQ:UserName"] ?? "guest";
    private readonly string _password = configuration["RabbitMQ:Password"] ?? "guest";

    public async Task PublishAsync(FileProcessingJobMessage message, CancellationToken ct = default)
    {
        var factory = new ConnectionFactory
        {
            HostName = _hostName,
            Port = _port,
            UserName = _userName,
            Password = _password
        };

        await using var connection = await factory.CreateConnectionAsync("File.Api", ct);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: ct);

        await DeclareTopologyAsync(channel, ct);

        var payload = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(message));
        var props = new BasicProperties
        {
            ContentType = "application/json",
            MessageId = message.JobId,
            Persistent = true,
            Priority = (byte)Math.Clamp(message.Priority, 1, 3),
            Timestamp = new AmqpTimestamp(message.EnqueuedAt.ToUnixTimeSeconds())
        };

        await channel.BasicPublishAsync(
            exchange: string.Empty,
            routingKey: MessagingNames.JobsQueue,
            mandatory: false,
            basicProperties: props,
            body: payload,
            cancellationToken: ct);

        logger.LogInformation(
            "Da day job {JobId} (file={FileId}, op={Operation}, priority={Priority}) vao hang doi {Queue}",
            message.JobId, message.FileId, message.Operation, message.Priority, MessagingNames.JobsQueue);
    }

    public static async Task DeclareTopologyAsync(IChannel channel, CancellationToken ct = default)
    {
        await channel.ExchangeDeclareAsync(
            exchange: MessagingNames.DeadLetterExchange,
            type: ExchangeType.Direct,
            durable: true,
            autoDelete: false,
            arguments: null,
            cancellationToken: ct);

        await channel.QueueDeclareAsync(
            queue: MessagingNames.DeadLetterQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null,
            cancellationToken: ct);

        await channel.QueueBindAsync(
            queue: MessagingNames.DeadLetterQueue,
            exchange: MessagingNames.DeadLetterExchange,
            routingKey: MessagingNames.DeadLetterRoutingKey,
            arguments: null,
            cancellationToken: ct);

        await channel.QueueDeclareAsync(
            queue: MessagingNames.JobsQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: MessagingNames.GetJobsQueueArguments(),
            cancellationToken: ct);
    }
}
