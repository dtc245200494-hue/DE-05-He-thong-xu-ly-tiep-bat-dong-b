namespace FileProcessing.Contracts;

public static class MessagingNames
{
    public const string JobsQueue = "fileprocessing.jobs";
    public const string DeadLetterExchange = "fileprocessing.dlx";
    public const string DeadLetterQueue = "fileprocessing.jobs.dlq";
    public const string DeadLetterRoutingKey = "fileprocessing.jobs.dead";

    public static Dictionary<string, object?> GetJobsQueueArguments() => new()
    {
        ["x-dead-letter-exchange"] = DeadLetterExchange,
        ["x-dead-letter-routing-key"] = DeadLetterRoutingKey
    };
}
