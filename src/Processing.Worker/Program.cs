using FileProcessing.Data;
using Processing.Worker;
using RabbitMQ.Client;

var builder = Host.CreateApplicationBuilder(args);

var storageOptions = new StorageOptions(
    builder.Configuration["Storage:RootPath"],
    builder.Configuration["Database:Path"]);

builder.Services.AddSingleton(storageOptions);
builder.Services.AddSingleton<FileProcessingDatabase>();
builder.Services.AddSingleton<LocalFileStorage>();
builder.Services.AddSingleton<FileProcessorEngine>();

builder.Services.AddSingleton<IConnection>(_ =>
{
    var hostName =
        Environment.GetEnvironmentVariable("RabbitMQ__HostName")
        ?? Environment.GetEnvironmentVariable("RabbitMq__HostName")
        ?? builder.Configuration["RabbitMQ:HostName"]
        ?? "localhost";
    var port = builder.Configuration.GetValue("RabbitMQ:Port", 5672);
    var userName = builder.Configuration["RabbitMQ:UserName"] ?? "guest";
    var password = builder.Configuration["RabbitMQ:Password"] ?? "guest";
    var workerName =
        Environment.GetEnvironmentVariable("WORKER_NAME")
        ?? builder.Configuration["Worker:Name"]
        ?? "W1";

    var factory = new ConnectionFactory
    {
        HostName = hostName,
        Port = port,
        UserName = userName,
        Password = password,
        AutomaticRecoveryEnabled = true,
        NetworkRecoveryInterval = TimeSpan.FromSeconds(10)
    };

    return factory.CreateConnectionAsync($"Processing.Worker-{workerName}").GetAwaiter().GetResult();
});

builder.Services.AddHostedService<FileJobWorker>();

var host = builder.Build();
host.Run();
