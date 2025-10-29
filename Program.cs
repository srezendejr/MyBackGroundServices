using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using MyBackGroundServices.Helper;
using MyBackGroundServices.Worker;

Host.CreateDefaultBuilder(args)
    .ConfigureServices((context, services) =>
    {
        var configuration = context.Configuration;

        services.AddSingleton(configuration.GetSection("Kafka").Get<KafkaSettings>());
        services.AddSingleton(configuration.GetSection("Workers").Get<WorkerSettings>());

        services.AddHostedService<ProducerWorker>();
        services.AddHostedService<ConsumerWorker>();
    })
    .Build()
    .Run();
