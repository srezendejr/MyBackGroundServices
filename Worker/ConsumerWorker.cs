using Confluent.Kafka;
using MyBackGroundServices.Helper;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime;
using System.Text;
using System.Threading.Tasks;
using static MyBackGroundServices.Helper.WorkerSettings;

namespace MyBackGroundServices.Worker
{
    public class ConsumerWorker : BackgroundService
    {
        private readonly ILogger<ConsumerWorker> _logger;
        private readonly IConsumer<Null, string> _consumer;
        private readonly KafkaSettings _settings;
        private readonly ConsumerSettings _consumerSettings;

        public ConsumerWorker(ILogger<ConsumerWorker> logger, KafkaSettings settings, WorkerSettings workerSettings)
        {
            _logger = logger;
            _settings = settings;
            _consumerSettings = workerSettings.Consumer;
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            var config = new ConsumerConfig
            {
                BootstrapServers = _settings.BootstrapServers,
                GroupId = _settings.GroupId,
                AutoOffsetReset = AutoOffsetReset.Earliest,
                EnableAutoCommit = true
            };

            using var consumer = new ConsumerBuilder<Ignore, string>(config).Build();

            consumer.Subscribe(_settings.Topic);
            _logger.LogInformation("ConsumerWorker iniciado. Polling: {Interval} ms", _consumerSettings.PollingIntervalMs);

            await Task.Yield();

            try
            {
                while (!stoppingToken.IsCancellationRequested)
                {
                    try
                    {
                        var result = consumer.Consume(TimeSpan.FromMilliseconds(_consumerSettings.PollingIntervalMs));

                        if (result != null)
                        {
                            _logger.LogInformation(
                                "Mensagem consumida | Partição: {Partition} | Offset: {Offset} | Valor: {Value}",
                                result.Partition.Value, result.Offset.Value, result.Message.Value
                            );
                        }
                    }
                    catch (ConsumeException ex)
                    {
                        _logger.LogError(ex, "Erro ao consumir mensagem: {Reason}", ex.Error.Reason);
                    }
                }
            }
            finally
            {
                consumer.Close();
            }
        }
    }
}
