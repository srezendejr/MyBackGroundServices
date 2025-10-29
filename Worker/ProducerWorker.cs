using Confluent.Kafka;
using MyBackGroundServices.Helper;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using static MyBackGroundServices.Helper.WorkerSettings;

namespace MyBackGroundServices.Worker
{
    public class ProducerWorker : BackgroundService
    {
        private readonly ILogger<ProducerWorker> _logger;
        private readonly IProducer<Null, string> _producer;
        private readonly ProducerSettings _producerSettings;
        private readonly KafkaSettings _settings;
        public ProducerWorker(ILogger<ProducerWorker> logger, KafkaSettings settings, WorkerSettings workerSettings) 
        {
            _logger = logger;
            _settings = settings;
            _producerSettings = workerSettings.Producer;
            var config = new ProducerConfig
            {
                BootstrapServers = _settings.BootstrapServers
            };

            _producer = new ProducerBuilder<Null, string>(config).Build();
            _logger.LogInformation("Producer Kafka inicializado. Servidor: {BootstrapServers}", _settings.BootstrapServers);
        }
        
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            int counter = 0;

            while (!stoppingToken.IsCancellationRequested)
            {
                var message = new { Id = counter++, Timestamp = DateTime.UtcNow };
                string json = JsonSerializer.Serialize(message);

                await _producer.ProduceAsync(_settings.Topic, new Message<Null, string> { Value = json }, stoppingToken);

                _logger.LogInformation("Mensagem enviada: {Json}", json);

                await Task.Delay(_producerSettings.IntervalMs, stoppingToken); // Envia a cada 2 segundos
            }
        }
        public override void Dispose()
        {
            _producer.Flush(TimeSpan.FromSeconds(5));
            _producer.Dispose();
            base.Dispose();
        }

    }
}
