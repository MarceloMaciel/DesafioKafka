using System.Diagnostics;
using Confluent.Kafka;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;

namespace DesafioKafkaAPI.Messaging
{
    // Evolução do KafkaProducer do KafkaEstudoInicial: <Null,string> virou <string,string> na Fase 2
    // e, na Fase 7, <string, TValue> com o valor em Avro (Schema Registry) — ver brief §3.3 e §3.12.
    public class KafkaProducer<TValue> : IKafkaProducer<TValue>, IDisposable
    {
        private readonly IProducer<string, TValue> _producer;
        private readonly ILogger<KafkaProducer<TValue>> _logger;

        public KafkaProducer(IConfiguration configuration, ISchemaRegistryClient schemaRegistry, ILogger<KafkaProducer<TValue>> logger)
        {
            _logger = logger;

            var config = new ProducerConfig
            {
                BootstrapServers = configuration["Kafka:BootstrapServers"] ?? "localhost:9092",
                Acks = Acks.All,
                EnableIdempotence = true,
                MessageSendMaxRetries = 3,
                RetryBackoffMs = 100,
                // Default é 5 min (300000ms) — bom demais pra estudo: sem broker, POST /orders ficaria
                // pendurado por minutos. 10s já dá pra ver o retry acontecer sem travar o teste manual.
                MessageTimeoutMs = 10000
            };

            // O AvroSerializer registra o schema no Schema Registry na primeira publicação (subject
            // "<tópico>-value") e prefixa cada mensagem com o id do schema: o valor no tópico fica binário e
            // pequeno, e o consumer descobre o schema pelo id. Sem Schema Registry no ar, publicar falha.
            _producer = new ProducerBuilder<string, TValue>(config)
                .SetValueSerializer(new AvroSerializer<TValue>(schemaRegistry))
                .Build();
        }

        public async Task PublishAsync(
            string topic,
            string key,
            TValue value,
            IReadOnlyDictionary<string, string>? headers = null,
            CancellationToken cancellationToken = default)
        {
            var message = new Message<string, TValue> { Key = key, Value = value, Headers = new Headers() };

            if (headers is not null)
            {
                foreach (var (headerKey, headerValue) in headers)
                {
                    message.Headers.Add(headerKey, System.Text.Encoding.UTF8.GetBytes(headerValue));
                }
            }

            using var activity = KafkaTracing.StartProduce(topic, key, message.Headers);

            try
            {
                var result = await _producer.ProduceAsync(topic, message, cancellationToken);

                activity?.SetTag("messaging.destination.partition.id", result.Partition.Value.ToString());
                activity?.SetTag("messaging.kafka.offset", result.Offset.Value);

                _logger.LogInformation(
                    "Mensagem publicada em {Topic} partição {Partition} offset {Offset} chave {Key}",
                    result.Topic, result.Partition.Value, result.Offset.Value, key);
            }
            catch (Exception ex)
            {
                activity?.SetStatus(ActivityStatusCode.Error, ex.Message);
                throw;
            }
        }

        public void Dispose()
        {
            // Garante que mensagens em voo sejam entregues antes de derrubar o producer.
            _producer.Flush(TimeSpan.FromSeconds(10));
            _producer.Dispose();
        }
    }
}
