using Confluent.SchemaRegistry;
using DesafioKafkaAPI.Contracts;
using DesafioKafkaAPI.Messaging;

namespace DesafioKafkaAPI.Consumers
{
    // Simula reserva de estoque, com retry em processo + DLQ (§3.6).
    // Retry em processo = rápido, na mesma instância. Esgotadas as tentativas, a mensagem vai pra
    // order-created.DLQ e o offset é commitado (o handler retorna normalmente) para não travar a partição.
    public class EstoqueConsumer : KafkaConsumerBase<OrderCreated>
    {
        // Produto "amaldiçoado": reserva SEMPRE estoura — é o gatilho para ver retry + DLQ funcionando.
        public const string ProdutoAmaldicoado = "SKU-CURSED";

        private const int MaxAttempts = 3;
        private static readonly TimeSpan RetryDelay = TimeSpan.FromMilliseconds(500);

        private readonly ILogger<EstoqueConsumer> _logger;
        private readonly IKafkaProducer<OrderCreated> _producer;

        public EstoqueConsumer(
            IConfiguration configuration,
            ISchemaRegistryClient schemaRegistry,
            ILogger<EstoqueConsumer> logger,
            IKafkaProducer<OrderCreated> producer)
            : base(configuration, schemaRegistry, logger)
        {
            _logger = logger;
            _producer = producer;
        }

        protected override string Topic => KafkaTopics.OrderCreated;
        protected override string GroupId => KafkaConsumerGroups.Estoque;

        protected override async Task HandleMessageAsync(string key, OrderCreated order, CancellationToken cancellationToken)
        {

            Exception? lastError = null;

            for (var attempt = 1; attempt <= MaxAttempts; attempt++)
            {
                try
                {
                    ReserveStock(order);

                    _logger.LogInformation(
                        "Estoque reservado (fake) — pedido {OrderId} do cliente {CustomerId} processado por {Consumer} na tentativa {Attempt}",
                        order.OrderId, order.CustomerId, nameof(EstoqueConsumer), attempt);
                    return;
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    lastError = ex;
                    _logger.LogWarning(ex,
                        "Falha ao reservar estoque do pedido {OrderId} (tentativa {Attempt}/{MaxAttempts})",
                        order.OrderId, attempt, MaxAttempts);

                    if (attempt < MaxAttempts)
                    {
                        await Task.Delay(RetryDelay, cancellationToken);
                    }
                }
            }

            await SendToDeadLetterQueueAsync(key, order, lastError!, cancellationToken);
        }

        private static void ReserveStock(OrderCreated order)
        {
            if (order.Items.Any(item => item.ProductId == ProdutoAmaldicoado))
            {
                throw new InvalidOperationException($"Estoque indisponível para o produto {ProdutoAmaldicoado}");
            }
        }

        private async Task SendToDeadLetterQueueAsync(
            string key, OrderCreated order, Exception error, CancellationToken cancellationToken)
        {
            var headers = new Dictionary<string, string>
            {
                ["x-error-reason"] = error.Message,
                ["x-error-type"] = error.GetType().Name,
                ["x-attempts"] = MaxAttempts.ToString(),
                ["x-original-topic"] = Topic,
                ["x-failed-consumer"] = GroupId
            };

            // Mesma chave e mesmo evento da mensagem original (em Avro, subject order-created.DLQ-value);
            // o motivo da falha vai nos headers.
            await _producer.PublishAsync(KafkaTopics.OrderCreatedDlq, key, order, headers, cancellationToken);

            _logger.LogError(
                "Pedido {OrderId} enviado para a DLQ {Dlq} após {MaxAttempts} tentativas: {Reason}",
                order.OrderId, KafkaTopics.OrderCreatedDlq, MaxAttempts, error.Message);
        }
    }
}
