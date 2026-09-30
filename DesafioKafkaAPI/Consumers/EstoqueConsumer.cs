using System.Text.Json;
using DesafioKafkaAPI.Contracts;
using DesafioKafkaAPI.Messaging;

namespace DesafioKafkaAPI.Consumers
{
    // Fase 4: simula reserva de estoque. Ainda sem retry/DLQ — isso entra na Fase 5 (§3.6).
    public class EstoqueConsumer : KafkaConsumerBase
    {
        private readonly ILogger<EstoqueConsumer> _logger;

        public EstoqueConsumer(IConfiguration configuration, ILogger<EstoqueConsumer> logger)
            : base(configuration, logger)
        {
            _logger = logger;
        }

        protected override string Topic => KafkaTopics.OrderCreated;
        protected override string GroupId => KafkaConsumerGroups.Estoque;

        protected override Task HandleMessageAsync(string key, string value, CancellationToken cancellationToken)
        {
            var order = JsonSerializer.Deserialize<OrderCreated>(value);

            _logger.LogInformation(
                "Estoque reservado (fake) — pedido {OrderId} do cliente {CustomerId} processado por {Consumer}",
                order?.OrderId, order?.CustomerId, nameof(EstoqueConsumer));

            return Task.CompletedTask;
        }
    }
}
