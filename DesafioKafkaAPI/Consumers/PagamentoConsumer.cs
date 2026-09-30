using System.Text.Json;
using DesafioKafkaAPI.Contracts;
using DesafioKafkaAPI.Messaging;

namespace DesafioKafkaAPI.Consumers
{
    // Fase 4: simula autorização de pagamento. Ainda sem falha aleatória nem idempotência —
    // isso entra na Fase 5, junto com o laboratório de at-least-once vs exactly-once (§3.7/§3.8).
    public class PagamentoConsumer : KafkaConsumerBase
    {
        private readonly ILogger<PagamentoConsumer> _logger;

        public PagamentoConsumer(IConfiguration configuration, ILogger<PagamentoConsumer> logger)
            : base(configuration, logger)
        {
            _logger = logger;
        }

        protected override string Topic => KafkaTopics.OrderCreated;
        protected override string GroupId => KafkaConsumerGroups.Pagamento;

        protected override Task HandleMessageAsync(string key, string value, CancellationToken cancellationToken)
        {
            var order = JsonSerializer.Deserialize<OrderCreated>(value);

            _logger.LogInformation(
                "Pagamento autorizado (fake) — pedido {OrderId} do cliente {CustomerId} processado por {Consumer}",
                order?.OrderId, order?.CustomerId, nameof(PagamentoConsumer));

            return Task.CompletedTask;
        }
    }
}
