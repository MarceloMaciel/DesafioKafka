using System.Text.Json;
using DesafioKafkaAPI.Contracts;
using DesafioKafkaAPI.Data;
using DesafioKafkaAPI.Messaging;

namespace DesafioKafkaAPI.Consumers
{
    // Simula autorização de pagamento: ~20% de falha aleatória + idempotência por OrderId (§3.7/§3.8).
    // Laboratório de at-least-once vs exactly-once: o Kafka entrega ao menos uma vez; o store garante efeito único.
    public class PagamentoConsumer : KafkaConsumerBase
    {
        private const double FailureRate = 0.2;

        private readonly ILogger<PagamentoConsumer> _logger;
        private readonly IProcessedOrderStore _processedOrderStore;

        public PagamentoConsumer(
            IConfiguration configuration,
            ILogger<PagamentoConsumer> logger,
            IProcessedOrderStore processedOrderStore)
            : base(configuration, logger)
        {
            _logger = logger;
            _processedOrderStore = processedOrderStore;
        }

        protected override string Topic => KafkaTopics.OrderCreated;
        protected override string GroupId => KafkaConsumerGroups.Pagamento;

        protected override async Task HandleMessageAsync(string key, string value, CancellationToken cancellationToken)
        {
            var order = JsonSerializer.Deserialize<OrderCreated>(value);
            if (order is null)
            {
                return;
            }

            // 1) Idempotência: já aplicamos o efeito deste pedido? Então só ignora (e o offset é commitado).
            if (await _processedOrderStore.ExistsAsync(order.OrderId))
            {
                _logger.LogWarning(
                    "Duplicata ignorada — pedido {OrderId} já tinha sido processado por {Consumer}",
                    order.OrderId, nameof(PagamentoConsumer));
                return;
            }

            // 2) Falha aleatória: a exceção sobe, a base NÃO commita e reentrega a mesma mensagem.
            if (Random.Shared.NextDouble() < FailureRate)
            {
                throw new InvalidOperationException("Pagamento recusado pela operadora (falha simulada)");
            }

            _logger.LogInformation(
                "Pagamento autorizado (fake) — pedido {OrderId} do cliente {CustomerId} processado por {Consumer}",
                order.OrderId, order.CustomerId, nameof(PagamentoConsumer));

            // 3) Só depois de efetivar, registra. Se o app cair entre este ponto e o commit do offset, a mensagem
            //    volta no próximo boot e cai no passo 1 como duplicata — exatamente o "exactly-once efetivo".
            await _processedOrderStore.MarkProcessedAsync(order.OrderId);
        }
    }
}
