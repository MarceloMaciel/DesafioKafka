using Confluent.SchemaRegistry;
using DesafioKafkaAPI.Contracts;
using DesafioKafkaAPI.Messaging;

namespace DesafioKafkaAPI.Consumers
{
    // Fase 3: primeiro consumer, o mais simples dos três — só "envia" (loga) uma notificação fake.
    // Foco em observabilidade: log estruturado com propriedades nomeadas, não string interpolada (§3.9).
    public class NotificacaoConsumer : KafkaConsumerBase<OrderCreated>
    {
        private readonly ILogger<NotificacaoConsumer> _logger;

        public NotificacaoConsumer(IConfiguration configuration, ISchemaRegistryClient schemaRegistry, ILogger<NotificacaoConsumer> logger)
            : base(configuration, schemaRegistry, logger)
        {
            _logger = logger;
        }

        protected override string Topic => KafkaTopics.OrderCreated;
        protected override string GroupId => KafkaConsumerGroups.Notificacao;

        protected override Task HandleMessageAsync(string key, OrderCreated order, CancellationToken cancellationToken)
        {
            _logger.LogInformation(
                "E-mail enviado (fake) — pedido {OrderId} do cliente {CustomerId} processado por {Consumer}",
                order.OrderId, order.CustomerId, nameof(NotificacaoConsumer));

            return Task.CompletedTask;
        }
    }
}
