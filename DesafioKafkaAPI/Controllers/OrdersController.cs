using DesafioKafkaAPI.Contracts;
using DesafioKafkaAPI.Messaging;
using DesafioKafkaAPI.Orders;
using Microsoft.AspNetCore.Mvc;

namespace DesafioKafkaAPI.Controllers
{
    [ApiController]
    [Route("orders")]
    public class OrdersController : ControllerBase
    {
        private readonly IOrderRepository _orderRepository;
        private readonly IKafkaProducer<OrderCreated> _kafkaProducer;
        private readonly ILogger<OrdersController> _logger;

        public OrdersController(IOrderRepository orderRepository, IKafkaProducer<OrderCreated> kafkaProducer, ILogger<OrdersController> logger)
        {
            _orderRepository = orderRepository;
            _kafkaProducer = kafkaProducer;
            _logger = logger;
        }

        [HttpPost]
        public async Task<IActionResult> Post([FromBody] CreateOrderRequest request, CancellationToken cancellationToken)
        {
            var order = new Order(Guid.NewGuid(), request.CustomerId, DateTime.UtcNow, request.Items);

            // Mesmo OrderId que os consumers usam no scope deles: une a jornada inteira num filtro só no Seq.
            using var orderScope = _logger.BeginScope(new Dictionary<string, object> { ["OrderId"] = order.OrderId });

            await _orderRepository.AddAsync(order, cancellationToken);

            _logger.LogInformation(
                "Pedido {OrderId} do cliente {CustomerId} criado com {ItemCount} item(ns)",
                order.OrderId, order.CustomerId, order.Items.Count);

            // Evento em Avro (classe gerada de Contracts/Avro/OrderCreated.avsc): o contrato fica registrado
            // no Schema Registry e o consumer não depende de "adivinhar" o formato do JSON.
            var orderCreated = new OrderCreated
            {
                OrderId = order.OrderId,
                CustomerId = order.CustomerId,
                CreatedAt = order.CreatedAt,
                Items = order.Items
                    .Select(item => new OrderCreatedItem { ProductId = item.ProductId, Quantity = item.Quantity })
                    .ToList()
            };

            // Chave = OrderId (§3.4): garante que mensagens do mesmo pedido caiam sempre na mesma partição.
            await _kafkaProducer.PublishAsync(KafkaTopics.OrderCreated, order.OrderId.ToString(), orderCreated, cancellationToken: cancellationToken);

            return Accepted(new { orderId = order.OrderId });
        }

        // Conveniência para validar a persistência da Fase 1 (não está no brief, mas ajuda a conferir o .db).
        [HttpGet("{orderId:guid}")]
        public async Task<IActionResult> GetById(Guid orderId, CancellationToken cancellationToken)
        {
            var order = await _orderRepository.GetByIdAsync(orderId, cancellationToken);

            return order is null ? NotFound() : Ok(order);
        }
    }
}
