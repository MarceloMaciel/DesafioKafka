using Dapper;

namespace DesafioKafkaAPI.Data
{
    public class ProcessedOrderStore : IProcessedOrderStore
    {
        private readonly IDbConnectionFactory _connectionFactory;

        public ProcessedOrderStore(IDbConnectionFactory connectionFactory)
        {
            _connectionFactory = connectionFactory;
        }

        public async Task<bool> ExistsAsync(Guid orderId)
        {
            using var connection = _connectionFactory.CreateOpenConnection();

            const string sql = "SELECT COUNT(1) FROM ProcessedOrders WHERE OrderId = @OrderId;";

            return await connection.ExecuteScalarAsync<int>(sql, new { OrderId = orderId.ToString() }) > 0;
        }

        public async Task MarkProcessedAsync(Guid orderId)
        {
            using var connection = _connectionFactory.CreateOpenConnection();

            const string sql = """
                INSERT OR IGNORE INTO ProcessedOrders (OrderId, ProcessedAt)
                VALUES (@OrderId, @ProcessedAt);
                """;

            await connection.ExecuteAsync(sql, new
            {
                OrderId = orderId.ToString(),
                ProcessedAt = DateTime.UtcNow.ToString("O")
            });
        }
    }
}
