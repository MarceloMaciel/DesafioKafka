namespace DesafioKafkaAPI.Data
{
    // Registro durável dos pedidos já processados pelo Pagamento. Como vive no .db, sobrevive a restart —
    // é isso que faz a dedupe funcionar mesmo quando a queda acontece entre processar e commitar o offset.
    public interface IProcessedOrderStore
    {
        Task<bool> ExistsAsync(Guid orderId);

        Task MarkProcessedAsync(Guid orderId);
    }
}
