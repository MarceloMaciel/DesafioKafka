namespace DesafioKafkaAPI.Messaging
{
    // Genérico no tipo do valor (Fase 7): o valor é uma classe Avro gerada (ex.: OrderCreated), serializada
    // pelo AvroSerializer contra o Schema Registry. Registrado como open generic no Program.cs.
    public interface IKafkaProducer<TValue>
    {
        Task PublishAsync(
            string topic,
            string key,
            TValue value,
            IReadOnlyDictionary<string, string>? headers = null,
            CancellationToken cancellationToken = default);
    }
}
