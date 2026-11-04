namespace DesafioKafkaAPI.Messaging
{
    public interface IKafkaProducer
    {
        Task PublishAsync(
            string topic,
            string key,
            string value,
            IReadOnlyDictionary<string, string>? headers = null,
            CancellationToken cancellationToken = default);
    }
}
