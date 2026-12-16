using System.Diagnostics;
using System.Text;
using Confluent.Kafka;
using OpenTelemetry;
using OpenTelemetry.Context.Propagation;

namespace DesafioKafkaAPI.Messaging
{
    // Tracing distribuído do Kafka feito à mão (Fase 7). O Confluent.Kafka não tem instrumentação OpenTelemetry
    // estável, e fazer na mão mostra o mecanismo: o producer grava o contexto do trace (header W3C "traceparent")
    // na mensagem, e o consumer lê esse header para continuar o MESMO trace, do outro lado do broker.
    public static class KafkaTracing
    {
        public const string SourceName = "DesafioKafkaAPI.Kafka";

        private static readonly ActivitySource Source = new(SourceName);
        private static readonly TextMapPropagator Propagator = Propagators.DefaultTextMapPropagator;

        public static Activity? StartProduce(string topic, string key, Headers headers)
        {
            var activity = Source.StartActivity($"{topic} publish", ActivityKind.Producer);
            activity?.SetTag("messaging.system", "kafka");
            activity?.SetTag("messaging.operation.type", "send");
            activity?.SetTag("messaging.destination.name", topic);
            activity?.SetTag("messaging.kafka.message.key", key);

            // Injeta o contexto da activity atual (ou do request HTTP, se não houver listener) nos headers.
            var context = activity?.Context ?? Activity.Current?.Context ?? default;
            Propagator.Inject(new PropagationContext(context, Baggage.Current), headers,
                static (carrier, name, value) =>
                {
                    carrier.Remove(name);
                    carrier.Add(name, Encoding.UTF8.GetBytes(value));
                });

            return activity;
        }

        public static Activity? StartConsume<TValue>(ConsumeResult<string, TValue> result, string groupId)
        {
            var parent = Propagator.Extract(default, result.Message.Headers,
                static (carrier, name) =>
                    carrier is not null && carrier.TryGetLastBytes(name, out var bytes)
                        ? [Encoding.UTF8.GetString(bytes)]
                        : []);
            Baggage.Current = parent.Baggage;

            var activity = Source.StartActivity($"{result.Topic} process", ActivityKind.Consumer, parent.ActivityContext);
            activity?.SetTag("messaging.system", "kafka");
            activity?.SetTag("messaging.operation.type", "process");
            activity?.SetTag("messaging.destination.name", result.Topic);
            activity?.SetTag("messaging.consumer.group.name", groupId);
            activity?.SetTag("messaging.destination.partition.id", result.Partition.Value.ToString());
            activity?.SetTag("messaging.kafka.offset", result.Offset.Value);
            activity?.SetTag("messaging.kafka.message.key", result.Message.Key);

            return activity;
        }
    }
}
