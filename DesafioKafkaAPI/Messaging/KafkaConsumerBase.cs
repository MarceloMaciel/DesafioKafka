using System.Diagnostics;
using Confluent.Kafka;
using Confluent.Kafka.SyncOverAsync;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;

namespace DesafioKafkaAPI.Messaging
{
    // Base reutilizável dos consumers — evolução do loop Subscribe/Consume(token)/Close() do
    // KafkaConsumer original (KafkaEstudoInicial), agora como BackgroundService (§3.5).
    // Cada consumer concreto só implementa "o que fazer com o evento" (HandleMessageAsync).
    // Fase 7: genérico no tipo do valor (Avro via Schema Registry) e com tracing distribuído.
    public abstract class KafkaConsumerBase<TValue> : BackgroundService where TValue : class
    {
        private readonly IConfiguration _configuration;
        private readonly ISchemaRegistryClient _schemaRegistry;
        private readonly ILogger _logger;

        protected KafkaConsumerBase(IConfiguration configuration, ISchemaRegistryClient schemaRegistry, ILogger logger)
        {
            _configuration = configuration;
            _schemaRegistry = schemaRegistry;
            _logger = logger;
        }

        protected abstract string Topic { get; }
        protected abstract string GroupId { get; }

        // Pausa antes de reentregar uma mensagem cujo handler lançou exceção.
        private static readonly TimeSpan RedeliveryDelay = TimeSpan.FromSeconds(1);

        // Se retornar normalmente, a mensagem é commitada; se lançar, é reentregue (ver ConsumeLoopAsync).
        protected abstract Task HandleMessageAsync(string key, TValue value, CancellationToken cancellationToken);

        protected override Task ExecuteAsync(CancellationToken stoppingToken)
        {
            // Consume() do Confluent.Kafka é bloqueante (sem API assíncrona nativa) — roda numa thread dedicada.
            return Task.Run(() => ConsumeLoopAsync(stoppingToken), stoppingToken);
        }

        private async Task ConsumeLoopAsync(CancellationToken stoppingToken)
        {
            var config = new ConsumerConfig
            {
                BootstrapServers = _configuration["Kafka:BootstrapServers"] ?? "localhost:9092",
                GroupId = GroupId,
                AutoOffsetReset = AutoOffsetReset.Earliest,
                EnableAutoCommit = false // commit manual após processar -> semântica at-least-once (§3.5)
            };

            // O deserializer Avro é assíncrono (busca o schema pelo id no Schema Registry, com cache);
            // AsSyncOverAsync() adapta para o Consume() síncrono.
            using var consumer = new ConsumerBuilder<string, TValue>(config)
                .SetValueDeserializer(new AvroDeserializer<TValue>(_schemaRegistry).AsSyncOverAsync())
                // Escalabilidade horizontal (§3.10): com várias instâncias no mesmo GroupId, o Kafka divide as
                // partições entre elas. Estes logs mostram o rebalanceamento acontecendo.
                .SetPartitionsAssignedHandler((_, partitions) =>
                    _logger.LogInformation(
                        "Rebalanceamento: {GroupId} recebeu as partições {Partitions} de {Topic}",
                        GroupId, string.Join(", ", partitions.Select(p => p.Partition.Value)), Topic))
                .SetPartitionsRevokedHandler((_, partitions) =>
                    _logger.LogInformation(
                        "Rebalanceamento: {GroupId} devolveu as partições {Partitions} de {Topic}",
                        GroupId, string.Join(", ", partitions.Select(p => p.Partition.Value)), Topic))
                .Build();

            consumer.Subscribe(Topic);
            _logger.LogInformation("Consumer {GroupId} inscrito em {Topic}, aguardando eventos", GroupId, Topic);

            try
            {
                while (!stoppingToken.IsCancellationRequested)
                {
                    ConsumeResult<string, TValue>? result;
                    try
                    {
                        result = consumer.Consume(stoppingToken);
                    }
                    catch (ConsumeException ex) when (ex.Error.Code is ErrorCode.Local_ValueDeserialization)
                    {
                        // Mensagem que não é Avro válido (ex.: JSON antigo, de antes da Fase 7). Não há o que
                        // reprocessar: commita o offset dela e segue, senão a partição trava para sempre.
                        _logger.LogError(ex,
                            "Mensagem ilegível descartada em {Topic} partição {Partition} offset {Offset} ({GroupId})",
                            Topic, ex.ConsumerRecord.Partition.Value, ex.ConsumerRecord.Offset.Value, GroupId);
                        try
                        {
                            consumer.Commit([new TopicPartitionOffset(ex.ConsumerRecord.TopicPartition, ex.ConsumerRecord.Offset + 1)]);
                        }
                        catch (KafkaException commitError)
                        {
                            _logger.LogWarning(commitError, "Não foi possível commitar o descarte ({GroupId})", GroupId);
                        }
                        continue;
                    }
                    catch (ConsumeException ex)
                    {
                        _logger.LogWarning(ex, "Falha ao consumir de {Topic} ({GroupId})", Topic, GroupId);
                        continue;
                    }

                    if (result?.Message is null)
                    {
                        continue;
                    }

                    // Continua o trace que o producer começou (header traceparent). Os logs abaixo herdam o
                    // TraceId, então no Seq dá pra ir do log para o trace e vice-versa.
                    using var activity = KafkaTracing.StartConsume(result, GroupId);

                    // Scope: toda linha de log durante o processamento ganha estas propriedades (no Seq, dá pra
                    // filtrar por OrderId e ver o pedido atravessando os três consumers). A chave Kafka é o OrderId.
                    using var messageScope = _logger.BeginScope(new Dictionary<string, object>
                    {
                        ["OrderId"] = result.Message.Key,
                        ["GroupId"] = GroupId,
                        ["Topic"] = result.Topic,
                        ["Partition"] = result.Partition.Value,
                        ["Offset"] = result.Offset.Value
                    });

                    try
                    {
                        await HandleMessageAsync(result.Message.Key, result.Message.Value, stoppingToken);
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        // Redelivery via Kafka (§3.6): não commita e volta o ponteiro para este offset, então o
                        // próximo Consume() devolve a MESMA mensagem. Sem isso, o commit do offset seguinte
                        // "pularia" a falha silenciosamente. Quem quiser retry/DLQ próprio trata dentro do handler.
                        activity?.SetStatus(ActivityStatusCode.Error, ex.Message);
                        _logger.LogWarning(ex,
                            "Falha ao processar offset {Offset} da partição {Partition} ({GroupId}); será reentregue em {Delay}s",
                            result.Offset.Value, result.Partition.Value, GroupId, RedeliveryDelay.TotalSeconds);

                        TrySeek(consumer, result);
                        await Task.Delay(RedeliveryDelay, stoppingToken);
                        continue;
                    }

                    TryCommit(consumer, result);
                }
            }
            catch (OperationCanceledException)
            {
                // Shutdown gracioso via stoppingToken do host — integra com o Ctrl+C / stop do host.
            }
            finally
            {
                consumer.Close();
                _logger.LogInformation("Consumer {GroupId} encerrado", GroupId);
            }
        }

        // Commit e Seek podem falhar por motivos passageiros do broker (rebalanceamento em andamento, coordenador
        // ainda carregando num Kafka recém-criado). Sem este try, a exceção derrubaria o BackgroundService e, com
        // ele, a app inteira. Se o commit falhar, o pior caso é reprocessar a mensagem: at-least-once, e o
        // Pagamento é idempotente.
        private void TryCommit(IConsumer<string, TValue> consumer, ConsumeResult<string, TValue> result)
        {
            try
            {
                consumer.Commit(result);
            }
            catch (KafkaException ex)
            {
                _logger.LogWarning(ex,
                    "Não foi possível commitar o offset {Offset} da partição {Partition} ({GroupId}); a mensagem pode ser reprocessada",
                    result.Offset.Value, result.Partition.Value, GroupId);
            }
        }

        private void TrySeek(IConsumer<string, TValue> consumer, ConsumeResult<string, TValue> result)
        {
            try
            {
                consumer.Seek(result.TopicPartitionOffset);
            }
            catch (KafkaException ex)
            {
                // Típico: a partição foi para outra instância no meio do caminho. Quem assumir lê do último commit.
                _logger.LogWarning(ex,
                    "Não foi possível voltar ao offset {Offset} da partição {Partition} ({GroupId})",
                    result.Offset.Value, result.Partition.Value, GroupId);
            }
        }
    }
}
