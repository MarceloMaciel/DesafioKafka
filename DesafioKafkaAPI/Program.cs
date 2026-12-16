using Confluent.SchemaRegistry;
using DesafioKafkaAPI.Consumers;
using DesafioKafkaAPI.Data;
using DesafioKafkaAPI.Messaging;
using DesafioKafkaAPI.Orders;
using OpenTelemetry.Exporter;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;
using Serilog;

namespace DesafioKafkaAPI
{
    public class Program
    {
        public static void Main(string[] args)
        {
            var builder = WebApplication.CreateBuilder(args);

            // Serilog configurado pelo appsettings.json (Console + Seq). Se o Seq estiver fora do ar, o sink
            // só descarta/avisa em silêncio — a app não quebra.
            // "Instance" diferencia as réplicas quando a app roda escalada (Fase 7): no container é o hostname.
            builder.Host.UseSerilog((context, configuration) => configuration
                .ReadFrom.Configuration(context.Configuration)
                .Enrich.WithProperty("Instance", Environment.MachineName));

            // Tracing distribuído (Fase 7): spans do request HTTP + publish/process do Kafka (KafkaTracing),
            // exportados via OTLP para o próprio Seq — logs e traces lado a lado, ligados pelo TraceId.
            var otlpTracesEndpoint = builder.Configuration["OpenTelemetry:OtlpTracesEndpoint"]
                ?? "http://localhost:5341/ingest/otlp/v1/traces";
            builder.Services.AddOpenTelemetry()
                .ConfigureResource(resource => resource.AddService(
                    serviceName: "DesafioKafkaAPI",
                    serviceInstanceId: Environment.MachineName))
                .WithTracing(tracing => tracing
                    .AddSource(KafkaTracing.SourceName)
                    .AddAspNetCoreInstrumentation()
                    .AddOtlpExporter(options =>
                    {
                        options.Endpoint = new Uri(otlpTracesEndpoint);
                        options.Protocol = OtlpExportProtocol.HttpProtobuf;
                    }));

            // Add services to the container.

            builder.Services.AddControllers();
            // Learn more about configuring OpenAPI at https://aka.ms/aspnet/openapi
            builder.Services.AddOpenApi();

            builder.Services.AddSingleton<IDbConnectionFactory, SqliteConnectionFactory>();
            builder.Services.AddScoped<IOrderRepository, OrderRepository>();
            builder.Services.AddSingleton<IProcessedOrderStore, ProcessedOrderStore>();

            // Schema Registry (Fase 7): o cliente faz cache dos schemas, então um singleton serve a app toda.
            builder.Services.AddSingleton<ISchemaRegistryClient>(_ => new CachedSchemaRegistryClient(
                new SchemaRegistryConfig { Url = builder.Configuration["SchemaRegistry:Url"] ?? "http://localhost:8081" }));
            builder.Services.AddSingleton(typeof(IKafkaProducer<>), typeof(KafkaProducer<>));
            builder.Services.AddHostedService<NotificacaoConsumer>();
            builder.Services.AddHostedService<EstoqueConsumer>();
            builder.Services.AddHostedService<PagamentoConsumer>();

            var app = builder.Build();

            // Schema do SQLite: sem migrations, roda uma vez na subida (ver Data/DatabaseInitializer.cs).
            DatabaseInitializer.EnsureCreated(app.Services.GetRequiredService<IDbConnectionFactory>());

            // Tópicos Kafka: criação automática na subida (§7.3), em background e tolerante a broker fora do ar.
            KafkaTopicInitializer.EnsureTopicsCreatedInBackground(app.Configuration, app.Logger);

            // Configure the HTTP request pipeline.
            if (app.Environment.IsDevelopment())
            {
                app.MapOpenApi();
                app.UseSwaggerUI(options =>
                {
                    options.SwaggerEndpoint("/openapi/v1.json", "DesafioKafkaAPI v1");
                });
            }

            app.UseSerilogRequestLogging();

            app.UseHttpsRedirection();

            app.UseAuthorization();


            app.MapControllers();

            app.Run();
        }
    }
}
