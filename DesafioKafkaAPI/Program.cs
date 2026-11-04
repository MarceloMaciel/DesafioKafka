using DesafioKafkaAPI.Consumers;
using DesafioKafkaAPI.Data;
using DesafioKafkaAPI.Messaging;
using DesafioKafkaAPI.Orders;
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
            builder.Host.UseSerilog((context, configuration) =>
                configuration.ReadFrom.Configuration(context.Configuration));

            // Add services to the container.

            builder.Services.AddControllers();
            // Learn more about configuring OpenAPI at https://aka.ms/aspnet/openapi
            builder.Services.AddOpenApi();

            builder.Services.AddSingleton<IDbConnectionFactory, SqliteConnectionFactory>();
            builder.Services.AddScoped<IOrderRepository, OrderRepository>();
            builder.Services.AddSingleton<IProcessedOrderStore, ProcessedOrderStore>();

            builder.Services.AddSingleton<IKafkaProducer, KafkaProducer>();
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
