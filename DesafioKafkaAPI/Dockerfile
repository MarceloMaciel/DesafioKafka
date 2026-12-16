# Imagem da API (Fase 7). Build a partir da RAIZ do repo (é assim que o docker-compose.yml chama):
#   docker build -f DesafioKafkaAPI/Dockerfile .
# Multi-stage: o SDK só existe no estágio de build; a imagem final leva apenas o runtime do ASP.NET.

FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src

# Restore separado do código: enquanto o .csproj não muda, o Docker reaproveita esta camada (build mais rápido).
COPY DesafioKafkaAPI/DesafioKafkaAPI.csproj DesafioKafkaAPI/
RUN dotnet restore DesafioKafkaAPI/DesafioKafkaAPI.csproj

COPY DesafioKafkaAPI/ DesafioKafkaAPI/
RUN dotnet publish DesafioKafkaAPI/DesafioKafkaAPI.csproj -c Release -o /app/publish --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS final
WORKDIR /app

# Pasta do SQLite. No compose ela é um volume compartilhado entre as réplicas (ver docker-compose.yml).
RUN mkdir -p /app/data && chown app:app /app/data
USER app

COPY --from=build /app/publish .

ENV ASPNETCORE_HTTP_PORTS=8080
EXPOSE 8080
ENTRYPOINT ["dotnet", "DesafioKafkaAPI.dll"]
