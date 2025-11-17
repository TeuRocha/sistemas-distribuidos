# Estágio 1: Build
FROM mcr.microsoft.com/dotnet/sdk:8.0-alpine AS build
WORKDIR /src

# Copia o arquivo .csproj e restaura as dependências
COPY client.csproj .
RUN dotnet restore "client.csproj"

# Copia o resto do código-fonte e compila
COPY . .
RUN dotnet publish "client.csproj" -c Release -o /app/publish

# Estágio 2: Runtime
FROM mcr.microsoft.com/dotnet/runtime:8.0-alpine
WORKDIR /app
COPY --from=build /app/publish .

# O cliente C# precisa da lib 'musl-dev' para NetMQ funcionar no Alpine
RUN apk add --no-cache libgdiplus musl-dev

ENTRYPOINT ["dotnet", "client.dll"]