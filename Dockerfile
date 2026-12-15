FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY . .
RUN dotnet publish src/AeroFlow.AgentGateway -c Release -o /app

# Chiseled: no shell or package manager, runs as a non-root user. The gateway
# needs neither ICU (invariant globalization) nor anything but the runtime.
FROM mcr.microsoft.com/dotnet/aspnet:10.0-noble-chiseled
WORKDIR /app
COPY --from=build /app .
EXPOSE 8080
ENTRYPOINT ["dotnet", "AeroFlow.AgentGateway.dll"]
