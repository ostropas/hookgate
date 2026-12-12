# syntax=docker/dockerfile:1

FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src

# global.json is left out on purpose: it pins the developer's SDK band, the image ships its own.
COPY Directory.Build.props Directory.Packages.props .editorconfig ./
COPY src/HookGate.Api/HookGate.Api.csproj src/HookGate.Api/
COPY src/HookGate.Core/HookGate.Core.csproj src/HookGate.Core/
COPY src/HookGate.Hosting/HookGate.Hosting.csproj src/HookGate.Hosting/
COPY src/HookGate.Infrastructure/HookGate.Infrastructure.csproj src/HookGate.Infrastructure/
COPY src/HookGate.Worker/HookGate.Worker.csproj src/HookGate.Worker/
RUN dotnet restore src/HookGate.Api/HookGate.Api.csproj \
 && dotnet restore src/HookGate.Worker/HookGate.Worker.csproj

COPY src/ src/
RUN dotnet publish src/HookGate.Api/HookGate.Api.csproj \
      --configuration Release --no-restore --output /app/api /p:UseAppHost=false \
 && dotnet publish src/HookGate.Worker/HookGate.Worker.csproj \
      --configuration Release --no-restore --output /app/worker /p:UseAppHost=false

FROM mcr.microsoft.com/dotnet/aspnet:10.0-noble-chiseled AS worker
WORKDIR /app
COPY --from=build /app/worker .
ENV ASPNETCORE_HTTP_PORTS=8080
EXPOSE 8080
ENTRYPOINT ["dotnet", "HookGate.Worker.dll"]

# Last, so that a build without --target still produces the API image.
FROM mcr.microsoft.com/dotnet/aspnet:10.0-noble-chiseled AS api
WORKDIR /app
COPY --from=build /app/api .
ENV ASPNETCORE_HTTP_PORTS=8080
EXPOSE 8080
ENTRYPOINT ["dotnet", "HookGate.Api.dll"]
