# syntax=docker/dockerfile:1

FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src

# Restore first, in its own layer, so code changes don't invalidate the package cache.
# global.json is left out on purpose: it pins the developer SDK band, while the image ships its own.
COPY Directory.Build.props Directory.Packages.props .editorconfig ./
COPY src/HookGate.Api/HookGate.Api.csproj src/HookGate.Api/
RUN dotnet restore src/HookGate.Api/HookGate.Api.csproj

COPY src/ src/
RUN dotnet publish src/HookGate.Api/HookGate.Api.csproj \
      --configuration Release --no-restore --output /app /p:UseAppHost=false

# Chiseled Ubuntu: no shell, no package manager, runs as a non-root user by default.
FROM mcr.microsoft.com/dotnet/aspnet:10.0-noble-chiseled AS runtime
WORKDIR /app
COPY --from=build /app .
ENV ASPNETCORE_HTTP_PORTS=8080
EXPOSE 8080
ENTRYPOINT ["dotnet", "HookGate.Api.dll"]
