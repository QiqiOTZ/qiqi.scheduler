FROM mcr.microsoft.com/dotnet/aspnet:6.0-alpine AS base

RUN echo "https://mirrors.cloud.tencent.com/alpine/v3.18/main/"  > /etc/apk/repositories \
 && echo "https://mirrors.cloud.tencent.com/alpine/v3.18/community/" >> /etc/apk/repositories

RUN apk add --no-cache icu-libs openssl tzdata \
 && cp /etc/ssl/cert.pem /usr/local/openssl

EXPOSE 80

# build
FROM mcr.microsoft.com/dotnet/sdk:6.0 AS build
WORKDIR /src

COPY "Qiqi.Scheduler.Reporter/Qiqi.Scheduler.Reporter.csproj" "Qiqi.Scheduler.Reporter/"
COPY "Qiqi.Scheduler/Qiqi.Scheduler.csproj" "Qiqi.Scheduler/"
RUN dotnet restore "Qiqi.Scheduler/Qiqi.Scheduler.csproj"

# copy everything else and build app
COPY .. .
WORKDIR "/src/Qiqi.Scheduler"
RUN dotnet publish -c release -o /app

# final stage/image
FROM base AS final
WORKDIR /app
COPY --from=build /app ./
ENV DOTNET_SYSTEM_GLOBALIZATION_INVARIANT=false
ENV TZ=Asia/Shanghai
ENTRYPOINT ["dotnet", "Qiqi.Scheduler.dll"]
