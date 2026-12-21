FROM mcr.microsoft.com/dotnet/aspnet:6.0-alpine AS base

RUN echo "https://mirrors.cloud.tencent.com/alpine/v3.18/main/"  > /etc/apk/repositories \
 && echo "https://mirrors.cloud.tencent.com/alpine/v3.18/community/" >> /etc/apk/repositories

RUN apk add --no-cache icu-libs openssl tzdata \
 && cp /etc/ssl/cert.pem /usr/local/openssl

# 与调度器同 Pod 部署时共用网络命名空间，端口不能与调度器（80）冲突，容器内固定监听 8080
EXPOSE 8080

# build
FROM mcr.microsoft.com/dotnet/sdk:6.0 AS build
WORKDIR /src

COPY "Qiqi.Scheduler.Console/Qiqi.Scheduler.Console.csproj" "Qiqi.Scheduler.Console/"
RUN dotnet restore "Qiqi.Scheduler.Console/Qiqi.Scheduler.Console.csproj"

# copy everything else and build app
COPY .. .
WORKDIR "/src/Qiqi.Scheduler.Console"
RUN dotnet publish -c release -o /app

# final stage/image
FROM base AS final
WORKDIR /app
COPY --from=build /app ./
ENV DOTNET_SYSTEM_GLOBALIZATION_INVARIANT=false
ENV TZ=Asia/Shanghai
ENV ASPNETCORE_URLS=http://+:8080
ENTRYPOINT ["dotnet", "Qiqi.Scheduler.Console.dll"]
