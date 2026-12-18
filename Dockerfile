FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG COMMIT
RUN CGO_ENABLED=0 go build -trimpath -o /out/app \
    -ldflags="-s -w -X github.com/danielmichaels/laravel-nats-pizza/views.Commit=${COMMIT} -X 'github.com/danielmichaels/laravel-nats-pizza/views.Built=$(date -u '+%Y-%m-%d %H:%M UTC')'" .

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=build /out/app ./app
COPY deploy/start.sh ./start.sh
ENV APP_ENV=production APP_DEBUG=false SERVER_HOST=0.0.0.0 SERVER_PORT=8000 \
    DATABASE_URL=sqlite:database.sqlite \
    QUEUE_CONNECTION=nats CACHE_STORE=nats CACHE_PREFIX=pizza. SESSION_DRIVER=nats SESSION_ENCRYPT=true \
    FEATURE_STORE=nats NATS_OUTBOX=true LOG_CHANNEL=stderr
EXPOSE 8000
CMD ["./start.sh"]
