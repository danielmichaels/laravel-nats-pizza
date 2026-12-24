#!/bin/bash
# Runs the store's five processes in a fresh directory, limited to a share
# of one CPU and 256 MB in total, and runs the load test against them from
# outside the limit. Arguments go to the load test.
#
#   deploy/loadtest/run.sh -stages 0,100,200,0
#
# CPU sets the store's CPU share (default 50%). Logs stay in $DIR/store.log.
set -eu
cd "$(dirname "$0")/../.."
CPU=${CPU:-50%}
PORT=${PORT:-18000}
NATS_PORT=${NATS_PORT:-$((PORT + 1))}
DIR=$(mktemp -d /tmp/pizza-load.XXXXXX)
UNIT=pizza-load-$PORT

go build -o "$DIR/app" .
go build -o "$DIR/loadtest" ./deploy/loadtest
cp deploy/start.sh "$DIR/start.sh"
KEY=$("$DIR/app" key:generate --show)

sudo systemd-run --quiet --scope --unit="$UNIT" -p CPUQuota="$CPU" -p MemoryMax=256M -p MemorySwapMax=0 \
	--uid="$(id -u)" --gid="$(id -g)" env -C "$DIR" \
	APP_KEY="$KEY" APP_ENV=production APP_DEBUG=false \
	SERVER_HOST=127.0.0.1 SERVER_PORT="$PORT" APP_URL="http://127.0.0.1:$PORT" \
	NATS_EMBEDDED_PORT="$NATS_PORT" DATABASE_URL=sqlite:database.sqlite \
	QUEUE_CONNECTION=nats CACHE_STORE=nats CACHE_PREFIX=pizza. SESSION_DRIVER=nats \
	SESSION_ENCRYPT=true FEATURE_STORE=nats NATS_OUTBOX=true LOG_CHANNEL=stderr \
	./start.sh >"$DIR/store.log" 2>&1 &
trap 'sudo systemctl stop "$UNIT.scope" 2>/dev/null || true' EXIT

for _ in $(seq 120); do
	curl -fsS "http://127.0.0.1:$PORT/up" >/dev/null 2>&1 && break
	sleep 0.5
done
"$DIR/loadtest" -url "http://127.0.0.1:$PORT" -cgroup "/sys/fs/cgroup/system.slice/$UNIT.scope" "$@"
echo "store log: $DIR/store.log"
