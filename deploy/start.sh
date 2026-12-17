#!/bin/bash
# Starts the whole store on one machine: the web server, the queue worker,
# nats:listen, and the scheduler, which share one embedded NATS server.
# Every start wipes the database and NATS, so the store opens fresh after
# each deploy, crash, and nightly reset. When any process exits, the script
# stops the others and exits, and Fly restarts the machine.
set -eu
APP=${APP:-./app}

rm -rf storage/nats database.sqlite database.sqlite-*
"$APP" migrate --force

"$APP" serve &
"$APP" queue:work --concurrency=16 &
"$APP" nats:listen &
"$APP" schedule:work &

trap 'kill 0' TERM INT
wait -n
kill 0
