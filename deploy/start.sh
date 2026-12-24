#!/bin/bash
# Starts the whole store on one machine: the web server, the queue worker,
# the store's nats:listen, the couriers' nats:listen, and the scheduler,
# which share one embedded NATS server. The couriers run apart from the
# store, as third parties would.
# Demo only: every start wipes the database and NATS, so the store opens
# fresh after each deploy, crash, and nightly reset. Leave out the rm line in
# an app that keeps its data, or a deploy loses its orders and queued jobs.
# When any process exits, the script stops the others and exits, and Fly
# restarts the machine.
set -eu
APP=${APP:-./app}

rm -rf storage/nats database.sqlite database.sqlite-*
"$APP" migrate --force

"$APP" serve &
"$APP" queue:work --concurrency=16 --sleep=0 &
"$APP" nats:listen --service=store --service=pricing &
"$APP" nats:listen --service=doortrash --service=youber --service=postmeh &
"$APP" schedule:work &

# stop signals only the five processes and waits for them to finish
# their work. Signalling the whole group would signal this script too.
stop() {
	trap - TERM INT
	kill -TERM $(jobs -p) 2>/dev/null || true
	wait || true
}
trap 'stop; exit 143' TERM INT
status=0
wait -n || status=$?
stop
exit "$status"
