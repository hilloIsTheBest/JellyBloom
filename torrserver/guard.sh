#!/bin/sh
# Runs TorrServer and stops the container, so Docker restarts it, when either
# - the torrent engine stops answering for several minutes, or
# - the VPN container restarted and took this container's network with it.
# /stat is small and needs the engine's main lock. Do not use /torrents: it can be huge.
CHECK_SECONDS="${GUARD_CHECK_SECONDS:-15}"
LIMIT="${GUARD_FAILURE_LIMIT:-14}"

/docker-entrypoint.sh &
pid=$!
trap 'kill "$pid" 2>/dev/null; wait "$pid"; exit 0' TERM INT

failures=0
while kill -0 "$pid" 2>/dev/null; do
  sleep "$CHECK_SECONDS" & wait $!
  if ! grep -q 'eth0:' /proc/net/dev; then
    reason="the VPN network is gone"
    failures=$LIMIT
  elif timeout 8 wget -T 6 -qO /dev/null http://127.0.0.1:8090/stat; then
    failures=0
  else
    reason="the torrent engine does not answer"
    failures=$((failures + 1))
  fi
  if [ "$failures" -ge "$LIMIT" ]; then
    echo "Restarting TorrServer: $reason"
    kill -9 "$pid" 2>/dev/null
    exit 1
  fi
done
wait "$pid"
exit 1
