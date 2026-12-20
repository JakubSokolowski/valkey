#!/bin/sh
set -eu

CONF="/data/sentinel.conf"
PRIMARY_HOST="${VALKEY_INITIAL_PRIMARY:-valkey1}"
ANNOUNCE_HOST="${SENTINEL_ANNOUNCE_HOST:-}"

if [ ! -f "$CONF" ]; then
  cat > "$CONF" <<EOF
bind 0.0.0.0
port 26379
protected-mode no
dir /data
sentinel resolve-hostnames yes
sentinel announce-hostnames yes
sentinel monitor mymaster $PRIMARY_HOST 6379 2
sentinel down-after-milliseconds mymaster 1200
sentinel failover-timeout mymaster 3500
sentinel parallel-syncs mymaster 1
EOF
  if [ -n "$ANNOUNCE_HOST" ]; then
    echo "sentinel announce-ip $ANNOUNCE_HOST" >> "$CONF"
    echo "sentinel announce-port 26379" >> "$CONF"
  fi
  sync
fi

exec /usr/local/bin/valkey-sentinel "$CONF"
