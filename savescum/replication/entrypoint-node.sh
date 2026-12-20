#!/bin/sh
set -eu

CONF="/data/valkey.conf"
ROLE="${VALKEY_INITIAL_ROLE:-primary}"
PRIMARY_HOST="${VALKEY_INITIAL_PRIMARY:-valkey1}"
ANNOUNCE_HOST="${VALKEY_ANNOUNCE_HOST:-}"

if [ ! -f "$CONF" ]; then
  cat > "$CONF" <<EOF
bind 0.0.0.0
port 6379
protected-mode no
dir /data
appendonly yes
appendfsync always
aof-use-rdb-preamble yes
no-appendfsync-on-rewrite no
auto-aof-rewrite-percentage 50
auto-aof-rewrite-min-size 32kb
save 60 100
rdbchecksum yes
hash-max-listpack-entries 8
hash-max-listpack-value 32
list-max-listpack-size 4
list-compress-depth 1
set-max-intset-entries 4
set-max-listpack-entries 6
zset-max-listpack-entries 6
zset-max-listpack-value 24
stream-node-max-entries 4
stream-node-max-bytes 256
repl-backlog-size 128kb
repl-ping-replica-period 1
repl-timeout 4
repl-diskless-sync yes
repl-diskless-sync-delay 0
repl-diskless-load swapdb
min-replicas-to-write 1
min-replicas-max-lag 4
shutdown-timeout 1
EOF
  if [ -n "$ANNOUNCE_HOST" ]; then
    echo "replica-announce-ip $ANNOUNCE_HOST" >> "$CONF"
    echo "replica-announce-port 6379" >> "$CONF"
  fi
  if [ "$ROLE" = "replica" ]; then
    echo "replicaof $PRIMARY_HOST 6379" >> "$CONF"
  fi
  sync
fi

exec /usr/local/bin/valkey-server "$CONF"
