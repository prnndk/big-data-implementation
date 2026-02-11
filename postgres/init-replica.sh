#!/bin/bash
set -e

echo "Waiting for primary to be ready..."
until pg_isready -h postgres-primary -p 5432 -U bpjs_admin; do
  sleep 2
done

echo "Primary is ready. Checking if replica needs initialization..."

# If data directory is empty or not initialized, do base backup
if [ ! -f "$PGDATA/PG_VERSION" ]; then
  echo "Initializing replica from primary..."
  rm -rf "$PGDATA"/*
  
  PGPASSWORD=repl_secret_2024 pg_basebackup \
    -h postgres-primary \
    -p 5432 \
    -U replicator \
    -D "$PGDATA" \
    -Fp -Xs -P -R
  
  # Ensure standby.signal exists (created by -R flag)
  touch "$PGDATA/standby.signal"
  
  # Configure replica settings
  cat >> "$PGDATA/postgresql.auto.conf" <<EOF
primary_conninfo = 'host=postgres-primary port=5432 user=replicator password=repl_secret_2024'
hot_standby = on
EOF

  echo "Replica initialized successfully."
else
  echo "Replica data directory already initialized."
fi
