#!/bin/sh
set -eu
: "${SMG_API_KEY_FILE:?mount the public serving key}"
: "${CONTROL_PLANE_API_KEYS_FILE:?mount the admin key list}"
exec "${SMG_BIN:-smg}" --host "${SMG_HOST:-127.0.0.1}" --port "${SMG_PORT:-30000}" \
    --admin-host "${SMG_ADMIN_HOST:-127.0.0.1}" --admin-port "${SMG_ADMIN_PORT:-30001}" \
    --prometheus-host "${SMG_METRICS_HOST:-127.0.0.1}" --prometheus-port "${SMG_METRICS_PORT:-29000}" \
    --log-json --api-key-file "$SMG_API_KEY_FILE" --control-plane-api-keys-file "$CONTROL_PLANE_API_KEYS_FILE" "$@"
