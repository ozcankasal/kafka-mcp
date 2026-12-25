#!/bin/sh
set -eu

: "${NODE_ID:?}" "${CLUSTER_ID:?}" "${INITIAL_CONTROLLERS:?}" "${DELEGATION_TOKEN_SECRET:?}"

CONFIG=/tmp/broker.properties
umask 077
sed -e "s|@NODE_ID@|$NODE_ID|g" \
    -e "s|@HOSTNAME@|kafka-$NODE_ID|g" \
    -e "s|@HOST_PORT@|1909$NODE_ID|g" \
    -e "s|@SCRAM_PORT@|1919$NODE_ID|g" \
    -e "s|@DELEGATION_TOKEN_SECRET@|$DELEGATION_TOKEN_SECRET|g" \
    /opt/dev/broker.properties > "$CONFIG"

/opt/kafka/bin/kafka-storage.sh format --cluster-id "$CLUSTER_ID" --config "$CONFIG" \
  --initial-controllers "$INITIAL_CONTROLLERS" --ignore-formatted

exec /opt/kafka/bin/kafka-server-start.sh "$CONFIG"
