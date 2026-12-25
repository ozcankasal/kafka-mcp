#!/bin/sh
# The word count of the Kafka Streams examples, as a streams group (KIP-1071).
set -eu
umask 077

CONFIG=/tmp/streams.properties
cat > "$CONFIG" <<'P'
bootstrap.servers=kafka-1:9092,kafka-2:9092,kafka-3:9092
security.protocol=SSL
ssl.keystore.type=PEM
ssl.keystore.location=/pki/keystore.pem
ssl.truststore.type=PEM
ssl.truststore.location=/pki/ca.crt
group.protocol=streams
application.id=streams-word-count
client.id=word-count
replication.factor=3
num.stream.threads=2
state.dir=/tmp/streams
# RocksDB needs a C++ library that this image does not have.
dsl.store.suppliers.class=org.apache.kafka.streams.state.BuiltInDslStoreSuppliers$InMemoryDslStoreSuppliers
P

for topic in streams-plaintext-input streams-wordcount-output; do
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092 --command-config "$CONFIG" \
    --create --if-not-exists --topic "$topic" --partitions 3 --replication-factor 3
done
exec /opt/kafka/bin/kafka-run-class.sh org.apache.kafka.streams.examples.wordcount.WordCountDemo "$CONFIG"
