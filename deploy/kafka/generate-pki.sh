#!/bin/sh
# Creates a private CA and one key pair per identity. Every identity gets its own
# directory so a container can be given exactly one of them.
# Runs on every start, and only adds what is missing.
# Development only: production clusters should use the organisation's own CA.
set -eu

PKI=${PKI_DIR:-/pki}
DAYS=${PKI_DAYS:-365}
umask 077

if [ ! -f "$PKI/ca/ca.crt" ]; then
  mkdir -p "$PKI/ca"
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -sha256 -days 3650 \
    -subj "/O=kafka-mcp/CN=Kafka MCP development CA" \
    -addext "basicConstraints=critical,CA:TRUE,pathlen:0" \
    -addext "keyUsage=critical,keyCertSign,cRLSign" \
    -keyout "$PKI/ca/ca.key" -out "$PKI/ca/ca.crt" 2>/dev/null
fi

# issue <brokers|clients> <name> <extendedKeyUsage> [subjectAltName]
issue() {
  unit=$1 name=$2 usage=$3 san=${4:-}
  dir=$PKI/$name
  [ ! -f "$dir/keystore.pem" ] || return 0
  mkdir -p "$dir"
  openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -sha256 \
    -subj "/O=kafka-mcp/OU=$unit/CN=$name" -keyout "$dir/tls.key" \
    -addext "basicConstraints=critical,CA:FALSE" \
    -addext "keyUsage=critical,digitalSignature" \
    -addext "extendedKeyUsage=$usage" \
    ${san:+-addext "subjectAltName=$san"} 2>/dev/null |
    openssl x509 -req -sha256 -days "$DAYS" -in /dev/stdin -copy_extensions copy \
      -CA "$PKI/ca/ca.crt" -CAkey "$PKI/ca/ca.key" -CAcreateserial -out "$dir/tls.crt" 2>/dev/null
  cp "$PKI/ca/ca.crt" "$dir/ca.crt"
  chmod 0644 "$dir/ca.crt" "$dir/tls.crt"
  cat "$dir/tls.key" "$dir/tls.crt" > "$dir/keystore.pem"
  echo "pki: issued $name"
}

for node in kafka-1 kafka-2 kafka-3 kafka-4; do
  issue brokers "$node" serverAuth,clientAuth "DNS:$node,DNS:localhost,IP:127.0.0.1"
done
for service in connect schema-registry; do
  issue clients "$service" serverAuth,clientAuth "DNS:$service,DNS:localhost,IP:127.0.0.1"
done
for client in platform-admin gateway-reader gateway-operator gateway-admin orders-service billing-service word-count; do
  issue clients "$client" clientAuth
done

# Schema Registry reads Java key stores only, and its image has no tool to make one.
stores=$PKI/schema-registry
if [ ! -f "$stores/trust.p12" ]; then
  openssl rand -hex 32 > "$stores/password"
  openssl pkcs12 -export -name schema-registry -inkey "$stores/tls.key" -in "$stores/tls.crt" \
    -certfile "$stores/ca.crt" -out "$stores/key.p12" -passout "file:$stores/password"
  keytool -importcert -noprompt -alias ca -file "$stores/ca.crt" -storetype PKCS12 \
    -keystore "$stores/trust.p12" -storepass:file "$stores/password" 2>/dev/null
fi
echo "pki: ready"
