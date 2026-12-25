#!/bin/sh
# Creates a private CA and one key pair per identity. Every identity gets its own
# directory so a container can be given exactly one of them.
# Development only: production clusters should use the organisation's own CA.
set -eu

PKI=${PKI_DIR:-/pki}
DAYS=${PKI_DAYS:-365}
umask 077

if [ -f "$PKI/.complete" ]; then
  echo "pki: already generated"
  exit 0
fi

mkdir -p "$PKI/ca"
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -sha256 -days 3650 \
  -subj "/O=kafka-mcp/CN=Kafka MCP development CA" \
  -addext "basicConstraints=critical,CA:TRUE,pathlen:0" \
  -addext "keyUsage=critical,keyCertSign,cRLSign" \
  -keyout "$PKI/ca/ca.key" -out "$PKI/ca/ca.crt" 2>/dev/null

# issue <brokers|clients> <name> <extendedKeyUsage> [subjectAltName]
issue() {
  unit=$1 name=$2 usage=$3 san=${4:-}
  dir=$PKI/$name
  mkdir -p "$dir"
  openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -sha256 \
    -subj "/O=kafka-mcp/OU=$unit/CN=$name" \
    -keyout "$dir/tls.key" -out "$dir/tls.csr" 2>/dev/null
  {
    echo "basicConstraints=critical,CA:FALSE"
    echo "keyUsage=critical,digitalSignature"
    echo "extendedKeyUsage=$usage"
    [ -z "$san" ] || echo "subjectAltName=$san"
  } > "$dir/ext"
  openssl x509 -req -sha256 -days "$DAYS" -in "$dir/tls.csr" -extfile "$dir/ext" \
    -CA "$PKI/ca/ca.crt" -CAkey "$PKI/ca/ca.key" -CAcreateserial -out "$dir/tls.crt" 2>/dev/null
  cat "$dir/tls.key" "$dir/tls.crt" > "$dir/keystore.pem"
  cp "$PKI/ca/ca.crt" "$dir/ca.crt"
  chmod 0644 "$dir/ca.crt" "$dir/tls.crt"
  rm "$dir/tls.csr" "$dir/ext"
  echo "pki: issued $name"
}

for node in kafka-1 kafka-2 kafka-3; do
  issue brokers "$node" serverAuth,clientAuth "DNS:$node,DNS:localhost,IP:127.0.0.1"
done
issue clients connect serverAuth,clientAuth "DNS:connect,DNS:localhost,IP:127.0.0.1"

for client in platform-admin gateway-reader gateway-operator gateway-admin orders-service billing-service; do
  issue clients "$client" clientAuth
done

touch "$PKI/.complete"
