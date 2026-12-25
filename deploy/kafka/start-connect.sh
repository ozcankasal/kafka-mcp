#!/bin/sh
set -eu
umask 077

# The REST server of Connect cannot read PEM files, so it gets PKCS#12 copies that live
# as long as this container, protected by a password that nobody else knows.
STORES=$(mktemp -d)
STORE_PASSWORD=$(openssl rand -hex 32)
export STORE_PASSWORD
openssl pkcs12 -export -name connect -inkey /pki/tls.key -in /pki/tls.crt -certfile /pki/ca.crt \
  -out "$STORES/key.p12" -passout env:STORE_PASSWORD
keytool -importcert -noprompt -alias ca -file /pki/ca.crt -storetype PKCS12 \
  -keystore "$STORES/trust.p12" -storepass:env STORE_PASSWORD 2>/dev/null

sed -e "s|@STORES@|$STORES|g" -e "s|@STORE_PASSWORD@|$STORE_PASSWORD|g" \
  /opt/dev/connect.properties > "$STORES/connect.properties"
exec /opt/kafka/bin/connect-distributed.sh "$STORES/connect.properties"
