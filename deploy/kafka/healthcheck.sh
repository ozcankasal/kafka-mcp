#!/bin/sh
# Completes a mutual TLS handshake against the given local port.
exec openssl s_client -connect "localhost:$1" -CAfile /pki/ca.crt -cert /pki/tls.crt -key /pki/tls.key \
  -verify_return_error -brief </dev/null >/dev/null 2>&1
