# One image for certificate generation, brokers, Connect and the sample streams application.
# Files are baked in instead of bind-mounted so the stack also works with
# remote Docker engines and VM-based ones that cannot see the checkout.
FROM apache/kafka:4.4.0

USER root
COPY --chmod=0755 generate-pki.sh start-broker.sh start-connect.sh start-streams.sh healthcheck.sh /opt/dev/
COPY broker.properties connect.properties /opt/dev/
RUN mkdir -p /opt/connect-plugins/file /pki \
 && cp /opt/kafka/libs/connect-file-*.jar /opt/connect-plugins/file/ \
 && chown -R appuser:appuser /opt/connect-plugins /pki
USER appuser
