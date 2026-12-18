# Supply the native binary and an approved CA bundle for the object-store client.
FROM debian:trixie-slim
COPY ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY simpledb native-start /usr/local/bin/
RUN chmod 0555 /usr/local/bin/simpledb /usr/local/bin/native-start
USER 10001:10001
ENTRYPOINT ["/usr/local/bin/native-start"]
