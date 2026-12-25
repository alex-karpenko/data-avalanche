# The manual-test setup's Debezium Connect (kafka.yaml): built by test-infra/manual/up.sh and
# imported into k3s as da-manual-connect:dev. Debezium's image with Confluent's Avro and Protobuf
# converters at the registry's version (up.sh passes compose.yaml's), as probes K7 and K12 ran it.
FROM quay.io/debezium/connect:3.8.0.Final
ARG CONFLUENT=8.4.1
RUN set -e; for c in avro protobuf; do \
      curl -fsSL -o "/tmp/$c.zip" "https://hub-downloads.confluent.io/api/plugins/confluentinc/kafka-connect-$c-converter/versions/$CONFLUENT/confluentinc-kafka-connect-$c-converter-$CONFLUENT.zip"; \
      unzip -q "/tmp/$c.zip" -d "/tmp/$c"; \
      mkdir -p "/kafka/connect/confluent-$c-converter"; \
      cp /tmp/$c/confluentinc-kafka-connect-$c-converter-*/lib/*.jar "/kafka/connect/confluent-$c-converter/"; \
      rm -rf "/tmp/$c" "/tmp/$c.zip"; \
    done
