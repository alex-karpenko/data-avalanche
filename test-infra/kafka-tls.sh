#!/usr/bin/env bash
# Entrypoint of the `kafka` service: a fresh throwaway CA, server certificate (localhost) and
# client certificate (CN avalanche) at every start; the CA and the client pair are copied to
# /tls/kafka (the git-ignored test-infra/.tls/kafka) for the tests, the server's key stays in the
# container. The image's own start script isn't used: it wants JAAS files and
# /etc/kafka/secrets. Then a single KRaft node with four client listeners: PLAINTEXT,
# SASL_PLAINTEXT, SSL (a client certificate required) and SASL_SSL; and DOCKER (plaintext, as
# kafka:19094) for the containers beside it (the schema registry stores its schemas here).
# SASL users: `avalanche` for PLAIN (the JAAS line) and SCRAM-SHA-512 (made at format).
set -euo pipefail
dir=/tmp/kafka-tls
mkdir -p "$dir" /tls/kafka
cd "$dir"
rm -f ./*
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 30 \
  -subj "/CN=data-avalanche test CA" -keyout ca.key -out ca.crt 2>/dev/null
openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -subj "/CN=localhost" \
  -keyout server.key -out server.csr 2>/dev/null
printf 'subjectAltName=DNS:localhost\n' > server.ext
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 30 \
  -extfile server.ext -out server.crt 2>/dev/null
openssl pkcs12 -export -in server.crt -inkey server.key -out server.p12 -passout pass:avalanche
openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -subj "/CN=avalanche" \
  -keyout client.key -out client.csr 2>/dev/null
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 30 \
  -out client.crt 2>/dev/null
cp ca.crt client.crt client.key /tls/kafka/
chmod 644 /tls/kafka/ca.crt /tls/kafka/client.crt /tls/kafka/client.key
plain='org.apache.kafka.common.security.plain.PlainLoginModule required'
plain="$plain username=\"avalanche\" password=\"avalanche\" user_avalanche=\"avalanche\";"
scram='org.apache.kafka.common.security.scram.ScramLoginModule required;'
listeners=INTERNAL://:19092,CONTROLLER://:9093,PLAINTEXT://:59092,SASL_PLAINTEXT://:59093
listeners="$listeners,SSL://:59094,SASL_SSL://:59095,DOCKER://:19094"
advertised=INTERNAL://localhost:19092,PLAINTEXT://localhost:59092
advertised="$advertised,SASL_PLAINTEXT://localhost:59093,SSL://localhost:59094"
advertised="$advertised,SASL_SSL://localhost:59095,DOCKER://kafka:19094"
protocols=INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
protocols="$protocols,SASL_PLAINTEXT:SASL_PLAINTEXT,SSL:SSL,SASL_SSL:SASL_SSL,DOCKER:PLAINTEXT"
cat > "$dir/server.properties" <<PROPS
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:9093
controller.listener.names=CONTROLLER
inter.broker.listener.name=INTERNAL
listeners=$listeners
advertised.listeners=$advertised
listener.security.protocol.map=$protocols
sasl.enabled.mechanisms=PLAIN,SCRAM-SHA-512
listener.name.sasl_plaintext.plain.sasl.jaas.config=$plain
listener.name.sasl_ssl.plain.sasl.jaas.config=$plain
listener.name.sasl_plaintext.scram-sha-512.sasl.jaas.config=$scram
listener.name.sasl_ssl.scram-sha-512.sasl.jaas.config=$scram
ssl.keystore.type=PKCS12
ssl.keystore.location=$dir/server.p12
ssl.keystore.password=avalanche
ssl.key.password=avalanche
ssl.truststore.type=PEM
ssl.truststore.location=$dir/ca.crt
listener.name.ssl.ssl.client.auth=required
log.dirs=/tmp/kraft-logs
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
auto.create.topics.enable=false
num.partitions=1
authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer
allow.everyone.if.no.acl.found=true
super.users=User:ANONYMOUS
PROPS
/opt/kafka/bin/kafka-storage.sh format --ignore-formatted \
  -t "$(/opt/kafka/bin/kafka-storage.sh random-uuid)" -c "$dir/server.properties" \
  --add-scram 'SCRAM-SHA-512=[name=avalanche,password=avalanche]' >/dev/null
exec /opt/kafka/bin/kafka-server-start.sh "$dir/server.properties"
