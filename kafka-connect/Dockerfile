FROM confluentinc/cp-kafka-connect:7.6.0

# Install Couchbase Kafka Connector from Confluent Hub
# This installs the official connector that uses DCP for CDC source
RUN confluent-hub install --no-prompt couchbase/kafka-connect-couchbase:latest

# Install JSON transforms (SMTs) - useful for demo enrichment
RUN confluent-hub install --no-prompt jcustenborder/kafka-connect-transform-common:latest || true

# Verify installation
RUN ls /usr/share/confluent-hub-components/
