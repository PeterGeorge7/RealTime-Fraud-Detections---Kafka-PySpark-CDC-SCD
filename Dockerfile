FROM quay.io/debezium/connect:2.4
USER root
RUN mkdir -p /kafka/connect/snowflake && \
    curl -L -o /kafka/connect/snowflake/snowflake-kafka-connector.jar https://repo1.maven.org/maven2/com/snowflake/snowflake-kafka-connector/2.1.0/snowflake-kafka-connector-2.1.0.jar
USER kafka