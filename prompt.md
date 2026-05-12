curl -i -X POST -H "Accept:application/json" -H "Content-Type:application/json" localhost:8083/connectors/ -d '{
"name": "postgres-connector",
"config": {
"connector.class": "io.debezium.connector.postgresql.PostgresConnector",
"database.hostname": "postgres",
"database.port": "5432",
"database.user": "postgres",
"database.password": "postgres",
"database.dbname": "walletDB",
"topic.prefix": "cdc",
"schema.include.list": "public",
"table.include.list": "public.users,public.transactions",
"plugin.name": "pgoutput"
}
}'

<!-- to check for created postgres connect -->

curl -s -X GET localhost:8083/connectors/postgres-connector

<!-- connect snowflake sink -->

curl -i -X POST -H "Accept:application/json" -H "Content-Type:application/json" localhost:8083/connectors/ -d '{
"name": "walletdb-snowflake-sink",
"config": {
"connector.class": "com.snowflake.kafka.connector.SnowflakeSinkConnector",
"snowflake.ingestion.method": "SNOWPIPE_STREAMING",
"snowflake.topic2table.map": "cdc.public.users:users,cdc.public.transactions:transactions",
"snowflake.url.name": "fpchpfw-ib55196.snowflakecomputing.com:443",
"snowflake.private.key": "PRIVATE-key",
"snowflake.schema.name": "RAW",
"snowflake.database.name": "DIGITAL_WALLET",
"snowflake.role.name": "KAFKA_ROLE",
"snowflake.user.name": "KAFKA_USER",
"value.converter": "org.apache.kafka.connect.json.JsonConverter",
"key.converter": "org.apache.kafka.connect.storage.StringConverter",
"errors.log.enable": "true",
"topics": "cdc.public.users,cdc.public.transactions",
"value.converter.schemas.enable": "false",
"errors.tolerance": "none",
"snowflake.streaming.validate.compatibility.with.classic": "false"
}
}'
