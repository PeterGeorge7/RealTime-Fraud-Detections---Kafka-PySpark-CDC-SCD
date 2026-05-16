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

    "plugin.name": "pgoutput",

    "transforms": "unwrap",

    "transforms.unwrap.type":
      "io.debezium.transforms.ExtractNewRecordState",

    "transforms.unwrap.drop.tombstones": "true",

    "transforms.unwrap.delete.handling.mode": "rewrite"

}
}'

<!-- update config -->

curl -X PUT http://localhost:8083/connectors/postgres-connector/config
-H "Content-Type: application/json"
-d '{
"connector.class": "io.debezium.connector.postgresql.PostgresConnector",
"database.hostname": "postgres",
"database.port": "5432",
"database.user": "postgres",
"database.password": "postgres",
"database.dbname": "walletDB",

    "topic.prefix": "cdc",

    "schema.include.list": "public",
    "table.include.list": "public.users,public.transactions",

    "plugin.name": "pgoutput",

    "transforms": "unwrap",

    "transforms.unwrap.type":
      "io.debezium.transforms.ExtractNewRecordState",

    "transforms.unwrap.drop.tombstones": "true",

    "transforms.unwrap.delete.handling.mode": "rewrite",
    "decimal.handling.mode": "double"
     }'

<!-- to check for created postgres connect -->

curl -s -X GET localhost:8083/connectors/postgres-connector

<!-- connect snowflake sink -->

curl -i -X POST -H "Accept:application/json" -H "Content-Type:application/json" localhost:8083/connectors/ -d '{
"name": "walletdb-snowflake-sink-pr",
"config": {
"connector.class": "com.snowflake.kafka.connector.SnowflakeSinkConnector",
"snowflake.ingestion.method": "SNOWPIPE_STREAMING",
"snowflake.topic2table.map": "cdc.public.users:users,cdc.public.transactions:transactions",
"snowflake.url.name": "icgemek-mf80351.snowflakecomputing.com:443",
"snowflake.private.key": "MIIEvAIBADANBgkqhkiG9w0BAQEFAASCBKYwggSiAgEAAoIBAQCobH1KipSuKVcWXkRfkMdesDy5zj82ZYOGX/6OX6SqxxVQsixiYxxPbTGk9tfMjJkqOAoVqrJXCEQr72hyEQ68z5o0xak7X8k39dDM/UrIlnmFagPTLVeGTZ/mmEHYv5HPSgGAn3daOARKWOoyi8RRLUvscuMEB88ZxF1Zq5hqCe7/LeufBYZV/eH9njEgkhKzm4cOQuHC1V4A2p+6Er/kDodZNNKs47BgBiwAeYBVtYhYXYub+AUnxJ7YyRsf+d5NhhFca04qHJDeXowo0VAC10EB7I6M5ApL+zjrCSBFU2r23KTt17XRxJ9RLA59X9Y32z1bDEdmRaEdAO34VwnPAgMBAAECggEAHbrc2PoiaaXZfhTQy+/CCahhZ8kM5ny/3Un3pMkkR5MR46c353woRKr5Pu3lxPEynj27Jfz2Mx+97OV7UdtJ9zFMPrF/gIAVhF/LZkv11fed5tuCZlYUI5xzM+C/itOyGN2u6zX6+v11YGxWluqOEmhFBS14fj8kox9C/S+pnVnvLFhE+8TSRm2+q8rpzCDGbTt5B11RRfCLap7/EnVbqvxVlbHH+GmD8bCk2f5SBekl6NKxh4SBqNFduxQIfOp2SOG5D603rODdaz5g4mBd/BcfMixu2J06CcOd3JioyUMQLhOYnz5ST5tfhMy44gAJUCkGc1lDTAV7qebO8u4tIQKBgQDYSoJMdDr5Tab1pGy+ppIHoqSI6ANuTKGFcVLrgFEtRt3sh6EKshqwe3XECQJn3tcCzGfNMW7D2gCSkfe5aMSUoOmQfhRaMvFRkm9CjVm9yPKqeoyuydPduNpRP+LDBuvxAOv+UbXV//v9qjiDTU/Xm2OdWaIk/2ximDEHdU6j4QKBgQDHWEK+sGv+EsXgSYj0XLX0NPAVLaRx6waeCWWQzx4llm3sPeySA35F3xXPar4j+jZjmfRMMT5EUTTRCdMKN+8Z3i4lpMlw4cTtTlnstDDT4k3C1fDc+9VrCMCKi3Xo5BOkSl4KmoSlaVHGBHah181yELFS90wAoGOXSsSphNVjrwKBgCaB/XjHKMjB/nu1bnbzCQS6/DgztoiotAkiB/VNvyYke9Zkv1M8KmxJTso8IGWF0xn4cnKh3mqYIYn22vfzoywjCfJjwBPfBf/T5mMe719Oq4WWk/16iXHsO1JD4Yd/b/pUg6+ftJQJI0AiUjVuSkzEqZOWJbwYjZ9wISqGxB2BAoGAYbrxrg9MQpntjRJAJJ03T2yMr7Vaw8bXza8Jrj78pqzjY0jQrJ0t0Q+X38KTSYwoEhiuXpRd1JyDamCIqJ/XhzUYJrhtUfw90aHyEEwfDCIMwZKlrZGBhiIaU1IgEneO8aLMDCLJGVdTEeOqTZpBTMTGSsiW6E+5w7iSRhGrlF0CgYBv9lzWgKLNATop7eTM0ckan33i3uqukf/WtsnPiZhvE+pcMnVCpH6ss41R7AJ+N/kTWtZ6deHbjKmDWp76w3vyDyNFIkINKQ/NdvjXAbZO5upGqsfRBefB28uR5pvHtG8KseNPshPyWrf+//U246ahn/0Xw14JpWwaqdNpGX0CYg==",
"snowflake.schema.name": "RAW",
"snowflake.database.name": "DIGITAL_WALLET",
"snowflake.role.name": "KAFKA_ROLE",
"snowflake.user.name": "KAFKA_USER",
"value.converter": "org.apache.kafka.connect.json.JsonConverter",
"key.converter": "org.apache.kafka.connect.storage.StringConverter",
"errors.log.enable": "true",
"topics": "cdc.public.users,cdc.public.transactions",
"value.converter.schemas.enable": "true",
"errors.tolerance": "none",
"snowflake.streaming.validate.compatibility.with.classic": "false",
"buffer.flush.time": "10",
"buffer.count.records": "100"
}
}'

docker exec -it spark-worker spark-submit /opt/spark/jobs/fraud_detector.py
