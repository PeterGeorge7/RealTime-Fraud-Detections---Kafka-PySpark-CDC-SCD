from pyspark.sql import SparkSession
import pyspark.sql.functions as sf
from pyspark.sql.types import (
    StringType,
    StructType,
    StructField,
    IntegerType,
    DoubleType,
)
import psycopg2 as pg
from psycopg2 import OperationalError
from datetime import datetime, timezone

spark = SparkSession.builder.appName("fraud_detect").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "broker:9092")
    .option("subscribe", "cdc.public.transactions")
    .load()
)

transaction_schema = StructType(
    [
        StructField("__deleted", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("status", StringType(), True),
        StructField("transaction_date", StringType(), True),
        StructField("transaction_up_date", StringType(), True),
        StructField("transaction_id", StringType(), True),
        StructField("transaction_region", StringType(), True),
        StructField("user_trans_recieve", StringType(), True),
        StructField("user_trans_send", StringType(), True),
        StructField("status_description", StringType(), True),
    ]
)

clean_df = (
    df.selectExpr("CAST(value AS STRING)")
    .withColumn("payload_json", sf.get_json_object(sf.col("value"), "$.payload"))
    .withColumn("parsed_data", sf.from_json("payload_json", schema=transaction_schema))
    .select("parsed_data.*")
    .filter(sf.col("transaction_id").isNotNull())
    .filter(sf.col("status") == "PENDING")
)
clean_df_status = (
    clean_df.withColumn(
        "status", sf.expr("CASE WHEN amount > 8000 THEN 'REJECTED' ELSE 'ACCEPTED' END")
    )
    .withColumn(
        "status_description",
        sf.expr(
            "CASE WHEN amount > 8000 THEN 'amount more than limits' ELSE 'Successful transaction' END"
        ),
    )
    .withColumn(
        "transaction_up_date",
        sf.date_format(
            sf.to_utc_timestamp(sf.current_timestamp(), "UTC"),
            "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'",
        ),
    )
)


def update_postgres(batch_df, batch_id):
    records = batch_df.collect()

    if not records:
        return

    config = {
        "host": "postgres",  # Docker service name
        "port": 5432,  # Internal Docker port
        "user": "postgres",
        "password": "postgres",
        "dbname": "walletDB",
    }

    try:
        conn = pg.connect(**config)
        cur = conn.cursor()

        for row in records:
            update_query = """
            UPDATE transactions
            SET status = %s, status_description = %s, transaction_up_date= %s
            WHERE transaction_id = %s
            """
            cur.execute(
                update_query,
                (
                    row.status,
                    row.status_description,
                    row.transaction_up_date,
                    row.transaction_id,
                ),
            )

        conn.commit()
        cur.close()
        conn.close()
        print(
            f"Batch {batch_id} SUCCESS: Updated {len(records)} records in Postgres, details: {[(row.transaction_id, row.status) for row in records]}"
        )
    except OperationalError as e:
        print(f"Batch {batch_id} FAILED - Database Connection Error: {e}")
    except Exception as e:
        print(f"Batch {batch_id} FAILED - General Error: {e}")


query = (
    clean_df_status.writeStream.outputMode("append")
    .foreachBatch(update_postgres)
    .option("checkpointLocation", "/opt/spark/checkpoints/fraud_detector")
    .start()
)

query.awaitTermination()

# config = {
#     "host": "localhost",
#     "port": 5435,
#     "user": "postgres",
#     "password": "postgres",
#     "dbname": "walletDB",
# }
# try:
#     conn = pg.connect(**config)
#     cur = conn.cursor()

# except OperationalError as e:
#     print(f"Error connectiong DB: {e}")
#     raise
# except KeyboardInterrupt as k:
#     print("Keyboard Interrupt happend.")


# query = (
#     clean_df.writeStream.outputMode("append")
#     .format("console")
#     .option("truncate", "false")
#     .start()
# )

# query.awaitTermination()
