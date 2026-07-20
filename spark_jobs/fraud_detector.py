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
from psycopg2.extras import execute_batch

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
    .filter(sf.col("status") == "PENDING")
    .filter(sf.col("transaction_id").isNotNull())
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

        transaction_updates = []
        sender_updates = []
        reciever_updates = []

        for row in records:
            transaction_updates.append(
                (
                    row.status,
                    row.status_description,
                    row.transaction_up_date,
                    row.transaction_id,
                )
            )

            if row.status == "ACCEPTED":
                sender_updates.append(
                    (row.amount, row.transaction_up_date, row.user_trans_send)
                )
                reciever_updates.append(
                    (row.amount, row.transaction_up_date, row.user_trans_recieve)
                )

        txn_query = """
                    UPDATE transactions
                    SET status = %s, status_description = %s, transaction_up_date = %s
                    WHERE transaction_id = %s
                    """

        sender_query = """
                        UPDATE users
                        SET account_amount = account_amount - %s, account_updated_at = %s
                        WHERE user_id = %s
                        """

        receiver_query = """
                        UPDATE users
                        SET account_amount = account_amount + %s, account_updated_at = %s
                        WHERE user_id = %s
                        """

        if transaction_updates:
            execute_batch(cur, txn_query, transaction_updates)

        if sender_updates:
            execute_batch(cur, sender_query, sender_updates)

        if reciever_updates:
            execute_batch(cur, receiver_query, reciever_updates)

        conn.commit()
        cur.close()
        conn.close()

        print(
            f"Batch {batch_id} SUCCESS: Bulk Updated {len(records)} transactions in Postgres, details: {[(row.transaction_id, row.status) for row in records]}"
        )
    except OperationalError as e:
        print(f"Batch {batch_id} FAILED - Database Connection Error: {e}")
        raise e
    except Exception as e:
        print(f"Batch {batch_id} FAILED - General Error: {e}")
        raise e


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
