## Spark Streaming — Kafka to Spark Pipeline (Introduction Lab)

#
# Run it inside the Spark container with the Kafka connector:
#   docker exec spark spark-submit \
#       --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6 \
#       /app/spark_kafka_stream.py
#
# The Kafka connector is NOT bundled with Spark. It must be given to
# spark-submit with --packages: with spark-submit, the JVM is already started
# before this script runs, so setting "spark.jars.packages" in the builder
# below would be ignored.

import time

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, get_json_object

# Simulated processing time of each micro-batch (seconds)
PROCESSING_SECONDS = 5


def process_batch(batch_df, batch_id):
    """Called by Spark once per micro-batch (foreachBatch).

    batch_df is a regular (batch) DataFrame holding only this micro-batch.
    """
    print(f"=== Batch {batch_id}: {batch_df.count()} rows - processing... ===")
    # Simulate a slow treatment: while we wait, the producer keeps sending
    # and the messages pile up in Kafka for the next micro-batch.
    time.sleep(PROCESSING_SECONDS)
    batch_df.show(truncate=False)


def create_spark_session(app_name="KafkaSparkStreaming"):
    """Create and configure a SparkSession for Structured Streaming."""
    spark = (
        SparkSession.builder
        .appName(app_name)
        # Run locally inside the container, using all available cores
        .master("local[*]")
        # Small micro-batches -> few partitions (default 200 is far too many here)
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    # Hide the INFO logs so the streaming output stays readable
    spark.sparkContext.setLogLevel("WARN")
    return spark


def main():
    """
    Main entry point of the Spark Streaming application.
    """

    # TODO 2: Create a SparkSession
    spark = create_spark_session()
    print(f"Spark {spark.version} started - app: {spark.sparkContext.appName}")


    # TODO 3: Define Kafka connection parameters
    # Spark runs in its own container, so it reaches Kafka through the
    # Docker network name "kafka" and the INTERNAL listener (29092),
    # not through localhost:9092 (that one is for your PC).
    kafka_bootstrap_servers = "kafka:29092"
    kafka_topic = "transactions"

    # TODO 4: Read data from Kafka as a streaming DataFrame
    # readStream (not read) -> an unbounded DataFrame that grows as new
    # messages arrive. Nothing is read yet: Spark only builds a plan.
    kafka_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap_servers)
        .option("subscribe", kafka_topic)
        # Start from the oldest messages kept in the topic
        .option("startingOffsets", "earliest")
        .load()
    )

    # TODO 5: Inspect the schema of the streaming DataFrame
    print("Is this DataFrame a stream?", kafka_df.isStreaming)
    kafka_df.printSchema()


    # TODO 6: Convert the Kafka message value from bytes to string
    # key/value are binary: Kafka does not know what they contain.
    # CAST(... AS STRING) decodes the bytes as UTF-8 text.
    events_df = kafka_df.selectExpr(
        "CAST(key AS STRING) AS key",
        "CAST(value AS STRING) AS value",
        "partition",
        "offset",
        "timestamp",
    )
    events_df.printSchema()


    # TODO 7: Apply a simple transformation
    # "value" is one JSON string: Spark does not see "amount" on its own.
    # get_json_object extracts one field from the JSON text (as a string),
    # cast("double") turns it into a number so we can compare it with 100.
    amount_df = events_df.withColumn(
        "amount", get_json_object(col("value"), "$.amount").cast("double")
    )
    # Keep only the transactions above 100 (same filter() as in batch Spark)
    filtered_df = amount_df.filter(col("amount") > 100)



    # TODO 8: Write the streaming output
    # writeStream + start() launches a query: only now does Spark connect
    # to Kafka and begin processing micro-batches.
    # We start THREE independent queries on the same filtered stream,
    # one per sink. Each one reads Kafka and runs its own micro-batches.

    # 8a) Console: our own function on each micro-batch (prints the rows
    #     itself, after a simulated processing delay)
    console_query = (
        filtered_df.writeStream
        .queryName("console_sink")
        .foreachBatch(process_batch)
        # append: each micro-batch contains only the NEW rows
        .outputMode("append")
        .start()
    )

    # 8b) Memory: rows are stored in an in-memory table named after
    #     queryName, that we can query with SQL from this script.
    #     For debugging/demos only: everything stays in the driver's RAM.
    memory_query = (
        filtered_df.writeStream
        .queryName("high_transactions")
        .format("memory")
        .outputMode("append")
        .start()
    )

    # 8c) File: each micro-batch writes new JSON files in output/transactions
    #     (= ./output/transactions on your PC, thanks to the ./:/app volume).
    #     A file sink REQUIRES a checkpoint: Spark records there which Kafka
    #     offsets were already written, so a restart resumes where it stopped
    #     without duplicating or losing data.
    file_query = (
        filtered_df.writeStream
        .queryName("file_sink")
        .format("json")
        .option("path", "/app/output/transactions")
        .option("checkpointLocation", "/app/checkpoints/file_sink")
        .outputMode("append")
        .start()
    )

    # TODO 9: Keep the streaming query running
    # start() returns immediately. Instead of blocking on one query, the
    # driver loops: every 10 s it queries the memory table, to watch it grow
    # while the three queries keep running in the background.
    # Stop everything with Ctrl+C.
    try:
        while console_query.isActive and memory_query.isActive and file_query.isActive:
            time.sleep(10)
            print("=== Memory table 'high_transactions' ===")
            spark.sql(
                "SELECT COUNT(*) AS nb_rows, ROUND(SUM(amount), 2) AS total_amount "
                "FROM high_transactions"
            ).show()
    except KeyboardInterrupt:
        print("Ctrl+C received, stopping the queries...")

    # TODO 10: Gracefully stop the Spark session
    # Stop each query first (the file sink finishes its current batch and
    # its checkpoint stays consistent), then the session.
    for query in spark.streams.active:
        query.stop()
    spark.stop()



if __name__ == "__main__":
    main()
