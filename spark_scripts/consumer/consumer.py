from pyspark.sql import SparkSession
from pyspark.sql.functions import expr, from_json, col, struct, to_json
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
from consumer_config import jdbc_options, checkpoint_dir, stock_data_schema

spark = SparkSession.builder.appName("KafkaPysparkConsumer").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")


kafka_stream_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", 'kafka:29092') \
    .option("subscribe", 'stock_data') \
    .option("startingOffsets", "latest") \
    .option('failOnDataLoss', 'false') \
    .load()

raw_data_df = kafka_stream_df.selectExpr('CAST(value AS STRING)') \
             .select(from_json(col("value"), stock_data_schema).alias("data")) \
             .select("data.*")

processed_df = raw_data_df.select(
    col("date").cast(TimestampType()).alias("date"),
    col("high").alias("high"),
    col("low").alias("low"),
    col("open").alias("open"),
    col("close").alias("close"),
    col("symbol").alias("symbol")
)



def write_to_postgres(batch_df, batch_id):
    
    
    batch_df.write \
        .format("jdbc") \
        .mode("append") \
        .options(**jdbc_options) \
        .save()

# Stream the data to PostgreSQL using foreachBatch
query = (processed_df.writeStream
         .foreachBatch(write_to_postgres)
         .option('checkpointLocation', checkpoint_dir)  # Checkpoint directory for fault tolerance
         .outputMode('append')
         .start()
)

query.awaitTermination()