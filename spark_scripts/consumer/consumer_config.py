from pyspark.sql.types import StructType, StructField, StringType
import os


checkpoint_dir = "/tmp/checkpoint/kafka_to_postgres" 
if not os.path.exists(checkpoint_dir):
  os.makedirs(checkpoint_dir)

# --- Database Connection Parameters ---
PG_URL = "jdbc:postgresql://postgres/postgres"
PG_USER = "user"
PG_PASSWORD = "password"
PG_DRIVER = "org.postgresql.Driver"

# Base JDBC options used for both reading and writing
jdbc_options = {
    "url": PG_URL,
    "user": PG_USER,
    "password": PG_PASSWORD,
    "driver": PG_DRIVER,
    "dbtable": "stock_prices"
}



stock_data_schema = StructType([
  StructField("date", StringType()), 
  StructField("high", StringType()),
  StructField("low", StringType()),
  StructField("open", StringType()),
  StructField("close", StringType()),
  StructField("symbol", StringType())
])