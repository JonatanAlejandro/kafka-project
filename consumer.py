from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window
from pyspark.sql.types import StructType, StructField, IntegerType, FloatType, TimestampType
import logging

# 🔹 Configura logs
logging.getLogger("py4j").setLevel(logging.WARN)

# 🔹 Crear sesión Spark
spark = SparkSession.builder \
    .appName("KafkaSparkStreaming") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# 🔹 Esquema de datos
schema = StructType([
    StructField("sensor_id", IntegerType()),
    StructField("temperature", FloatType()),
    StructField("humidity", FloatType()),
    StructField("timestamp", TimestampType())
])

# 🔹 Leer desde Kafka (:contentReference[oaicite:0]{index=0})
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "sensor_data") \
    .load()

# 🔹 Parsear JSON
parsed_df = df.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

# 🔹 Agregación por ventana
windowed_stats = parsed_df.groupBy(
    window(col("timestamp"), "1 minute"),
    col("sensor_id")
).avg("temperature", "humidity")

# 🔹 Salida en consola (:contentReference[oaicite:1]{index=1})
query = windowed_stats.writeStream \
    .outputMode("complete") \
    .format("console") \
    .start()

query.awaitTermination()