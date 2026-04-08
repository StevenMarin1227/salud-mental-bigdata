from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, sum
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# 🔹 Crear sesión Spark
spark = SparkSession.builder \
    .appName("SaludMentalStreaming") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ===============================
# 🔹 ESQUEMA (ADAPTADO)
# ===============================

schema = StructType([
    StructField("diagnostico_ingreso", StringType()),
    StructField("grupo_etario", StringType()),
    StructField("casos", IntegerType()),
    StructField("anio_diagnostico", IntegerType()),
    StructField("timestamp", IntegerType())
])

# ===============================
# 🔹 LEER DESDE KAFKA
# ===============================

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "salud_mental_topic") \
    .load()

# ===============================
# 🔹 PARSEAR JSON
# ===============================

df_parsed = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")

# ===============================
# 📊 ANÁLISIS EN TIEMPO REAL
# ===============================

# 🔹 Casos por diagnóstico
result_diag = df_parsed.groupBy("diagnostico_ingreso") \
    .agg(sum("casos").alias("Total_Casos"))

# 🔹 Casos por grupo etario
result_edad = df_parsed.groupBy("grupo_etario") \
    .agg(sum("casos").alias("Total_Casos"))

# ===============================
# 🔹 SALIDA EN CONSOLA
# ===============================

query1 = result_diag.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .start()

query2 = result_edad.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .start()

# ===============================
# 🔹 EJECUCIÓN
# ===============================

spark.streams.awaitAnyTermination()