from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum

# 🔹 Crear sesión Spark
spark = SparkSession.builder \
    .appName("SaludMentalAnalysis") \
    .getOrCreate()

# 🔹 Ruta del CSV convertido
csv_path = "/home/vboxuser/salud-mental-bigdata/data/salud_mental.csv"

# 🔹 Leer CSV
df = spark.read.csv(
    csv_path,
    header=True,
    inferSchema=True
)

print("=== COLUMNAS ===")
print(df.columns)

df.show(5)

# ===============================
# 🔹 LIMPIEZA
# ===============================

df = df.dropna()

# ===============================
# 📊 ANÁLISIS
# ===============================

# 🔹 Casos por diagnóstico
diagnostico_total = df.groupBy("diagnostico_ingreso") \
    .agg(sum("Total").alias("Total_Casos"))

print("\n=== 🧠 CASOS POR DIAGNÓSTICO ===")
diagnostico_total.orderBy(col("Total_Casos").desc()).show()

# 🔹 Distribución por edad (OJO con espacios)
edad_total = df.selectExpr(
    "sum(`Menor a 1`) as menor_a_1",
    "sum(`De 1 a 4`) as de_1_a_4",
    "sum(`De 5 a 9`) as de_5_a_9",
    "sum(`De 10 a 14`) as de_10_a_14",
    "sum(`De 15 a 19`) as de_15_a_19",
    "sum(`De 20 a 49`) as de_20_a_49",
    "sum(`De 50 a 64`) as de_50_a_64",
    "sum(`65 Y MAS`) as _65_y_mas"
)

print("\n=== 👥 DISTRIBUCIÓN POR EDAD ===")
edad_total.show()

# 🔹 Casos por año
casos_anio = df.groupBy("Año diagnóstico") \
    .agg(sum("Total").alias("Total_Casos"))

print("\n=== 📅 CASOS POR AÑO ===")
casos_anio.orderBy(col("Año diagnóstico")).show()

# ===============================
# 🏆 DIAGNÓSTICO MÁS FRECUENTE
# ===============================

top_diag = diagnostico_total.orderBy(col("Total_Casos").desc()).limit(1)

print("\n=== 🏆 DIAGNÓSTICO MÁS FRECUENTE ===")
top_diag.show()

top = top_diag.collect()[0]

print("\n🏆 RESULTADO FINAL:")
print(f"Diagnóstico más frecuente: {top['diagnostico_ingreso']}")
print(f"Total de casos: {top['Total_Casos']}")

# ===============================
# 📊 TOTAL GENERAL
# ===============================

print("\n=== 📊 TOTAL GENERAL ===")
df.agg(sum("Total").alias("Total_Global")).show()