from pyspark.sql import SparkSession
from pyspark.sql.functions import col, hour, count, avg, round, desc, when

spark = SparkSession.builder \
    .appName("NYCTaxiAnalysis_2016_2020") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print(">>> Cargando dataset de NYC Taxi (2016-2020) desde HDFS...")
df = spark.read.parquet("hdfs:///datasets/nyc_taxi/*.parquet")

df_clean = df.filter((col("trip_distance") > 0) & (col("total_amount") > 0)).cache()

print("\n" + "="*70)
print("             ANÁLISIS DE NYC TAXI TRIPS (2016-2020)")
print("="*70)

total_trips = df_clean.count()
print(f"\n[Consulta 1] Total de viajes procesados: {total_trips:,}")

print("\n[Consulta 2] Promedio de distancia por viaje:")
df_clean.select(round(avg("trip_distance"), 2).alias("Distancia_Promedio_Millas")).show()

print("\n[Consulta 3] Top 5 horas de mayor tráfico:")
df_clean.withColumn("Hora", hour("tpep_pickup_datetime")) \
        .groupBy("Hora").agg(count("*").alias("Total_Viajes")) \
        .orderBy(desc("Total_Viajes")).show(5)

print("\n[Consulta 4] Frecuencia de métodos de pago:")
df_clean.groupBy("payment_type").agg(count("*").alias("Cantidad_Uso")) \
        .orderBy(desc("Cantidad_Uso")).show()

print("\n[Consulta 5] Top 10 viajes más costosos:")
df_clean.select("tpep_pickup_datetime", "trip_distance", "fare_amount", "tip_amount", "total_amount") \
        .orderBy(desc("total_amount")).show(10)

print("\n[Consulta Adicional A] Viajes sin propina por método de pago:")
df_clean.withColumn("sin_propina", when(col("tip_amount") == 0, 1).otherwise(0)) \
        .groupBy("payment_type") \
        .agg(
            count("*").alias("Total_Viajes"),
            round((sum("sin_propina") / count("*")) * 100, 2).alias("%_Sin_Propina")
        ).orderBy("payment_type").show()

print("\n[Consulta Adicional B] Tarifa promedio según cantidad de pasajeros:")
df_clean.filter(col("passenger_count") <= 6) \
        .groupBy("passenger_count") \
        .agg(round(avg("total_amount"), 2).alias("Tarifa_Promedio_$")) \
        .orderBy("passenger_count").show()

print("="*70 + "\n")

df_clean.unpersist()
spark.stop()