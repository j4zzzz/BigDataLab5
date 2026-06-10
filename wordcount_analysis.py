from pyspark.sql import SparkSession
from pyspark.sql.functions import col, explode, split, regexp_replace, lower, trim, length

spark = SparkSession.builder \
    .appName("WikipediaSpanishWordCountLab05") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

input_path = "hdfs:///datasets/lab05/eswiki-latest-pages-articles.txt"

print("\n>>> Cargando dataset desde HDFS...")
df = spark.read.text(input_path)

print(">>> Aplicando transformaciones y limpieza de texto...")
cleaned_df = df.withColumn("value", lower(col("value"))) \
               .withColumn("value", regexp_replace(col("value"), r"[^\sa-zñáéíóúü0-9]", " "))

words_df = cleaned_df.withColumn("word", explode(split(col("value"), r"\s+")))

words_df = words_df.filter(trim(col("word")) != "")

word_counts = words_df.groupBy("word").count().cache()

total_registros_brutos = word_counts.count()

print("\n" + "="*70)
print("             RESULTADOS DEL ANÁLISIS - WIKIPEDIA EN ESPAÑOL")
print("="*70)

print("\n[Consulta 1] Las 20 palabras más usadas (Top 20):")
word_counts.orderBy(col("count").desc()).show(20, truncate=False)

print("\n[Consulta 2] Frecuencia de términos específicos:")
terminos_especificos = ["peru", "lima", "hadoop", "software", "cluster"]

word_counts.filter(col("word").isin(terminos_especificos))\
           .orderBy(col("count").desc())\
           .show(truncate=False)

print("\n[Consulta 3] Top de palabras más largas (> 15 caracteres):")
word_counts.withColumn("longitud", length(col("word"))) \
           .filter(col("longitud") > 15) \
           .orderBy(col("longitud").desc(), col("count").desc()) \
           .show(20, truncate=False)

print("\n[Consulta 4] Total de palabras únicas procesadas en la Wikipedia en español:")
print(f" -> Cantidad de palabras únicas: {total_registros_brutos:,}")
print("="*70 + "\n")

word_counts.unpersist()
spark.stop()