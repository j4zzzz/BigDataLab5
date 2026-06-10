from pyspark.sql import SparkSession
from pyspark.sql.functions import col, explode, split, regexp_replace, lower, trim, input_file_name, element_at, collect_set

spark = SparkSession.builder \
    .appName("InvertedIndex_Wikipedia_Lab05") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print(">>> Leyendo documentos desde HDFS...")
df = spark.read.text("hdfs:///datasets/lab05/wikipedia_docs/doc_*")

df = df.withColumn("ruta_completa", input_file_name()) \
       .withColumn("doc_id", element_at(split(col("ruta_completa"), "/"), -1))

print(">>> Limpiando texto y separando palabras...")
cleaned_df = df.withColumn("value", lower(col("value"))) \
               .withColumn("value", regexp_replace(col("value"), r"[^\sa-zñáéíóúü0-9]", " "))

words_df = cleaned_df.withColumn("word", explode(split(col("value"), r"\s+")))
words_df = words_df.filter(trim(col("word")) != "")

print(">>> Construyendo el Índice Invertido...")
inverted_index = words_df.groupBy("word") \
                         .agg(collect_set("doc_id").alias("documentos"))

print("\n[Muestra del Índice Invertido para términos de prueba]")
terminos_prueba = ["peru", "lima", "hadoop", "software"]
inverted_index.filter(col("word").isin(terminos_prueba)).show(truncate=False)

print(">>> Guardando el índice en HDFS...")
inverted_index.write.mode("overwrite").json("hdfs:///datasets/lab05/inverted_index_output/")

spark.stop()