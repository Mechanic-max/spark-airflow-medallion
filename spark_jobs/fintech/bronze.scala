import org.apache.spark.sql.functions.{current_timestamp, input_file_name}

val rawDir    = sys.env.getOrElse("RAW_DIR", "/opt/airflow/data/raw/fintech")
val bronzeDir = sys.env.getOrElse("BRONZE_DIR", "/opt/airflow/data/bronze/fintech")

try {
  val rawDF = spark.read.json(s"$rawDir/*.jsonl")

  val bronzeDF = rawDF
    .withColumn("bronze_ingested_at", current_timestamp())
    .withColumn("source_file", input_file_name())

  println(s"Bronze FinTech candles: ${bronzeDF.count()}")
  bronzeDF.printSchema()
  bronzeDF.show(5, truncate = false)

  bronzeDF.write.mode("overwrite").parquet(bronzeDir)
  println(s"Bronze layer written successfully to $bronzeDir")
  System.exit(0)
} catch {
  case e: Throwable =>
    e.printStackTrace()
    System.exit(1)
}
