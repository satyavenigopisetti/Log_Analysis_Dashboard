from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Log Analysis")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


raw_logs = spark.read.text("data/access.log")

print("First 10 Records")
raw_logs.show(10, truncate = False)

print("Total Records:",raw_logs.count())

print("DataFrame Schema")
raw_logs.printSchema()

spark.stop()