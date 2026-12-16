
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, regexp_extract,try_to_timestamp,lit,expr,trim,to_date,year,month,dayofmonth,hour,sum as spark_sum,avg,max,min,when,lower

# Define RegEx pattern

pattern = r'^(\S+)\s+\S+\s+\S+\s+\[([^\]]+)\]\s+"(\S+)\s+(\S+)\s+(\S+)"\s+(\d{3})\s+(\S+)$'

# Create spark session
spark = (
    SparkSession.builder
    .appName("NASA Log Parsing")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# Load raw logs
raw_logs = spark.read.text("data/access.log")

# Extract all log fields

parsed_logs = (
    raw_logs
    .withColumn("host",regexp_extract(col("value"),pattern,1))
    .withColumn("timestamp",regexp_extract(col("value"),pattern,2))
    .withColumn("method",regexp_extract(col("value"),pattern,3))
    .withColumn("endpoint",regexp_extract(col("value"),pattern,4))
    .withColumn("protocol",regexp_extract(col("value"),pattern,5))
    .withColumn("status_code",regexp_extract(col("value"),pattern,6))
    .withColumn("response_size",regexp_extract(col("value"),pattern,7))
)

# Display Parsed Logs
parsed_logs.select(
    "host",
    "timestamp",
    "method",
    "endpoint",
    "protocol",
    "status_code",
    "response_size"
    ).show(10,truncate = False)

# Validate unmatched records

unmatched_logs = parsed_logs.filter(
    (col("host").isNull()) |
    (trim(col("host")) == "")
)
print("Total Records: ",raw_logs.count())
print("Unmatched Records: ",unmatched_logs.count())

# Type Casting(str --> int)

parsed_logs = (
    parsed_logs
    .withColumn("status_code",expr("try_cast(status_code as int)"))
    .withColumn("response_size",expr("try_cast(response_size as int)"))
    .withColumn("timestamp",try_to_timestamp(col("timestamp"),lit("dd/MMM/yyyy:HH:mm:ss Z")))
)
parsed_logs.printSchema()

# Counts nulls

def inspect_missing_values(df,column):
    missing_records = df.filter(col(column).isNull())
    print(f"\n Missing values in {column}: ")
    print("Count: ",missing_records.count())
    
    missing_records.select(
        "host",
        "timestamp",
        "method",
        "endpoint",
        "protocol",
        "status_code",
        "response_size"
    ).show(10,truncate = False)
    return missing_records

missing_host = inspect_missing_values(
    parsed_logs, "host"
)

missing_timestamp = inspect_missing_values(
    parsed_logs, "timestamp"
)

missing_method = inspect_missing_values(
    parsed_logs, "method"
)

missing_endpoint = inspect_missing_values(
    parsed_logs, "endpoint"
)

missing_protocol = inspect_missing_values(
    parsed_logs, "protocol"
)

missing_status_code = inspect_missing_values(
    parsed_logs, "status_code"
)

missing_response_size = inspect_missing_values(
    parsed_logs, "response_size"
)

parsed_logs.groupBy("status_code")\
.count()\
.orderBy("status_code")\
.show()

#invalid hosts,methods,endpoints,protocols

def inspect_invalid_values(df,column):
    invalid_records = df.filter(
        col(column).isNull() |(trim(col(column)) == "")
    )
    print(f"Invalid {column} records: ",invalid_records.count())
    return invalid_records

invalid_host = inspect_invalid_values(parsed_logs,"host")
invalid_method = inspect_invalid_values(parsed_logs,"method")
invalid_endpoint = inspect_invalid_values(parsed_logs,"endpoint")
invalid_protocol = inspect_invalid_values(parsed_logs,"protocol")

#invalid status codes
invalid_status_codes = parsed_logs.filter(
    (col("status_code").isNull()) |
    (col("status_code") < 100) |
    (col("status_code") > 599)
)
print("Invalid Status Code: ",invalid_status_codes.count())

#invalid response_size
invalid_response_size = (
    parsed_logs.filter(col("response_size") < 0)
)
print("Invalid response size: ",invalid_response_size.count())

#invalid timestamps
invalid_timestamps = (
    parsed_logs.filter(col("timestamp").isNull())
)
print("Invalid timestamps: ",invalid_timestamps.count())

# Data Cleaning
cleaned_logs = (
    parsed_logs.filter(
        col("host").isNotNull() &
        (trim(col("host")) != "") &
        col("timestamp").isNotNull() &
        col("method").isNotNull() &
        (trim(col("method")) != "") &
        col("endpoint").isNotNull() &
        (trim(col("endpoint")) != "") &
        col("protocol").isNotNull() &
        (trim(col("protocol")) != "") &
        col("status_code").between(100,599)
     )
)

cleaned_logs = (
    cleaned_logs
    .withColumn("request_date",to_date(col("timestamp")))
    .withColumn("year",year(col("timestamp")))
    .withColumn("month",month(col("timestamp")))
    .withColumn("day",dayofmonth(col("timestamp")))
    .withColumn("hour",hour(col("timestamp")))
)

print("DataFrame after time-based feature extraction:")
cleaned_logs.printSchema()

cleaned_logs.select(
    "timestamp",
    "request_date",
    "year",
    "month",
    "day",
    "hour"
).show(10, truncate=False)

# Hourly Traffic Analysis
hourly_traffic =(
    cleaned_logs
    .groupBy("hour")
    .count()
    .withColumnRenamed("count","total_requests")
    .orderBy("hour")
)

print("Hourly Traffic Analysis: ")
hourly_traffic.show(24)

# HTTP status code alaysis
status_analysis = (
    cleaned_logs
    .groupBy("status_code")
    .count()
    .withColumnRenamed("count","total_requests")
    .orderBy("status_code")
)

print("HTTP Status code distribution: ")
status_analysis.show()

# Success and error rate analysis
total_requests = cleaned_logs.count()

success_requests = (
    cleaned_logs
    .filter(col("status_code").between(200,299)).count()
)
client_errors = (
    cleaned_logs
    .filter(col("status_code").between(400,499)).count()
)
server_errors = (
    cleaned_logs
    .filter(col("status_code").between(500,599)).count()
)

success_rate = (success_requests / total_requests) * 100
error_rate = ((client_errors + server_errors) / total_requests) * 100

# Display results

print("\n Success and error rate analysis: ")
print("------------------------------------")
print("Total Requests: ",total_requests)
print("Successful Requests: ",success_requests)
print("Client Errors: ",client_errors)
print("Server Errors: ",server_errors)
print("Success Rate: ",round((success_rate),2),"%")
print("Error Rate: ",round(error_rate,2),"%")

# Top 10 most requested endpoints

top_endpoints = (
    cleaned_logs
    .groupBy("endpoint")
    .count()
    .withColumnRenamed("count","total_requests")
    .orderBy(col("total_requests").desc())
)
print("\n Top 10 Most Requested Endpoints: ")
top_endpoints.show(10,truncate = False)

# Top 10 Hosts by requests

top_hosts = (
    cleaned_logs
    .groupBy("host")
    .count()
    .withColumnRenamed("count","total_requests")
    .orderBy(col("total_requests").desc())
)
print("\n Top 10 Hosts by requests")
top_hosts.show(10,truncate = False)

# HTTP Method Distribution

method_analysis = (
    cleaned_logs
    .groupBy("method")
    .count()
    .withColumnRenamed("count","total_requests")
    .orderBy(col("total_requests").desc())
)
print("\n HTTP Method Distribution: ")
method_analysis.show(truncate = False)

# Data Transfer Analysis

transfer_analysis = cleaned_logs.agg(
    spark_sum("response_size").alias("total_bytes")
)

total_bytes = transfer_analysis.collect()[0]["total_bytes"]

total_mb = total_bytes / (1024 ** 2)
total_gb = total_bytes / (1024 ** 3)

print("\nData Transfer Analysis:")
print("-----------------------")
print("Total Bytes:", total_bytes)
print("Total MB:", round(total_mb, 2), "MB")
print("Total GB:", round(total_gb, 2), "GB")

# Daily traffic analysis

daily_traffic = (
    cleaned_logs
    .groupBy("request_date")
    .count()
    .withColumnRenamed("count","total_requests")
    .orderBy("request_date")
)
print("\n Daily Traffic Analysis: ")
daily_traffic.show(50,truncate = False)

# Busiest Day

busiest_day = daily_traffic.orderBy(col("total_requests").desc())
print("\n Busiest Day: ")
busiest_day.show(1,truncate = False)

# Quietest day
quietest_day = daily_traffic.orderBy(col("total_requests").asc())
print("\n Quietest Day: ")
quietest_day.show(1,truncate = False)

# Response Size Analysis

response_analysis = (
    cleaned_logs
    .agg(
        avg("response_size").alias("avg_response_size"),
        max("response_size").alias("maximum_response_size"),
        min("response_size").alias("minimum_response_size")
    )
)
print("\n Response Size Analysis: ")
response_analysis.show(truncate = False)

# HTTP status analysis

status_category = (
    cleaned_logs
    .withColumn(
        "status_category",
        when(col("status_code").between(200,299), "Success")
        .when(col("status_code").between(300,399), "Redirection")
        .when(col("status_code").between(400,499), "Client Error")
        .when(col("status_code").between(500,599), "Server Error")
    )
)
category_analysis = (
    status_category
    .groupBy("status_category")
    .count()
    .withColumnRenamed("count","total_requests")
    .orderBy(col("total_requests").desc())
)
print("\n HTTP Response Category Analysis: ")
category_analysis.show(truncate = False)

# File Type Analysis

file_type_analysis = (
    cleaned_logs
    .withColumn(
        "extracted_extension",
        lower(
            regexp_extract(
                col("endpoint"),
                r"\.([^.\/?]+)(?:\?.*)?$",
                1
            )
        )
    )
    .withColumn(
        "file_type",
        when(
            col("extracted_extension") == "",
            "No Extension"
        ).otherwise(col("extracted_extension"))
    )
)

file_type_counts = (
    file_type_analysis
    .groupBy("file_type")
    .count()
    .withColumnRenamed("count", "total_requests")
    .orderBy(col("total_requests").desc())
)

print("\nFile Type Distribution:")
file_type_counts.show(20, truncate=False)

# Unique Hosts Analysis

unique_hosts = cleaned_logs.select("host").distinct().count()
print("\n Unique Hosts: ",unique_hosts)

print("Original records: ",parsed_logs.count())
print("Cleaned records: ",cleaned_logs.count())
print("Removed records: ",parsed_logs.count() - cleaned_logs.count())

print("Cleaned DataFrame Schema:")
cleaned_logs.printSchema()
print("Sample Cleaned Records:")
cleaned_logs.show(10, truncate=False)

# Save Cleaned Data as Parquet

try:
    cleaned_logs.write \
        .mode("overwrite") \
        .parquet("output/cleaned_logs")

    print("Cleaned data saved successfully!")

except Exception as e:
    print("PARQUET WRITE ERROR:")
    print(type(e).__name__)
    print(str(e))

    raise

# Stop Spark Session
spark.stop()
