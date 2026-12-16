from pyspark.sql import SparkSession

# create spark session
spark = (
    SparkSession.builder
    .appName("Log Analysis SQL")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# Read cleaned parquet data

cleaned_logs = spark.read.parquet("output/cleaned_logs")

# Display Sample Records

cleaned_logs.show(5,truncate = False)

# Display Schema

cleaned_logs.printSchema()

# Create Temporary SQL View

cleaned_logs.createOrReplaceTempView("web_logs")
print("Temporary View Created Successfully!")

# SQL Query

result = spark.sql("""
    select count(*) as total_records 
    from web_logs
""")

result.show()

# HTTP status requests

status_result = spark.sql("""
            select status_code,count(*) as total_requests
            from web_logs
            group by status_code
            order by total_requests desc
            """)
status_result.show()

# HTTPS Status Category Analysis

error_analysis = spark.sql("""
            select count(*) as total_requests,
            sum(case when status_code between 200 and 299
            then 1 else 0
            end) as successful_requests,
            sum(case when status_code between 300 and 399
            then 1 else 0
            end) as redirection_requests,
            sum(case when status_code between 400 and 499
            then 1 else 0
            end) as client_errors,
            sum(case when status_code between 500 and 599
            then 1 else 0
            end) as server_errors
            from web_logs
            """)
error_analysis.show()

endpoint_analysis = spark.sql("""
                select endpoint,count(*) as total_requests
                from web_logs
                group by endpoint
                order by total_requests desc
                limit 10
                """)
endpoint_analysis.show()

host_alaysis = spark.sql("""
            select host,count(*) as total_requests
            from web_logs
            group by host
            order by total_requests desc
            limit 10
""")
host_alaysis.show()

method_analysis = spark.sql("""
            select method,count(*) as total_requests
            from web_logs
            group by method
            order by total_requests desc
            """)
method_analysis.show()

hourly_requests = spark.sql("""
            select hour(timestamp) as request_hour,count(*) as total_requests
            from web_logs
            group by hour(timestamp)
            order by request_hour
""")
hourly_requests.show()

response_size_analysis = spark.sql("""
                select status_code,round(avg(response_size),2) as avg_response_size
                from web_logs
                group by status_code
                order by status_code
""")
response_size_analysis.show()

spark.stop()
