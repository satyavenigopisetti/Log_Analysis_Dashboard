# Large-Scale Web Server Log Analysis using PySpark

## Project Overview

This project focuses on analyzing large-scale web server access logs using **Python, PySpark, SQL, and Power BI**.

The objective is to process raw web server log data, extract meaningful information, perform large-scale data analysis, identify website traffic patterns, and monitor HTTP request and error statistics through an interactive Power BI dashboard.

The project demonstrates an end-to-end data analytics workflow, starting from raw log ingestion and parsing to data cleaning, transformation, analytical queries, Parquet storage, and interactive visualization.

## Objectives

- Process large volumes of raw web server log data using PySpark.
- Extract important information from unstructured log records.
- Clean and transform the data for analysis.
- Analyze HTTP status codes, request methods, website traffic, and response sizes.
- Identify frequently accessed endpoints and active hosts.
- Perform analytical queries using Spark SQL.
- Store processed data in Parquet format.
- Develop an interactive Power BI dashboard to visualize key insights.

## Technologies Used

Technology                        Purpose                                  

Python        ------>      Data processing and scripting            
PySpark       ------>      Large-scale data processing and analysis 
Spark SQL     ------>      Analytical queries                       
Power BI      ------>      Interactive dashboard and visualization  
Parquet       ------>      Processed data storage                   
Git & GitHub  ------>      Version control and project hosting      

## Dataset

The project uses a publicly available web server access log dataset.

**Dataset details:**
- Raw dataset size: Approximately 168 MB.
- Original records: 1,569,898.
- Cleaned records: 1,567,133.
- Removed invalid records: 2,765.

The dataset contains information such as:
- Host/IP address
- Timestamp
- HTTP request method
- Requested endpoint
- HTTP protocol
- HTTP status code
- Response size

## Project Workflow

The project follows these steps:

1. **Data Ingestion:** Load raw web server access logs using PySpark.
2. **Log Parsing:** Extract structured fields using regular expressions.
3. **Data Cleaning:** Handle invalid and unmatched records and convert fields into appropriate data types.
4. **Data Transformation:** Create additional date-related columns such as year, month, day, and hour.
5. **Data Analysis:** Perform aggregations and analyze traffic patterns, HTTP status codes, request methods, endpoints, hosts, and response sizes.
6. **Spark SQL Analysis:** Execute analytical SQL queries on the processed data.
7. **Data Storage:** Export cleaned data into Parquet format.
8. **Dashboard Development:** Build an interactive Power BI dashboard to present the analytical results.

## Key Analysis and Insights

The project processed approximately 1.57 million valid web server log records.

### Data Processing Summary

| Metric           | Value     |

| Original Records | 1,569,898 |
| Cleaned Records  | 1,567,133 |
| Removed Records  | 2,765     |
| Unique Hosts     | 74,959    |

### HTTP Status Code Analysis

| HTTP Status Code | Description              | Requests  |

| 200              | Successful               | 1,396,457 |
| 302              | Redirection              | 26,422    |
| 304              | Not Modified             | 134,138   |
| 403              | Forbidden                | 171       |
| 404              | Not Found                | 9,915     |
| 500              | Internal Server Error    | 3         |
| 501              | Not Implemented          | 27        |

### Important Findings

- Approximately 89.11% of requests resulted in successful responses.
- Redirection requests accounted for 160,560 records.
- Client error requests accounted for 10,086 records.
- Server error requests accounted for 30 records.
- The overall error rate was approximately 0.65%.
- GET was the most frequently used HTTP request method, with 1,563,057 requests.
- The busiest recorded date was August 31, 1995, with 95,493 requests.
- The total response data transferred was approximately 24.95 GB.

## Power BI Dashboard

An interactive Power BI dashboard was developed to monitor website traffic and understand request behavior.

The dashboard contains **four report pages, ten charts, and five KPI cards**.

### 1. Overview
- Total Requests
- Successful Requests
- Redirection Requests
- Client Error Requests
- Server Error Requests
- HTTP Status Distribution
- Daily Website Traffic Trend

### 2. Traffic Analysis
- Top 10 Requested Endpoints
- Top 10 Active Hosts
- Hourly Website Traffic Analysis

### 3. Error Analysis
- Error Requests by HTTP Status Code
- Daily Error Request Trend
- Average Response Size by HTTP Status

### 4. Request Analysis
- HTTP Request Methods Distribution
- Hourly Average Response Size

The dashboard also includes page navigation and interactive filtering to make exploring the results easier.

## Project Structure

```text
log_analysis_dashboard/
│
├── Data/
│   └── access.log
│
├── src/
│   ├── load_data.py
│   └── parse_logs.py
│
├── sql/
│   └── sql_analysis.sql
│
├── output/
│   └── cleaned_logs/
│
├── dashboard/
│   └── log_analysis_dashboard.pbix
│
├── requirements.txt
│
└── README.md
```

*Note: The structure above represents the intended organization. Adjust filenames if your actual files use different names.*

## How to Run the Project

### Prerequisites

Install the following before running the project:

- Python
- Java Development Kit (JDK)
- Apache Spark / PySpark
- Power BI Desktop

### Step 1: Clone the Repository

```bash
git clone <YOUR_GITHUB_REPOSITORY_URL>
```

### Step 2: Navigate to the Project Folder

```bash
cd log_analysis_dashboard
```

### Step 3: Install Dependencies

```bash
pip install -r requirements.txt
```

### Step 4: Add the Dataset

Place the web server access log file inside the `Data/` directory.

Ensure the input path in the Python scripts matches the dataset location.

### Step 5: Run the Data Loading Script

```bash
python -u src/load_data.py
```

### Step 6: Run the Log Parsing Script

```bash
python -u src/parse_logs.py
```

### Step 7: Perform SQL Analysis

Run the analytical queries from the SQL analysis file using the processed data and the appropriate Spark SQL environment.

### Step 8: Open the Power BI Dashboard

Open the `.pbix` file from the `dashboard/` directory in Power BI Desktop.

If you regenerate the processed data, update the dashboard's data source path as required.

## Skills Demonstrated

- Python Programming
- PySpark Data Processing
- Data Cleaning and Transformation
- Regular Expressions
- Spark SQL
- Data Aggregation and Analysis
- Parquet Data Storage
- Power BI Dashboard Development
- Data Visualization
- Analytical Problem Solving

## Conclusion

This project demonstrates how large-scale web server logs can be transformed into structured data and meaningful analytical insights using Python and PySpark.

By combining distributed data processing, SQL-based analysis, and Power BI visualization, the project provides an end-to-end approach to understanding website traffic, HTTP request patterns, server responses, and error behavior.

