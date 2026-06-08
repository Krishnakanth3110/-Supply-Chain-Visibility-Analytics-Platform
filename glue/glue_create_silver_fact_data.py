import sys
import json
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
args = getResolvedOptions(sys.argv, ["S3_INPUT_PATHS"])


sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init("create_silver_fact_data", args)

#s3_input_paths = args["S3_INPUT_PATHS"].split(",")
s3_input_paths = json.loads(args['S3_INPUT_PATHS'])

print(f"Processing files: {s3_input_paths}")

s3_map = {path.split('/')[4]: path for path in s3_input_paths}


df_customer = spark.read .option("header", "true") .option("inferSchema", "true").csv(s3_map.get('order_data'))
df_customer.show()



order_schema = '''
salesordernumber string,
salesorderlinenumber int,
createddate timestamp ,
processeddate timestamp ,
ordertype string,
quantity int,
unitprice double,
taxamount double,
customer_id int,
product_id int ,
supplier_id string ,
warehouse_id string ,
_corrupt_record string
'''

# Read all CSV files into a single DataFrame
#order_df = spark.read.option("header", "true").csv("s3://mar2025-training-bucket/scm/order_data/2025/03/21/orders_20250321.csv",inferSchema=True)
#order_df = spark.read.option("header", "true").csv("s3://mar2025-training-bucket/scm/order_data/2025/03/16/orders_20250316.csv",inferSchema=True)

from pyspark.sql import functions as F


df = spark.read.schema(order_schema).format("csv").options(header = True, mode = "PERMISSIVE", columnNameOfCorruptRecord = "_corrupt_record").load(s3_map.get('order_data'))
#df.show()
df=df.filter(F.col("_corrupt_record").isNull())
df.createOrReplaceTempView("salesorder")


from pyspark.sql import functions as F

query = f"""
SELECT 
    salesordernumber,
    CAST(quantity AS INTEGER) AS quantity,
    CAST(taxamount AS DECIMAL(7,4)) AS taxamount,
    CAST(unitprice AS DECIMAL(8,4)) AS unitprice,
    CAST(customer_id AS INTEGER) AS customer_id,
    CAST(product_id AS INTEGER) AS product_id,
    createddate,
    processeddate,
    supplier_id,
    warehouse_id,
    
    -- Data Quality Checks
    CASE
        WHEN quantity IS NULL OR quantity < 0 THEN 'Invalid quantity'
        WHEN taxamount IS NULL OR taxamount < 0 THEN 'Invalid tax amount'
        WHEN unitprice IS NULL OR unitprice < 0 THEN 'Invalid unit price'
        WHEN customer_id IS NULL THEN 'Missing customer ID'
        WHEN product_id IS NULL THEN 'Missing product ID'
        WHEN supplier_id IS NULL THEN 'Missing supplier_id'
        WHEN warehouse_id IS NULL THEN 'Missing warehouse_id'
        WHEN createddate IS NULL OR processeddate IS NULL THEN 'Missing date'
        WHEN processeddate < createddate THEN 'Invalid date order'
        ELSE 'Valid'
    END AS error_description,
    
    CASE
        WHEN quantity IS NULL OR quantity < 0 THEN 1
        WHEN taxamount IS NULL OR taxamount < 0 THEN 1
        WHEN unitprice IS NULL OR unitprice < 0 THEN 1
        WHEN customer_id IS NULL THEN 1
        WHEN product_id IS NULL THEN 1
        WHEN createddate IS NULL OR processeddate IS NULL THEN 1
        WHEN processeddate < createddate THEN 1
        ELSE 0
    END AS error_flag

FROM salesorder
"""
df_with_error_flags=spark.sql(query)
df_with_error_flags.show()
# Filter out records with error_flag as None (valid records)
valid_records_df = df_with_error_flags.filter(F.col("error_flag") ==0)
print(valid_records_df.count())
error_records_df = df_with_error_flags.filter(F.col("error_flag") == 1)
print(error_records_df.count())

from pyspark.sql.window import Window
from pyspark.sql.functions import row_number

# Define a window partitioned by keys to find duplicates
window_spec = Window.partitionBy("createddate", "customer_id", "product_id").orderBy("processeddate")

# Assign a row number and keep only the latest record
deduplicated_source_df = valid_records_df.withColumn("row_num", row_number().over(window_spec)).filter("row_num = 1").drop("row_num")


# Register temp views for SQL merge
deduplicated_source_df.createOrReplaceTempView("source")
deduplicated_source_df.count()





merge_query = """
MERGE INTO glue_catalog.scm_silver.fact_sales_order AS target
USING source AS source
ON target.createddate = source.createddate
AND target.customer_id = source.customer_id
AND target.product_id = source.product_id
WHEN MATCHED THEN 
    UPDATE SET *
WHEN NOT MATCHED THEN 
    INSERT * 
"""

spark.sql(merge_query).show()



job.commit()