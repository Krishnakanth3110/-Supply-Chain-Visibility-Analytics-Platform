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

# Debugging: Print extracted keys
print("Extracted keys:", s3_map.keys())
print(s3_map.get('customer_data'))


df_customer = spark.read .option("header", "true") .option("inferSchema", "true").csv(s3_map.get('customer_data'))
df_customer.show()


from pyspark.sql.functions import col, concat_ws, lit, current_timestamp
# Transform Data
df_transformed = df_customer.select(
    col("CustomerID").alias("customer_id").cast("int"),
    concat_ws(" ", col("FirstName"), col("LastName")).alias("customer_name"),
    col("EmailAddress").alias("email"),
    col("Phone").alias("phone"),
    col("City").alias("region"),
    col("CountryRegion").alias("country"),
    col("CompanyName").alias("customer_type"),
    lit("Bronze").alias("loyalty_status"),
    current_timestamp().alias("start_date"),
    lit(None).cast("timestamp").alias("end_date"),
    lit(True).alias("is_current"),
    current_timestamp().alias("created_at"),
    current_timestamp().alias("updated_at")
).withColumn("start_date", current_timestamp()) \
    .withColumn("end_date", lit(None).cast("timestamp")) \
    .withColumn("is_current", lit(True)) \
    .withColumn("created_at", current_timestamp()) \
    .withColumn("updated_at", current_timestamp())

from pyspark.sql import functions as F
from pyspark.sql.window import Window

window_spec = Window.partitionBy("customer_id").orderBy(F.desc("updated_at"))

new_customers_deduped = (
    df_transformed.withColumn("row_num", F.row_number().over(window_spec))
    .filter(F.col("row_num") == 1)
    .drop("row_num")
)

new_customers_deduped.createOrReplaceTempView("new_customers_deduped")
new_customers_deduped.count()

# Update
spark.sql("""
MERGE INTO glue_catalog.scm_silver.dim_customer AS target
USING new_customers_deduped AS source
ON target.customer_id = source.customer_id 
AND target.is_current = True  -- ✅ Move this inside ON condition

WHEN MATCHED AND (
    target.customer_name <> source.customer_name OR
    target.email <> source.email OR
    target.phone <> source.phone OR
    target.region <> source.region OR
    target.country <> source.country OR
    target.customer_type <> source.customer_type OR
    target.loyalty_status <> source.loyalty_status
) THEN
    UPDATE SET
        target.is_current = False,
        target.end_date = current_timestamp()

""")


# Insert
spark.sql("""
MERGE INTO glue_catalog.scm_silver.dim_customer AS target
USING new_customers_deduped AS source
ON target.customer_id = source.customer_id 
AND target.is_current = True  -- ✅ Move this inside ON condition

WHEN NOT MATCHED THEN
    INSERT (
        customer_id, customer_name, email, phone, region, country, 
        customer_type, loyalty_status, start_date, end_date, 
        is_current, created_at, updated_at
    )
    VALUES (
        source.customer_id, source.customer_name, source.email, source.phone, source.region, source.country,
        source.customer_type, source.loyalty_status, source.start_date, source.end_date,
        source.is_current, source.created_at, source.updated_at
    )

""")



df_product = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv(s3_map.get('product_data'))
df_product.show()
# Transform Data to Match Schema
df_transformed = df_product.select(
    col("ProductID").alias("product_id").cast("int"),
    col("Name").alias("product_name"),
    col("ProductCategoryID").alias("category"),
    col("ProductModelID").alias("sub_category"),
    lit("Unknown").alias("brand"),  # Default brand
    lit("Unknown").alias("supplier_id"),  # Default supplier
    col("ListPrice").alias("unit_price").cast("double"),
    col("StandardCost").alias("cost_price").cast("double"),
    col("SellStartDate").alias("sell_start_date").cast("timestamp"),
    col("ThumbnailPhotoFileName").alias("thumbnail_photo"),
    current_timestamp().alias("start_date"),
    lit(None).cast("timestamp").alias("end_date"),
    lit(True).alias("is_current"),
    current_timestamp().alias("created_at"),
    current_timestamp().alias("updated_at")
)

# Register as Temp View
df_transformed.createOrReplaceTempView("staging_product")


# Perform SCD Type 2 Using MERGE INTO
merge_query = """
MERGE INTO glue_catalog.scm_silver.dim_product AS target
USING staging_product AS source
ON target.product_id = source.product_id AND target.is_current = TRUE

WHEN MATCHED AND (
    target.product_name <> source.product_name OR
    target.category <> source.category OR
    target.sub_category <> source.sub_category OR
    target.unit_price <> source.unit_price OR
    target.cost_price <> source.cost_price
) 
THEN UPDATE SET 
    target.end_date = current_timestamp(),
    target.is_current = FALSE

WHEN NOT MATCHED THEN INSERT (
    product_id, product_name, category, sub_category, brand, supplier_id, 
    unit_price, cost_price, sell_start_date, thumbnail_photo,
    start_date, end_date, is_current, created_at, updated_at
) VALUES (
    source.product_id, source.product_name, source.category, source.sub_category, 
    source.brand, source.supplier_id, source.unit_price, source.cost_price, 
    source.sell_start_date, source.thumbnail_photo,
    source.start_date, source.end_date, source.is_current, source.created_at, source.updated_at
);

"""

# Execute the Merge Query
spark.sql(merge_query)


df_supplier= spark.read .option("header", "true") .option("inferSchema", "true") .csv(s3_map.get('supplier_data'))
df_supplier.show()

# Transform Data to Match Schema
staging_supplier = df_supplier.select(
    col("supplier_id"),
    col("supplier_name"),
    col("contact_name"),
    col("email"),
    col("phone"),
    col("address"),
    col("city"),
    col("state"),
    col("country"),
    col("postal_code"),
    col("business_category"),
    current_timestamp().alias("start_date"),
    lit(None).cast("timestamp").alias("end_date"),
    lit(True).alias("is_current"),
    col("created_at"),
    col("updated_at")
)

# Register as Temp View
#staging_supplier.createOrReplaceTempView("staging_supplier")

from pyspark.sql import functions as F
from pyspark.sql.window import Window

window_spec = Window.partitionBy("supplier_id").orderBy(F.desc("updated_at"))

staging_supplier_deduped = (
    staging_supplier.withColumn("row_num", F.row_number().over(window_spec))
    .filter(F.col("row_num") == 1)
    .drop("row_num")
)

staging_supplier_deduped.createOrReplaceTempView("staging_supplier_deduped")


query = f""" 
MERGE INTO glue_catalog.scm_silver.dim_supplier AS target
USING staging_supplier_deduped AS source
ON target.supplier_id = source.supplier_id AND target.is_current = TRUE

-- When there's a match and the supplier details are different
WHEN MATCHED AND (
    target.supplier_name <> source.supplier_name OR
    target.contact_name <> source.contact_name OR
    target.email <> source.email OR
    target.phone <> source.phone OR
    target.address <> source.address OR
    target.city <> source.city OR
    target.state <> source.state OR
    target.country <> source.country OR
    target.postal_code <> source.postal_code OR
    target.business_category <> source.business_category
) THEN 
    UPDATE SET 
        target.is_current = FALSE,  -- Mark the old record as not current
        target.end_date = current_timestamp()  -- Set the end date

-- When no match is found (new record), insert the new record
WHEN NOT MATCHED THEN 
    INSERT (
        supplier_id, supplier_name, contact_name, email, phone, address, 
        city, state, country, postal_code, business_category, 
        start_date, end_date, is_current, created_at, updated_at
    ) VALUES (
        source.supplier_id, source.supplier_name, source.contact_name, 
        source.email, source.phone, source.address, source.city, source.state, 
        source.country, source.postal_code, source.business_category, 
        source.start_date, source.end_date, source.is_current, 
        source.created_at, source.updated_at
    );
"""
spark.sql(query).show()



df_warehouse= spark.read .option("header", "true") .option("inferSchema", "true") .csv(s3_map.get('warehouse_data'))
df_warehouse.show()

from pyspark.sql.functions import col, lit, current_timestamp, to_timestamp

# Convert string timestamps to TIMESTAMP type
df_transformed = df_warehouse.select(
    col("warehouse_id"),
    col("warehouse_name"),
    col("location"),
    col("city"),
    col("state"),
    col("country"),
    col("postal_code"),
    col("capacity").cast("int"),
    current_timestamp().alias("start_date"),
    lit(None).cast("timestamp").alias("end_date"),
    lit(True).alias("is_current"),
    to_timestamp(col("created_at"), "yyyy-MM-dd HH:mm:ss").alias("created_at"),
    to_timestamp(col("updated_at"), "yyyy-MM-dd HH:mm:ss").alias("updated_at")
)

window_spec = Window.partitionBy("warehouse_id").orderBy(F.desc("updated_at"))

# Add a row number column and filter only the latest record per warehouse_id
df_deduped = df_transformed.withColumn("row_num", F.row_number().over(window_spec)) \
                         .filter(F.col("row_num") == 1) \
                         .drop("row_num")  # Drop the row_num column after filtering

# Register as Temp View for Merging
df_deduped.createOrReplaceTempView("staging_warehouse")


query = f"""WITH updated_records AS (
    SELECT 
        warehouse_id, 
        warehouse_name, 
        location, 
        city, 
        state, 
        country, 
        postal_code, 
        capacity, 
        current_timestamp() AS start_date, 
        NULL AS end_date, 
        TRUE AS is_current,
        current_timestamp() AS created_at,
        current_timestamp() AS updated_at
    FROM staging_warehouse
)

MERGE INTO glue_catalog.scm_silver.dim_warehouse AS target
USING updated_records AS source
ON target.warehouse_id = source.warehouse_id
AND target.is_current = TRUE

WHEN MATCHED AND target.location <> source.location THEN 
    UPDATE SET 
        is_current = FALSE, 
        end_date = current_timestamp()

WHEN NOT MATCHED THEN 
    INSERT (warehouse_id, warehouse_name, location, city, state, country, postal_code, capacity, start_date, end_date, is_current, created_at, updated_at)
    VALUES (source.warehouse_id, source.warehouse_name, source.location, source.city, source.state, source.country, source.postal_code, source.capacity, source.start_date, source.end_date, source.is_current, source.created_at, source.updated_at);


"""
spark.sql(query)


spark.sql("SELECT * FROM glue_catalog.scm_silver.dim_customer ").show()

job.commit()