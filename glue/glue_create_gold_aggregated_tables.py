import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

args = getResolvedOptions(sys.argv, ["JOB_NAME"])


sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)


query = f""" SELECT 
    c.customer_name,
    p.product_name,
    s.supplier_name,
    w.warehouse_name,
    DATE(f.createddate) AS sale_date,
    SUM(f.quantity) AS total_quantity_sold,
    SUM(f.quantity * f.unitprice) AS total_sales_amount,
    SUM(f.taxamount) AS total_tax_collected
FROM glue_catalog.scm_silver.fact_sales_order AS f
LEFT JOIN glue_catalog.scm_silver.dim_customer AS c
    ON f.customer_id = c.customer_id
LEFT JOIN glue_catalog.scm_silver.dim_product AS p
    ON f.product_id = p.product_id
LEFT JOIN glue_catalog.scm_silver.dim_supplier AS s
    ON f.supplier_id = s.supplier_id
LEFT JOIN glue_catalog.scm_silver.dim_warehouse AS w
    ON f.warehouse_id = w.warehouse_id
GROUP BY 
    c.customer_name, 
    p.product_name, 
    s.supplier_name, 
    w.warehouse_name, 
    DATE(f.createddate)
ORDER BY total_sales_amount DESC;

"""
df_sales_summary=spark.sql(query)
df_sales_summary.createOrReplaceTempView("sales_summary_updates")
df_sales_summary.show()

# Perform MERGE INTO using Iceberg SQL
spark.sql("""
    MERGE INTO glue_catalog.scm_gold.fact_sales_summary target
    USING sales_summary_updates source
    ON target.customer_name = source.customer_name
        AND target.product_name = source.product_name
        AND target.supplier_name = source.supplier_name
        AND target.warehouse_name = source.warehouse_name
        AND target.sale_date = source.sale_date
    WHEN MATCHED THEN
        UPDATE SET
            target.total_quantity_sold = source.total_quantity_sold,
            target.total_sales_amount = source.total_sales_amount,
            target.total_tax_collected = source.total_tax_collected
    WHEN NOT MATCHED THEN
        INSERT *
""")

### Summary By Country
spark.sql(f"""
MERGE INTO glue_catalog.scm_gold.fact_sales_summary_by_country AS tgt
USING (
    SELECT 
        c.country,
        SUM(f.quantity * f.unitprice) AS total_sales_amount,
        SUM(f.quantity) AS total_quantity_sold,
        COUNT(DISTINCT f.salesordernumber) AS total_orders,
        CURRENT_TIMESTAMP() AS last_updated
    FROM glue_catalog.scm_silver.fact_sales_order AS f
    LEFT JOIN glue_catalog.scm_silver.dim_customer AS c
        ON f.customer_id = c.customer_id
    GROUP BY c.country
) AS src
ON tgt.country = src.country
WHEN MATCHED THEN 
    UPDATE SET 
        tgt.total_sales_amount = src.total_sales_amount,
        tgt.total_quantity_sold = src.total_quantity_sold,
        tgt.total_orders = src.total_orders,
        tgt.last_updated = src.last_updated
WHEN NOT MATCHED THEN 
    INSERT (country, total_sales_amount, total_quantity_sold, total_orders, last_updated)
    VALUES (src.country, src.total_sales_amount, src.total_quantity_sold, src.total_orders, src.last_updated);

""")

### Summary By Supplier Daily 
spark.sql(f"""
MERGE INTO glue_catalog.scm_gold.fact_sales_summary_by_supplier_daily AS tgt
USING (
    SELECT 
        DATE(f.createddate) AS sales_date,
        s.supplier_id,
        s.supplier_name,
        SUM(f.quantity * f.unitprice) AS total_sales_amount,
        SUM(f.quantity) AS total_quantity_sold,
        COUNT(DISTINCT f.salesordernumber) AS total_orders,
        CURRENT_TIMESTAMP() AS last_updated
    FROM glue_catalog.scm_silver.fact_sales_order AS f
    LEFT JOIN glue_catalog.scm_silver.dim_supplier AS s
        ON f.supplier_id = s.supplier_id
    GROUP BY DATE(f.createddate), s.supplier_id, s.supplier_name
) AS src
ON tgt.sales_date = src.sales_date AND tgt.supplier_id = src.supplier_id
WHEN MATCHED THEN 
    UPDATE SET 
        tgt.total_sales_amount = src.total_sales_amount,
        tgt.total_quantity_sold = src.total_quantity_sold,
        tgt.total_orders = src.total_orders,
        tgt.last_updated = src.last_updated
WHEN NOT MATCHED THEN 
    INSERT (sales_date, supplier_id, supplier_name, total_sales_amount, total_quantity_sold, total_orders, last_updated)
    VALUES (src.sales_date, src.supplier_id, src.supplier_name, src.total_sales_amount, src.total_quantity_sold, src.total_orders, src.last_updated);


""")

### Summary By Supplier Monthly 
spark.sql(f"""
MERGE INTO glue_catalog.scm_gold.fact_sales_summary_by_supplier_monthly AS tgt
USING (
    SELECT 
        DATE_FORMAT(f.createddate, 'yyyy-MM') AS sales_month,
        s.supplier_id,
        s.supplier_name,
        SUM(f.quantity * f.unitprice) AS total_sales_amount,
        SUM(f.quantity) AS total_quantity_sold,
        COUNT(DISTINCT f.salesordernumber) AS total_orders,
        CURRENT_TIMESTAMP() AS last_updated
    FROM glue_catalog.scm_silver.fact_sales_order AS f
    LEFT JOIN glue_catalog.scm_silver.dim_supplier AS s
        ON f.supplier_id = s.supplier_id
    GROUP BY DATE_FORMAT(f.createddate, 'yyyy-MM'), s.supplier_id, s.supplier_name
) AS src
ON tgt.sales_month = src.sales_month AND tgt.supplier_id = src.supplier_id
WHEN MATCHED THEN 
    UPDATE SET 
        tgt.total_sales_amount = src.total_sales_amount,
        tgt.total_quantity_sold = src.total_quantity_sold,
        tgt.total_orders = src.total_orders,
        tgt.last_updated = src.last_updated
WHEN NOT MATCHED THEN 
    INSERT (sales_month, supplier_id, supplier_name, total_sales_amount, total_quantity_sold, total_orders, last_updated)
    VALUES (src.sales_month, src.supplier_id, src.supplier_name, src.total_sales_amount, src.total_quantity_sold, src.total_orders, src.last_updated);


""")




job.commit()