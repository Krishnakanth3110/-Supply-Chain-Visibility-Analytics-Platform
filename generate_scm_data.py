import pymysql
import pandas as pd
import numpy as np
import os
import shutil
import boto3
import glob
from faker import Faker
from datetime import datetime, timedelta

def fetch_customer_data(output_file):
    sourcedbconn = {
        'user': 'mysqluser',
        'password': '*7E567C9DC06217268D72D52BABCA14EAB8993ACF',
        'host': '104.237.2.219',
        'port': 5340,
        'database': 'retail-sales'
    }
    
    conn = pymysql.connect(
        host=sourcedbconn['host'],
        user=sourcedbconn['user'],
        password=sourcedbconn['password'],
        database=sourcedbconn['database'],
        port=sourcedbconn['port']
    )
    
    try:
        df = pd.read_sql("SELECT * FROM Customer", conn)
    finally:
        conn.close()
    
    os.makedirs("output", exist_ok=True)
    df.to_csv(output_file, index=False)
    return df

def clean_output_folder(output_dir: str):
    """Remove all old files from the specified output directory."""
    if os.path.exists(output_dir):
        old_files = glob.glob(os.path.join(output_dir, "*"))
        for file in old_files:
            os.remove(file)
    else:
        os.makedirs(output_dir)

def fetch_product_data(output_file):
    df = pd.read_csv("data/products.csv")
    os.makedirs("output", exist_ok=True)
    df.to_csv(output_file, index=False)
    return df

def generate_supplier_data(num_records, output_file):
    fake = Faker()
    np.random.seed(42)
    supplier_ids = [f"SUP{str(i).zfill(4)}" for i in range(1, num_records + 1)]
    supplier_names = [fake.company() for _ in range(num_records)]
    contact_names = [fake.name() for _ in range(num_records)]
    emails = [fake.email() for _ in range(num_records)]
    phones = [fake.phone_number() for _ in range(num_records)]
    addresses = [fake.street_address() for _ in range(num_records)]
    cities = [fake.city() for _ in range(num_records)]
    states = [fake.state() for _ in range(num_records)]
    countries = [fake.country() for _ in range(num_records)]
    postal_codes = [fake.zipcode() for _ in range(num_records)]
    business_categories = np.random.choice(
        ['Electronics', 'Furniture', 'Apparel', 'Food & Beverages', 'Automobile', 'Pharmaceutical'],
        num_records
    )
    
    df = pd.DataFrame({
        "supplier_id": supplier_ids,
        "supplier_name": supplier_names,
        "contact_name": contact_names,
        "email": emails,
        "phone": phones,
        "address": addresses,
        "city": cities,
        "state": states,
        "country": countries,
        "postal_code": postal_codes,
        "business_category": business_categories,
        "created_at": pd.Timestamp.now(),
        "updated_at": pd.Timestamp.now()
    })
    os.makedirs("output", exist_ok=True)
    df.to_csv(output_file, index=False)
    
    return df

def generate_warehouse_data(num_records, output_file):
    fake = Faker()
    np.random.seed(42)
    warehouse_ids = [f"WH{str(i).zfill(3)}" for i in range(1, num_records + 1)]
    warehouse_names = [f"Warehouse_{i}" for i in range(1, num_records + 1)]
    locations = [fake.address() for _ in range(num_records)]
    cities = [fake.city() for _ in range(num_records)]
    states = [fake.state() for _ in range(num_records)]
    countries = [fake.country() for _ in range(num_records)]
    postal_codes = [fake.zipcode() for _ in range(num_records)]
    capacities = np.random.randint(500, 5000, num_records)  # Random storage capacity

    df = pd.DataFrame({
        "warehouse_id": warehouse_ids,
        "warehouse_name": warehouse_names,
        "location": locations,
        "city": cities,
        "state": states,
        "country": countries,
        "postal_code": postal_codes,
        "capacity": capacities,
        "created_at": pd.Timestamp.now(),
        "updated_at": pd.Timestamp.now()
    })

    os.makedirs("output", exist_ok=True)
    df.to_csv(output_file, index=False)

    return df

def generate_sales_orders(num_records, output_file, customer_ids, product_ids, supplier_ids, warehouse_ids):
    np.random.seed(42)
    salesordernumber = ["SO" + str(np.random.randint(40000, 140000)) for _ in range(num_records)]
    salesorderlinenumber = np.random.randint(1, 6, num_records)
    created_dates = pd.to_datetime("2024-09-01") + pd.to_timedelta(np.random.randint(0, 100, num_records), unit='D')
    processed_dates = created_dates + pd.to_timedelta(3, unit='D')
    order_types = np.random.choice(["M", "H", "L"], size=num_records, p=[0.33, 0.33, 0.34])
    quantity = np.random.randint(1, 6, num_records)
    unitprice = np.random.uniform(100, 1000, num_records)
    taxamount = unitprice * 0.08
    
    customer_ids_sampled = np.random.choice(customer_ids, num_records)
    product_ids_sampled = np.random.choice(product_ids, num_records)
    supplier_ids_sampled = np.random.choice(supplier_ids, num_records)
    warehouse_ids_sampled = np.random.choice(warehouse_ids, num_records)
    
    df = pd.DataFrame({
        "salesordernumber": salesordernumber,
        "salesorderlinenumber": salesorderlinenumber,
        "createddate": created_dates,
        "processeddate": processed_dates,
        "ordertype": order_types,
        "quantity": quantity,
        "unitprice": unitprice,
        "taxamount": taxamount,
        "customer_id": customer_ids_sampled,
        "product_id": product_ids_sampled,
        "supplier_id": supplier_ids_sampled,
        "warehouse_id": warehouse_ids_sampled
    })
    
    os.makedirs("output", exist_ok=True)
    df.to_csv(output_file, index=False)
    return df

def zip_output_folder(zip_filename):
    shutil.make_archive(zip_filename.replace(".zip", ""), 'zip', "output")
    print(f"Zipped all CSV files into {zip_filename}")

def upload_to_s3(file_name, bucket, object_name=None):
    s3_client = boto3.client('s3')
    if object_name is None:
        object_name = os.path.basename(file_name)
    s3_client.upload_file(file_name, bucket, object_name)
    print(f"Uploaded {file_name} to S3 bucket {bucket} as {object_name}")

# Clean old files
clean_output_folder("output")


# Generate output files with current date
#date_str = datetime.now().strftime("%Y-%m-%d")
date_str = (datetime.now() - timedelta(days=5)).strftime("%Y-%m-%d")
print(date_str)  # Outputs yesterday's date
customer_file = f"output/customers_{date_str}.csv"
product_file = f"output/products_{date_str}.csv"
supplier_file = f"output/suppliers_{date_str}.csv"
warehouse_file = f"output/warehouses_{date_str}.csv"
sales_orders_file = f"output/sales_orders_{date_str}.csv"
zip_file = f"output_data_{date_str}.zip"

# Fetch and generate data
customer_df = fetch_customer_data(customer_file)
product_df = fetch_product_data(product_file)
supplier_df = generate_supplier_data(100, supplier_file)
warehouse_df = generate_warehouse_data(50, warehouse_file)
sales_orders_df = generate_sales_orders(10000, sales_orders_file, customer_df["CustomerID"].tolist(), product_df["ProductID"].tolist(), supplier_df["supplier_id"].tolist(), warehouse_df["warehouse_id"].tolist())

# Zip and upload to S3
zip_output_folder(zip_file)
upload_to_s3(zip_file, "kkrbucket3110", f"restricted-folder/data/{zip_file}")
