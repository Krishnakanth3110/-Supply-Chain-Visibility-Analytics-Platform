import json
import boto3
import zipfile
import os
import tempfile
from datetime import datetime

# Initialize AWS clients
s3_client = boto3.client('s3')
glue_client = boto3.client('glue')

# Set your Glue Job Name
GLUE_JOB_NAME = "process_sales_data"


def upload_to_s3(file_path, bucket_name, new_key):
    """Uploads a file to S3."""
    s3_client.upload_file(file_path, bucket_name, new_key)
    print(f"Uploaded: {new_key}")

def process_and_upload_zip(bucket_name, zip_key):
    """Processes ZIP files, uploads extracted CSVs to S3, and triggers Glue ETL."""
    print(f"Received ZIP key: {zip_key}")
    if not zip_key.endswith(".zip"):
        print("Not a ZIP file. Skipping.")
        return

    print(f"Processing ZIP: {zip_key}")

    with tempfile.TemporaryDirectory() as tmpdirname:  # Keep all operations inside this block
        zip_path = os.path.join(tmpdirname, "data.zip")

        # Download ZIP from S3
        s3_client.download_file(bucket_name, zip_key, zip_path)

        # Extract ZIP
        with zipfile.ZipFile(zip_path, 'r') as zip_ref:
            zip_ref.extractall(tmpdirname)

        # Define date paths
        process_date = datetime.now().strftime("%Y/%m/%d")
        file_date = datetime.now().strftime("%Y%m%d")

        # S3 Path Mapping
        file_mappings = {
            "sales_orders": f"scm_bronze/order_data/{process_date}/orders_{file_date}.csv",
            "customers": f"scm_bronze/customer_data/{process_date}/customers_{file_date}.csv",
            "products": f"scm_bronze/product_data/{process_date}/products_{file_date}.csv",
            "suppliers": f"scm_bronze/supplier_data/{process_date}/suppliers_{file_date}.csv",
            "warehouses": f"scm_bronze/warehouse_data/{process_date}/warehouses_{file_date}.csv",
        }

        uploaded_files = []

        # Process extracted files
        print("Process extracted file")
        for filename in os.listdir(tmpdirname):  # No more FileNotFoundError
            file_path = os.path.join(tmpdirname, filename)

            for key, s3_path in file_mappings.items():
                if key in filename:
                    print("upload_to_s3")
                    upload_to_s3(file_path, bucket_name, s3_path)
                    uploaded_files.append(f"s3://{bucket_name}/{s3_path}")
                    break  # Ensure only one mapping per file

        # Trigger Glue ETL after all files are uploaded
        if uploaded_files:
            
            print(f"All files uploaded: {uploaded_files}")
            #trigger_glue_etl(bucket_name, uploaded_files)
            return {"status": "success", "S3_INPUT_PATHS":json.dumps(uploaded_files)}
        else:
            return {"status": "no_files", "message": "No matching files found"}


def lambda_handler(event, context=None):
    bucket_name = event['detail']['bucket']['name']
    zip_key = event['detail']['object']['key']
    print("process_and_upload_zip")
    result =process_and_upload_zip(bucket_name, zip_key)
    print(f"Lambda Result: {result}")
    return result 



def upload_to_s3(file_path, bucket_name, s3_key):
    s3_client.upload_file(file_path, bucket_name, s3_key)
    print(f"Uploaded {file_path} to {s3_key}")

def trigger_glue_etl(bucket_name, file_paths):
    try:
        response = glue_client.start_job_run(
            JobName="process_sales_data",
            Arguments={"--S3_INPUT_PATHS": ",".join(file_paths),"--JOB_NAME": GLUE_JOB_NAME}
        )
        print(f"Glue job triggered: {response['JobRunId']}")
    except Exception as e:
        print(f"Error triggering Glue job: {str(e)}")

# Run locally with event.json   
if __name__ == "__main__":
    current_dir = os.path.dirname(os.path.abspath(__file__))
    event_file_path = os.path.join(current_dir, "event.json")
    with open(event_file_path, "r") as f:
        event = json.load(f)
    lambda_handler(event)
