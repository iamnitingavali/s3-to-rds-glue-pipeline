import boto3
import pandas as pd
import pymysql
from sqlalchemy import create_engine, text
import os
import io
import logging
import sys

# ─── Logging setup ──────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)]
)
log = logging.getLogger(__name__)

# ─── Read config from environment variables ──────────────────────────────────
# S3 config
S3_BUCKET     = os.environ["S3_BUCKET_NAME"]
S3_KEY        = os.environ["S3_FILE_KEY"]

# RDS config
RDS_HOST      = os.environ["RDS_HOST"]
RDS_PORT      = int(os.environ.get("RDS_PORT", 3306))
RDS_USER      = os.environ["RDS_USER"]
RDS_PASSWORD  = os.environ["RDS_PASSWORD"]
RDS_DB        = os.environ["RDS_DB_NAME"]
RDS_TABLE     = os.environ["RDS_TABLE_NAME"]

# Glue config
GLUE_DB       = os.environ["GLUE_DB_NAME"]
GLUE_TABLE    = os.environ["GLUE_TABLE_NAME"]
GLUE_S3_LOC   = os.environ["GLUE_S3_LOCATION"]  # e.g. s3://mybucket/

# AWS credentials (passed as env vars to Docker)
AWS_REGION    = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")


# ─── Step 1: Read CSV from S3 ────────────────────────────────────────────────
def read_csv_from_s3():
    log.info(f"Reading s3://{S3_BUCKET}/{S3_KEY} ...")
    s3_client = boto3.client("s3", region_name=AWS_REGION)
    response = s3_client.get_object(Bucket=S3_BUCKET, Key=S3_KEY)
    content = response["Body"].read()
    df = pd.read_csv(io.BytesIO(content))
    log.info(f"Loaded {len(df)} rows and {len(df.columns)} columns from S3.")
    log.info(f"Columns: {list(df.columns)}")
    return df


# ─── Step 2: Push to RDS MySQL ───────────────────────────────────────────────
def push_to_rds(df):
    log.info(f"Attempting RDS connection to {RDS_HOST}:{RDS_PORT} ...")
    
    # SQLAlchemy connection string for MySQL via PyMySQL driver
    conn_str = (
        f"mysql+pymysql://{RDS_USER}:{RDS_PASSWORD}"
        f"@{RDS_HOST}:{RDS_PORT}/{RDS_DB}"
        f"?connect_timeout=10"
    )
    engine = create_engine(conn_str)
    
    # Test connection with a simple query
    with engine.connect() as conn:
        conn.execute(text("SELECT 1"))
    log.info("RDS connection successful.")
    
    # Write dataframe to MySQL table
    # if_exists="replace" drops and recreates the table each run
    # Use "append" if you want to keep existing rows
    df.to_sql(
        name=RDS_TABLE,
        con=engine,
        if_exists="replace",
        index=False
    )
    log.info(f"Successfully inserted {len(df)} rows into RDS table '{RDS_TABLE}'.")
    engine.dispose()


# ─── Step 3: Fallback — Register in AWS Glue Data Catalog ───────────────────
def fallback_to_glue(df):
    log.info("Falling back to AWS Glue Data Catalog ...")
    glue_client = boto3.client("glue", region_name=AWS_REGION)
    
    # Build Glue column definitions from pandas dtypes
    type_map = {
        "int64":   "int",
        "float64": "double",
        "object":  "string",
        "bool":    "boolean",
    }
    columns = []
    for col_name, dtype in df.dtypes.items():
        glue_type = type_map.get(str(dtype), "string")
        columns.append({"Name": col_name, "Type": glue_type})
    
    log.info(f"Glue columns to register: {columns}")
    
    # Check if Glue table already exists; delete it first if so
    try:
        glue_client.get_table(DatabaseName=GLUE_DB, Name=GLUE_TABLE)
        log.info(f"Glue table '{GLUE_TABLE}' already exists. Deleting to recreate ...")
        glue_client.delete_table(DatabaseName=GLUE_DB, Name=GLUE_TABLE)
    except glue_client.exceptions.EntityNotFoundException:
        log.info("No existing Glue table found. Creating new ...")
    
    # Create Glue table (registers S3 location + schema in Data Catalog)
    glue_client.create_table(
        DatabaseName=GLUE_DB,
        TableInput={
            "Name": GLUE_TABLE,
            "StorageDescriptor": {
                "Columns": columns,
                "Location": GLUE_S3_LOC,
                "InputFormat":  "org.apache.hadoop.mapred.TextInputFormat",
                "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                "SerdeInfo": {
                    "SerializationLibrary": "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
                    "Parameters": {
                        "field.delim": ",",
                        "skip.header.line.count": "1",
                    },
                },
            },
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {"classification": "csv"},
        },
    )
    log.info(
        f"Successfully registered table '{GLUE_TABLE}' in Glue database '{GLUE_DB}'."
    )
    log.info(f"S3 location: {GLUE_S3_LOC}")


# ─── Main orchestrator ───────────────────────────────────────────────────────
def main():
    log.info("=== Pipeline started ===")
    
    # Step 1: Always read from S3
    try:
        df = read_csv_from_s3()
    except Exception as e:
        log.error(f"FATAL: Could not read from S3. Error: {e}")
        sys.exit(1)  # Cannot continue without data
    
    # Step 2: Try RDS first
    try:
        push_to_rds(df)
        log.info("=== Pipeline completed successfully via RDS ===")
    except Exception as rds_error:
        log.warning(f"RDS upload failed: {rds_error}")
        log.warning("Initiating Glue fallback ...")
        
        # Step 3: Fallback to Glue on any RDS failure
        try:
            fallback_to_glue(df)
            log.info("=== Pipeline completed via Glue fallback ===")
        except Exception as glue_error:
            log.error(f"FATAL: Glue fallback also failed: {glue_error}")
            sys.exit(1)


if __name__ == "__main__":
    main()