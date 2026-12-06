import logging
from pathlib import Path
import dlt
from dlt.sources.sql_database import sql_database

PROJECT_ROOT = Path(__file__).resolve().parent.parent
LOG_DIR = PROJECT_ROOT / "logs"
LOG_DIR.mkdir(exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(LOG_DIR / "pipeline.log"),
    ],
)
# Suppress unnecessary third-party INFO logs
logging.getLogger("snowflake.connector").setLevel(logging.WARNING)
logging.getLogger("botocore").setLevel(logging.WARNING)
logging.getLogger("urllib3").setLevel(logging.WARNING)
logging.getLogger("dlt").setLevel(logging.WARNING)

logger = logging.getLogger("postgres_to_snowflake")
logger.setLevel(logging.INFO)

# Table Names & Primary Keys
TABLES = {
    "customers": "customer_id",
    "orders": "order_id",
    "order_items": "order_item_id",
    "products": "product_id",
    "payments": "payment_id",
}

def create_source():
    source = sql_database(table_names=list(TABLES.keys()))

    for table_name, primary_key in TABLES.items():
        source.resources[table_name].apply_hints(
            incremental=dlt.sources.incremental("updated_at"),
            primary_key=primary_key,
            write_disposition="merge",
        )
        logger.info("Source created with tables: %s", table_name)    
        
    return source

def run_pipeline():
    logger.info("Starting postgres_to_snowflake pipeline...")

    pipeline = dlt.pipeline(
        pipeline_name="postgres_to_snowflake",
        destination="snowflake",
        dataset_name="raw",
    )

    source = create_source()
    load_info = pipeline.run(source)

    logger.info("Load summary:\n%s", load_info)
    load_info.raise_on_failed_jobs()
    logger.info("Pipeline completed successfully.")

if __name__ == "__main__":
    run_pipeline()
