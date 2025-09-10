import pandas as pd
from sqlalchemy import create_engine
import urllib.parse
import os
import datetime
import logging

# Setup logging
logging.basicConfig(
    filename="etl_pipeline.log",        # log file name
    level=logging.INFO,                 # logging level (INFO, ERROR, DEBUG, WARNING)
    format="%(asctime)s - %(levelname)s - %(message)s"
)

timestamp = datetime.datetime.now().strftime("%Y_%m_%d_%H_%M")

def get_engine():
    try:
        password = urllib.parse.quote("Anjali@2812")  
        engine = create_engine(f"mysql+mysqlconnector://root:{password}@localhost:3306/testdb")
        logging.info("******* Pipleline Started *******")
        return engine
    except Exception as e:
        logging.error(f"Database connection failed: {e}")
        raise

def load_bronze(engine):
    try:
        query = "SELECT * FROM employee"
        bronze_df = pd.read_sql(query, engine)
        logging.info("Bronze data loaded from database.")
        return bronze_df
    except Exception as e:
        logging.error(f"Failed to load Bronze data: {e}")
        raise

def transform_silver(bronze_df):
    silver_df = bronze_df.copy()                 
    silver_df["Name"] = silver_df["Name"].str.lower()
    logging.info("Silver transformation applied (names converted to lowercase).")
    return silver_df

def transform_gold(silver_df):
    gold_df = silver_df[silver_df["Name"].str.startswith("a")]
    logging.info("Gold transformation applied (filtered names starting with 'a').")
    return gold_df

def save_bronze_csv(df, folder, filename):
    os.makedirs(folder, exist_ok=True)
    file_path = os.path.join(folder, filename)
    df.to_csv(file_path, index=False)
    logging.info(f"Saved Bronze CSV: {file_path}")

def save_silver_json(df, folder, filename):
    os.makedirs(folder, exist_ok=True)
    file_path = os.path.join(folder, filename)
    df.to_json(file_path, orient="records", indent=4)
    logging.info(f"Saved Silver JSON: {file_path}")

def save_gold_csv(df, folder, filename):
    os.makedirs(folder, exist_ok=True)
    file_path = os.path.join(folder, filename)
    df.to_csv(file_path, index=False)
    logging.info(f"Saved Gold CSV: {file_path}")

def run_pipeline():
    try:
        engine = get_engine()

        bronze_df = load_bronze(engine)
        save_bronze_csv(bronze_df, "bronze", f"employee_bronze_{timestamp}.csv")

        silver_df = transform_silver(bronze_df)
        save_silver_json(silver_df, "silver", f"employee_silver_{timestamp}.json")

        gold_df = transform_gold(silver_df)
        save_gold_csv(gold_df, "gold", f"employee_gold_{timestamp}.csv")

        logging.info("Pipeline executed successfully ✅")

    except Exception as e:
        logging.error(f"Pipeline execution failed: {e}")

if __name__ == "__main__":
    run_pipeline()
