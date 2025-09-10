import pandas as pd
from sqlalchemy import create_engine
import urllib.parse
import os
import datetime

timestamp = datetime.datetime.now().strftime("%Y_%m_%d_%H_%M")
def get_engine():
    password = urllib.parse.quote("Anjali@2812")  
    engine = create_engine(f"mysql+mysqlconnector://root:{password}@localhost:3306/testdb")
    return engine

def load_bronze(engine):
    query = "SELECT * FROM employee"
    bronze_df = pd.read_sql(query, engine)
    return bronze_df   # as it is

def transform_silver(bronze_df):
    silver_df = bronze_df.copy()                 
    silver_df["Name"] = silver_df["Name"].str.lower()          # lowercase names
    return silver_df

def transform_gold(silver_df):
    gold_df = silver_df[silver_df["Name"].str.startswith("a")]  #  names starting with 'a'
    return gold_df

# saving data
def save_bronze_csv(df, folder, filename):
    os.makedirs(folder, exist_ok=True)
    file_path = os.path.join(folder, filename)
    df.to_csv(file_path, index=False)
    print(f"Saved Bronze CSV: {file_path}")

def save_silver_json(df, folder, filename):
    os.makedirs(folder, exist_ok=True)
    file_path = os.path.join(folder, filename)
    df.to_json(file_path, orient="records", indent=4)
    print(f"Saved Silver JSON: {file_path}")

def save_gold_csv(df, folder, filename):
    os.makedirs(folder, exist_ok=True)
    file_path = os.path.join(folder, filename)
    df.to_csv(file_path, index=False)
    print(f"Saved Gold CSV: {file_path}")

#runing pipeline
def run_pipeline():
    engine = get_engine()

    bronze_df = load_bronze(engine)
    print("Bronze Data:\n", bronze_df)
    save_bronze_csv(bronze_df, "bronze", f"employee_bronze_{timestamp}.csv")

    silver_df = transform_silver(bronze_df)
    print("\nSilver Data:\n", silver_df)
    save_silver_json(silver_df, "silver", f"employee_silver_{timestamp}.json")

    gold_df = transform_gold(silver_df)
    print("\nGold Data (Names starting with a):\n", gold_df)
    save_gold_csv(gold_df, "gold", f"employee_gold_{timestamp}.csv")

if __name__ == "__main__":
    run_pipeline()
