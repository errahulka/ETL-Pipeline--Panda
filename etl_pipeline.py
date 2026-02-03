import os
import pandas as pd
import logging
from datetime import datetime
import hashlib


#Configuration#

BRONZE_PATH = "bronze"
SILVER_PATH = "silver/students_clean.csv"
GOLD_PATH = "gold/students_report.csv"
REJECT_PATH = "silver/students_rejects.csv"
LOG_PATH = "logs/etl.log"

PASS_MARKS = 75

#function to generate hash value based on name and city

def generate_record_hash(row):
    """
    Generates a deterministic hash for a record
    """
    record_string = f"{row['Name']}|{row['City']}"
    return hashlib.sha256(record_string.encode("utf-8")).hexdigest()

#Create directories#


os.makedirs("logs", exist_ok=True)
os.makedirs("silver", exist_ok=True)
os.makedirs("gold", exist_ok=True)

#Congigure Logging

logging.basicConfig(
    filename=LOG_PATH,
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)


#Bronze Layer- Extract#

def extract_data(bronze_path):
    try:
        files = [
            os.path.join(bronze_path, f)
            for f in os.listdir(bronze_path)
            if f.endswith(".csv")
        ]

        if not files:
            raise FileNotFoundError("No CSV files found in bronze layer")

        df_list = [pd.read_csv(f) for f in files]
        df = pd.concat(df_list, ignore_index=True)

        logging.info(f"Extracted {len(df)} records from bronze layer")
        return df

    except Exception as e:
        logging.critical(f"EXTRACT FAILED: {e}")
        raise


#Silver Layer- Transform & Reject Handling#



def transform_silver(df):
    """
    SILVER TRANSFORMATION
    - Validation & rejects
    - Standardization
    - Missing value handling
    - Record-hash based deduplication
    - Accurate duplicate counting
    """

    try:
        df = df.copy()
        df["REJECT_REASON"] = None

        # -------------------------------------------------
        # 1. BASIC VALIDATION (HARD REJECTS)
        # -------------------------------------------------

        df.loc[df["Name"].isna(), "REJECT_REASON"] = "NAME_MISSING"
        df.loc[(df["Marks"] < 0) | (df["Marks"] > 100), "REJECT_REASON"] = "INVALID_MARKS"

        rejects = df[df["REJECT_REASON"].notna()].copy()
        valid = df[df["REJECT_REASON"].isna()].copy()

        # -------------------------------------------------
        # 2. STANDARDIZATION (VERY IMPORTANT BEFORE DEDUP)
        # -------------------------------------------------

        valid["Name"] = valid["Name"].str.strip().str.title()
        valid["City"] = (
            valid["City"]
            .fillna("Unknown")
            .str.strip()
            .str.title()
        )

        # -------------------------------------------------
        # 3. MISSING VALUE HANDLING
        # -------------------------------------------------

        avg_marks = valid["Marks"].mean()
        valid["Marks"].fillna(avg_marks, inplace=True)

        # -------------------------------------------------
        # 4. RECORD HASH GENERATION
        # -------------------------------------------------

        valid["RECORD_HASH"] = valid.apply(generate_record_hash, axis=1)

        # -------------------------------------------------
        # 5. HASH-BASED DEDUPLICATION (DETERMINISTIC)
        # Keep highest Marks per RECORD_HASH
        # -------------------------------------------------

        valid = valid.sort_values(by="Marks", ascending=False)

        valid["DUP_RANK"] = (
            valid
            .groupby("RECORD_HASH")
            .cumcount() + 1
        )

        duplicates = valid[valid["DUP_RANK"] > 1].copy()
        deduped_count = len(duplicates)

        # Mark duplicate rejects
        duplicates["REJECT_REASON"] = "DUPLICATE_RECORD"

        # Keep only best records
        valid = (
            valid[valid["DUP_RANK"] == 1]
            .drop(columns=["DUP_RANK"])
        )

        # Combine all rejects
        rejects = pd.concat([rejects, duplicates], ignore_index=True)

        # -------------------------------------------------
        # 6. LOGGING (ACCURATE & AUDITABLE)
        # -------------------------------------------------

        logging.info(
            f"Silver transformation completed | "
            f"Valid records: {len(valid)} | "
            f"Rejected records: {len(rejects)} | "
            f"Duplicates removed: {deduped_count}"
        )

        return valid, rejects

    except Exception as e:
        logging.error(f"SILVER TRANSFORMATION FAILED: {e}")
        raise
        
#GOLD- Business Transformation#

def transform_gold(df):
    try:
        df["RESULT"] = df["Marks"].apply(
            lambda x: "Pass" if x >= PASS_MARKS else "Fail"
        )

        df["GRADE"] = df["Marks"].apply(
            lambda x: "A" if x >= 85 else ("B" if x >= 75 else "C")
        )

        df["PROCESSED_TS"] = datetime.now()

        # Snowflake-ready column names
        df.columns = [col.upper() for col in df.columns]

        logging.info("Gold transformation completed")
        return df

    except Exception as e:
        logging.error(f"GOLD TRANSFORM FAILED: {e}")
        raise


#Load

def load_data(df, path, description):
    try:
        df.to_csv(path, index=False)
        logging.info(f"{description} written to {path}")

    except Exception as e:
        logging.error(f"LOAD FAILED ({description}): {e}")
        raise

#Orchestrator

def run_etl():
    try:
        logging.info("ETL PIPELINE STARTED")

        # Extract
        df_raw = extract_data(BRONZE_PATH)

        # Silver
        df_valid, df_rejects = transform_silver(df_raw)
        load_data(df_valid, SILVER_PATH, "Silver data")
        load_data(df_rejects, REJECT_PATH, "Reject data")

        # Gold
        df_gold = transform_gold(df_valid)
        load_data(df_gold, GOLD_PATH, "Gold data")

        logging.info("ETL PIPELINE COMPLETED SUCCESSFULLY")
        print("ETL Pipeline completed successfully")

    except Exception as e:
        logging.critical(f"ETL PIPELINE FAILED: {e}")
        print("ETL Pipeline failed. Check logs.")


#main

if __name__ == "__main__":
    run_etl()



