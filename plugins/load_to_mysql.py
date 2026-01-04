import pandas as pd
import logging
import os
from sqlalchemy import create_engine

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def load_text_file_to_mysql(
    file_path,
    table_name="text_file_data",
):
    """
    Reads a comma-separated .txt file and loads it into MySQL.
    Each file is loaded into its own table:
    text_file_data_<filename>
    """

    if not os.path.exists(file_path):
        raise FileNotFoundError(f"File not found: {file_path}")

    logger.info(f"Reading text file: {file_path}")

    try:
        df = pd.read_csv(file_path, sep=",", encoding="utf-8")
    except UnicodeDecodeError:
        df = pd.read_csv(file_path, sep=",", encoding="latin1")

    logger.info(f"File read successfully with {len(df)} records")


    file_name = os.path.basename(file_path)
    file_base = os.path.splitext(file_name)[0].lower()
    file_base = file_base.replace(" ", "_")

    table_name = f"text_file_data_{file_base}"

    logger.info(f"Target MySQL table: {table_name}")

    mysql_conn_str = (
        "mysql+mysqlconnector://airflow:airflow@mysql:3306/text_db"
    )

    try:
        engine = create_engine(mysql_conn_str)
        df.to_sql(
            table_name,
            con=engine,
            if_exists="replace",  # overwrite if same file name
            index=False,
        )
        logger.info(
            f"Data successfully loaded into MySQL table: {table_name}"
        )

    except Exception as e:
        logger.error(f"Failed to load data into MySQL: {e}")
        raise
