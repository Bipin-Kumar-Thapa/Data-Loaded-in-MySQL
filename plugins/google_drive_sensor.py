import mysql.connector
from airflow.sensors.base import BaseSensorOperator
from googleapiclient.discovery import build
from google_auth_oauthlib.flow import InstalledAppFlow
from google.auth.transport.requests import Request
import os
import pickle


def authenticate_google_account():
    creds = None
    token_path = "/opt/Load/gdrive_credentials/token.pickle"
    credentials_path = "/opt/Load/gdrive_credentials/credentials_oauth.json"

    if os.path.exists(token_path):
        with open(token_path, "rb") as token:
            creds = pickle.load(token)

    if not creds or not creds.valid:
        if creds and creds.expired and creds.refresh_token:
            creds.refresh(Request())
        else:
            flow = InstalledAppFlow.from_client_secrets_file(
                credentials_path,
                scopes=["https://www.googleapis.com/auth/drive"],
            )
            creds = flow.run_local_server(port=8081)

        with open(token_path, "wb") as token:
            pickle.dump(creds, token)

    return creds


def is_file_processed(file_name):
    """Checks if the file has been processed already."""
    db = mysql.connector.connect(
        host="mysql",
        user="airflow",
        password="airflow",
        database="text_db",
        port=3306
    )

    cursor = db.cursor()
    query = "SELECT COUNT(*) FROM processed_files WHERE file_name = %s"
    cursor.execute(query, (file_name,))
    result = cursor.fetchone()

    cursor.close()
    db.close()

    return result[0] > 0


def insert_processed_file(file_name):
    """Insert the processed file name into the processed_files table."""
    db = mysql.connector.connect(
        host="mysql",
        user="airflow",
        password="airflow",
        database="text_db",
        port=3306
    )

    cursor = db.cursor()
    query = "INSERT INTO processed_files (file_name) VALUES (%s)"
    cursor.execute(query, (file_name,))
    db.commit()
    cursor.close()
    db.close()


class GoogleDriveFileSensor(BaseSensorOperator):

    def __init__(self, folder_id, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.folder_id = folder_id

    def poke(self, context):
        creds = authenticate_google_account()
        service = build("drive", "v3", credentials=creds)

        query = (
            f"'{self.folder_id}' in parents "
            f"and mimeType != 'application/vnd.google-apps.folder' "
            f"and trashed = false"
        )

        results = service.files().list(
            q=query,
            fields="files(id, name, mimeType)",
        ).execute()

        files = results.get("files", [])

        txt_files = [f for f in files if f["name"].lower().endswith(".txt")]

        if not txt_files:
            self.log.info("No .txt files found. Waiting...")
            return False

        for file in txt_files:
            if is_file_processed(file["name"]):
                self.log.info(f"File {file['name']} has already been processed. Skipping.")
                continue

            try:
                request = service.files().get_media(fileId=file["id"])
                content = request.execute().decode("utf-8")

                
                lines = content.strip().splitlines()

                if len(lines) < 2:
                    self.log.info(f"{file['name']} is not valid (only one line). Waiting.")
                    continue

                header_cols = lines[0].split(",")

                if len(header_cols) < 2:
                    self.log.info(f"{file['name']} is not valid (less than 2 columns). Waiting.")
                    continue

                data_cols = lines[1].split(",")

                if len(data_cols) != len(header_cols):
                    self.log.info(f"{file['name']} has inconsistent columns. Waiting.")
                    continue

                self.log.info(f"Valid comma-separated .txt file found: {file['name']}")
                context["task_instance"].xcom_push(key="file_info", value=file)

                insert_processed_file(file["name"])
                return True

            except Exception as e:
                self.log.error(f"Error reading file {file['name']}: {e}")

        self.log.info("No valid comma-separated .txt file found. Waiting...")
        return False
