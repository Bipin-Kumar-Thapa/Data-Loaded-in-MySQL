from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

from google_drive_sensor import (
    GoogleDriveFileSensor,
    authenticate_google_account,
)
from load_to_mysql import load_text_file_to_mysql

from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseDownload

import os
import io
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from datetime import datetime
import pytz

FOLDER_ID = "1KM3o8HQNhV6ZO0LA_bkso-jp7Uv2QfsN"
LOCAL_DOWNLOAD_PATH = "/opt/Load/downloads"


def download_file(**kwargs):
    ti = kwargs["ti"]

    file_info = ti.xcom_pull(
        task_ids="wait_for_txt_file",
        key="file_info",
    )

    creds = authenticate_google_account()
    service = build("drive", "v3", credentials=creds)

    os.makedirs(LOCAL_DOWNLOAD_PATH, exist_ok=True)

    file_path = os.path.join(LOCAL_DOWNLOAD_PATH, file_info["name"])
    fh = io.FileIO(file_path, "wb")

    request = service.files().get_media(fileId=file_info["id"])
    downloader = MediaIoBaseDownload(fh, request)

    done = False
    while not done:
        _, done = downloader.next_chunk()

    
    file_size = os.path.getsize(file_path)

    ti.xcom_push(key="file_path", value=file_path)
    ti.xcom_push(key="file_size", value=file_size)

    return file_path


def load_into_mysql(**kwargs):
    ti = kwargs["ti"]
    file_path = ti.xcom_pull(task_ids="download_file", key="file_path")
    load_text_file_to_mysql(file_path)


def send_email(**kwargs):
    ti = kwargs["ti"]

    file_info = ti.xcom_pull(task_ids="wait_for_txt_file", key="file_info")
    file_name = file_info["name"]

    
    raw_file_link = file_info.get(
        "webViewLink",
        f"https://drive.google.com/file/d/{file_info['id']}/view"
    )

    file_size_bytes = ti.xcom_pull(task_ids="download_file", key="file_size")

    def format_size(size):
        for unit in ["bytes", "KB", "MB", "GB"]:
            if size < 1024:
                return f"{size:.2f} {unit}"
            size /= 1024

    file_size = format_size(file_size_bytes)

    runtime = datetime.now(
        pytz.timezone("Asia/Kathmandu")
    ).strftime("%Y-%m-%d %H:%M:%S (%Z)")

    html = f"""
    <html>
    <body style="font-family: Arial, sans-serif; background:#f4f6f8; padding:20px;">
      <div style="max-width:700px; background:#ffffff; margin:auto; border-radius:8px; padding:24px;">

        <div style="background:#0f6b2f; color:white; padding:18px; font-size:22px; font-weight:bold; border-radius:6px;">
          Data Loaded into MySQL – Processing Summary
        </div>

        <div style="margin:20px 0; font-size:16px;">
          🎉 <strong>Congratulations!</strong><br>
          Airflow Job Complete – Text file Loaded into MYSQL.
        </div>

        <div style="background:#f7f7f7; border-left:5px solid #0f6b2f; padding:12px 16px; margin-bottom:24px;">
          <strong>Runtime:</strong> {runtime}<br>
          <strong>Folder ID:</strong> {FOLDER_ID}
        </div>

        <h3>File Processing Summary</h3>

        <table style="width:100%; border-collapse:collapse;">
          <tr>
            <th style="background:#0f6b2f; color:white; padding:10px; text-align:left;">File Name</th>
            <th style="background:#0f6b2f; color:white; padding:10px; text-align:left;">File Size</th>
            <th style="background:#0f6b2f; color:white; padding:10px; text-align:left;">Raw File</th>
          </tr>
          <tr>
            <td style="padding:10px; border-bottom:1px solid #ddd;">{file_name}</td>
            <td style="padding:10px; border-bottom:1px solid #ddd;">{file_size}</td>
            <td style="padding:10px; border-bottom:1px solid #ddd;">
              <a href="{raw_file_link}" target="_blank"
                 style="color:#0f6b2f; font-weight:bold; text-decoration:none;">
                 View File
              </a>
            </td>
          </tr>
        </table>

        <div style="margin-top:30px; font-size:14px;">
          Regards,<br>
          <strong>Bipin Kumar Thapa</strong>
        </div>

      </div>
    </body>
    </html>
    """

    msg = MIMEMultipart()
    msg["From"] = "bipinkumarthapa736@gmail.com"
    msg["To"] = "bipinbikramthapa@gmail.com"
    msg["Subject"] = "Airflow Job Complete – Text File Loaded into MySQL"
    msg.attach(MIMEText(html, "html"))

    with smtplib.SMTP("smtp.gmail.com", 587) as server:
        server.starttls()
        server.login(
            "bipinkumarthapa736@gmail.com",
            "praogojxberjzdgv",
        )
        server.send_message(msg)


with DAG(
    dag_id="google_drive_txt_to_mysql",
    start_date=days_ago(1),
    schedule_interval="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
) as dag:

    wait_for_file = GoogleDriveFileSensor(
        task_id="wait_for_txt_file",
        folder_id=FOLDER_ID,
        poke_interval=60,
        mode="reschedule",
    )

    download = PythonOperator(
        task_id="download_file",
        python_callable=download_file,
    )

    load_mysql = PythonOperator(
        task_id="load_into_mysql",
        python_callable=load_into_mysql,
    )

    notify = PythonOperator(
        task_id="send_email",
        python_callable=send_email,
    )

    wait_for_file >> download >> load_mysql >> notify
