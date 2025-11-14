import os
import time
import json
import requests
from requests.auth import HTTPBasicAuth
import boto3
from datetime import datetime
from urllib3.util import Retry
from requests.adapters import HTTPAdapter

# --- Env vars ---
DOMAIN = '<your JIRA Domain>'
EMAIL = '<email with admin rights on Jira>'
S3_BUCKET_NAME = '<bucket name>'
API_TOKEN = os.getenv('API_TOKEN')

# --- API URLs ---
backup_url = f'https://{DOMAIN}/rest/backup/1/export/runbackup'
progress_url = f'https://{DOMAIN}/rest/backup/1/export/getProgress'
last_task_url = f'https://{DOMAIN}/rest/backup/1/export/lastTaskId'

# --- Headers & Payload ---
headers = {
    'Accept': 'application/json',
    'Content-Type': 'application/json'
}
payload = json.dumps({
    "cbAttachments": True,
    "exportToCloud": True
})

# --- AWS S3 client ---
s3 = boto3.client('s3')

# --- Requests session with retries ---
session = requests.Session()
retries = Retry(
    total=5,
    backoff_factor=5,
    status_forcelist=[502, 503, 504],
    allowed_methods=["GET"]
)
session.mount('https://', HTTPAdapter(max_retries=retries))


def get_last_task_id():
    r = session.get(last_task_url, headers=headers, auth=HTTPBasicAuth(EMAIL, API_TOKEN))
    if r.status_code == 200:
        return r.text.strip()
    print(f'[ERROR] Failed to get task ID. Code: {r.status_code}')
    return None


def check_backup_progress(task_id):
    r = session.get(f'{progress_url}?taskId={task_id}', headers=headers, auth=HTTPBasicAuth(EMAIL, API_TOKEN))
    if r.status_code == 200:
        return r.json()
    print(f'[WARN] Failed to check progress: {r.status_code}')
    return None


def multipart_upload_to_s3_streamed(download_url, bucket, key, client, auth):
    try:
        print(f"[INFO] Starting multipart upload to s3://{bucket}/{key}")
        with session.get(download_url, stream=True, auth=auth, timeout=(10, 300)) as r:
            r.raise_for_status()
            total_size = int(r.headers.get('Content-Length', 0))
            if total_size == 0:
                raise Exception("File is empty (0 bytes)")

            chunk_size = max(total_size // 9000 + 1, 5 * 1024 * 1024)
            part_estimate = total_size // chunk_size + 1
            if part_estimate >= 9500:
                print(f"[WARN] Estimated part count is high: {part_estimate} (limit is 10,000)")

            print(f"[INFO] Total download size: {total_size / (1024 ** 3):.2f} GB")
            print(f"[INFO] Chunk size: {chunk_size / (1024 ** 2):.2f} MB")

            upload = client.create_multipart_upload(Bucket=bucket, Key=key)
            upload_id = upload['UploadId']
            part_number = 1
            parts = []
            uploaded_bytes = 0
            next_percent_log = 5

            buffer = bytearray()
            for chunk in r.iter_content(chunk_size=chunk_size):
                if not chunk:
                    continue
                buffer.extend(chunk)

                while len(buffer) >= chunk_size:
                    part_data = buffer[:chunk_size]
                    buffer = buffer[chunk_size:]

                    for attempt in range(1, 4):
                        try:
                            response = client.upload_part(
                                Bucket=bucket,
                                Key=key,
                                PartNumber=part_number,
                                UploadId=upload_id,
                                Body=part_data
                            )
                            parts.append({'PartNumber': part_number, 'ETag': response['ETag']})
                            uploaded_bytes += len(part_data)
                            part_number += 1

                            percent = uploaded_bytes / total_size * 100
                            if percent >= next_percent_log:
                                print(f"[INFO] Upload progress: {percent:.1f}% ({uploaded_bytes / (1024 ** 3):.2f} GB)")
                                next_percent_log += 5
                            break
                        except Exception as e:
                            print(f"[WARN] Upload part {part_number} failed on attempt {attempt}: {e}")
                            if attempt == 3:
                                raise
                            time.sleep(5 * attempt)

            # Final part from buffer
            if buffer:
                try:
                    response = client.upload_part(
                        Bucket=bucket,
                        Key=key,
                        PartNumber=part_number,
                        UploadId=upload_id,
                        Body=buffer
                    )
                    parts.append({'PartNumber': part_number, 'ETag': response['ETag']})
                    uploaded_bytes += len(buffer)
                    print(f"[INFO] Final part uploaded. Total uploaded: {uploaded_bytes / (1024 ** 3):.2f} GB")
                except Exception as e:
                    print(f"[ERROR] Final part upload failed: {e}")
                    raise

            client.complete_multipart_upload(
                Bucket=bucket,
                Key=key,
                UploadId=upload_id,
                MultipartUpload={'Parts': parts}
            )
            print(f"[OK] Upload completed: s3://{bucket}/{key}")
            return True

    except Exception as e:
        print(f"[ERROR] Multipart upload failed: {e}")
        try:
            client.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=upload_id)
        except:
            pass
        return False


def retry_upload_wrapper(download_url, bucket, key, client, auth):
    attempt = 1
    while True:
        print(f"[INFO] Multipart upload attempt #{attempt}")
        success = multipart_upload_to_s3_streamed(download_url, bucket, key, client, auth)
        if success:
            return True
        print(f"[WARN] Attempt #{attempt} failed. Retrying in 60s...")
        time.sleep(60)
        attempt += 1


def run_backup_cycle():
    timestamp = datetime.now().strftime('%Y-%m-%d_%H-%M-%S')
    s3_key = f'jira_backups/{timestamp}_jira_backup.zip'
    print(f"[INFO] Starting Jira backup at {timestamp}...")

    try:
        response = session.post(backup_url, headers=headers, data=payload, auth=HTTPBasicAuth(EMAIL, API_TOKEN))
        if response.status_code == 200:
            print("[OK] Backup initiated.")
            task_id = get_last_task_id()
        elif response.status_code == 412:
            print("[WARN] Backup already running. Checking existing progress.")
            task_id = get_last_task_id()
            if not task_id:
                return False
        else:
            print(f"[FATAL] Failed to initiate backup. Code: {response.status_code}")
            print(response.text)
            return False

        while True:
            progress = check_backup_progress(task_id)
            if progress:
                status = progress.get('status')
                percent = progress.get('progress')
                print(f"[INFO] Status: {status} | Progress: {percent}%")
                if status == 'Success':
                    print("[OK] Backup complete. Uploading to S3...")
                    result_path = progress.get('result')
                    download_url = f"https://{DOMAIN}/plugins/servlet/{result_path}"
                    return retry_upload_wrapper(
                        download_url,
                        S3_BUCKET_NAME,
                        s3_key,
                        s3,
                        HTTPBasicAuth(EMAIL, API_TOKEN)
                    )
                elif status == 'Failed':
                    print("[FATAL] Backup failed.")
                    return False
                elif status in ['InProgress', 'Pending']:
                    print("[INFO] Still running. Sleeping 60s...")
                    time.sleep(60)
                else:
                    print(f"[WARN] Unknown status '{status}', sleeping 60s...")
                    time.sleep(60)
            else:
                print("[WARN] Failed to fetch progress. Retrying in 60s...")
                time.sleep(60)
    except Exception as e:
        print(f"[ERROR] Exception in backup cycle: {e}")
        return False


def go_to_sleep(hours):
    for hour in range(hours):
        print(f"[INFO] Sleeping... {hour + 1}/{hours} hours passed.")
        time.sleep(3600)


if __name__ == '__main__':
    while True:
        success = run_backup_cycle()
        if success:
            print("[INFO] Backup succeeded. Going to sleep for 7 days.")
            go_to_sleep(7 * 24)
        else:
            print("[WARN] Backup failed. Will retry in 1 hour.")
            time.sleep(3600)
