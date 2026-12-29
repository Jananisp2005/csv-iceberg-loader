import argparse
from datetime import datetime
from pathlib import Path

import boto3
from botocore.config import Config

from loader.config import get_settings


def upload_file(file_path: Path):
    settings = get_settings()

    if not file_path.is_file():
        raise FileNotFoundError(f"CSV file not found: {file_path}")

    # Extract date from orders_YYYY-MM-DD.csv
    date_part = file_path.stem.removeprefix("orders_")
    file_date = datetime.strptime(date_part, "%Y-%m-%d").date()

    # Build the destination path in RustFS
    object_key = f"orders/{file_date}/{file_path.name}"

    # Connect to RustFS using boto3
    s3 = boto3.client(
        "s3",
        endpoint_url=settings.raw_s3_endpoint,
        aws_access_key_id=settings.raw_s3_access_key,
        aws_secret_access_key=settings.raw_s3_secret_key,
        region_name="us-east-1",
        config=Config(
            s3={"addressing_style": "path"}
        ),
    )

    # Upload local CSV to raw-zone
    s3.upload_file(
        str(file_path),
        settings.raw_bucket,
        object_key,
    )

    print("Upload successful!")
    print(f"Bucket: {settings.raw_bucket}")
    print(f"Object: {object_key}")


def main():
    parser = argparse.ArgumentParser(
        description="Upload a CSV file to RustFS raw-zone"
    )
    parser.add_argument("file_path", type=Path)
    args = parser.parse_args()

    upload_file(args.file_path)


if __name__ == "__main__":
    main()
