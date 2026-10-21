"""Delete landing CSVs older than a cut-off date. Dry run unless --yes is given."""
import argparse
import os
import re

import boto3
from botocore.config import Config

p = argparse.ArgumentParser()
p.add_argument("cutoff", help="YYYYMMDD: files for slots before this UTC day are deleted")
p.add_argument("--yes", action="store_true")
a = p.parse_args()
if not re.fullmatch(r"\d{8}", a.cutoff):
    raise SystemExit("cutoff must look like 20261001")

s3 = boto3.client(
    "s3",
    endpoint_url=os.getenv("GDELT_S3_ENDPOINT", "http://localhost:9000"),
    aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "admin"),
    aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "changeme123"),
    region_name=os.getenv("AWS_REGION", "us-east-1"),
    config=Config(signature_version="s3v4"),
)
bucket = os.getenv("GDELT_S3_BUCKET", "gdelt-landing")
pattern = re.compile(r"^(events|mentions|gkg)/(\d{14})\.csv$")

count = size = 0
batch = []
for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket):
    for obj in page.get("Contents", []):
        m = pattern.match(obj["Key"])
        if not m or m.group(2)[:8] >= a.cutoff:
            continue
        count += 1
        size += obj["Size"]
        if a.yes:
            batch.append({"Key": obj["Key"]})
            if len(batch) == 1000:
                s3.delete_objects(Bucket=bucket, Delete={"Objects": batch})
                batch = []
if a.yes and batch:
    s3.delete_objects(Bucket=bucket, Delete={"Objects": batch})
print(f"{'DELETED' if a.yes else 'WOULD DELETE'} {count:,} files, {size / 1e9:.1f} GB (slots before {a.cutoff})")
if not a.yes:
    print("DRY RUN: nothing deleted. Add --yes to delete.")
