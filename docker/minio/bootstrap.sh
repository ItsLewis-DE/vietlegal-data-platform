#!/bin/sh
set -eu
seen='|'
for bucket in "$MINIO_BUCKET" "$MINIO_SILVER_BUCKET" "$MINIO_GOLD_BUCKET" "$MINIO_OPS_BUCKET"; do
    case "$bucket" in ''|*[!a-z0-9.-]*) echo 'Invalid bucket name' >&2; exit 1;; esac
    case "$seen" in *"|$bucket|"*) echo 'Buckets must be distinct' >&2; exit 1;; esac
    seen="$seen$bucket|"
done
if [ "$MINIO_SILVER_USER" = "$MINIO_GOLD_USER" ] || [ "$MINIO_SILVER_USER" = "$MINIO_ROOT_USER" ] || [ "$MINIO_GOLD_USER" = "$MINIO_ROOT_USER" ]; then
    echo 'Application users must be distinct from each other and root' >&2; exit 1
fi
for other in "$MINIO_ROOT_USER" "$MINIO_SILVER_USER" "$MINIO_GOLD_USER"; do
    if [ "$MINIO_BRONZE_USER" = "$other" ]; then
        echo 'Bronze application user must be distinct' >&2; exit 1
    fi
done
mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
for bucket in "$MINIO_BUCKET" "$MINIO_SILVER_BUCKET" "$MINIO_GOLD_BUCKET" "$MINIO_OPS_BUCKET"; do
    mc mb --ignore-existing "local/$bucket"
done
make_policy() {
    policy_name=$1
    read_bucket=$2
    write_bucket=$3
    cat > "/tmp/$policy_name.json" <<JSON
{"Version":"2012-10-17","Statement":[
 {"Effect":"Allow","Action":["s3:GetBucketLocation","s3:ListBucket","s3:ListBucketMultipartUploads"],"Resource":["arn:aws:s3:::$read_bucket","arn:aws:s3:::$write_bucket","arn:aws:s3:::$MINIO_OPS_BUCKET"]},
 {"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::$read_bucket/*"]},
 {"Effect":"Allow","Action":["s3:GetObject","s3:PutObject","s3:DeleteObject","s3:AbortMultipartUpload","s3:ListMultipartUploadParts"],"Resource":["arn:aws:s3:::$write_bucket/*"]},
 {"Effect":"Allow","Action":["s3:GetObject","s3:PutObject"],"Resource":["arn:aws:s3:::$MINIO_OPS_BUCKET/*"]}
]}
JSON
    mc admin policy create local "$policy_name" "/tmp/$policy_name.json" >/dev/null
}
make_policy rag-silver "$MINIO_BUCKET" "$MINIO_SILVER_BUCKET"
make_policy rag-gold "$MINIO_SILVER_BUCKET" "$MINIO_GOLD_BUCKET"
cat > /tmp/rag-bronze.json <<JSON
{"Version":"2012-10-17","Statement":[
 {"Effect":"Allow","Action":["s3:GetBucketLocation","s3:ListBucket"],"Resource":["arn:aws:s3:::$MINIO_BUCKET"]},
 {"Effect":"Allow","Action":["s3:GetObject","s3:PutObject"],"Resource":["arn:aws:s3:::$MINIO_BUCKET/*"]}
]}
JSON
mc admin policy create local rag-bronze /tmp/rag-bronze.json >/dev/null
mc admin user add local "$MINIO_BRONZE_USER" "$MINIO_BRONZE_PASSWORD" >/dev/null
mc admin policy attach local rag-bronze --user "$MINIO_BRONZE_USER" >/dev/null
mc admin user add local "$MINIO_SILVER_USER" "$MINIO_SILVER_PASSWORD" >/dev/null
mc admin user add local "$MINIO_GOLD_USER" "$MINIO_GOLD_PASSWORD" >/dev/null
mc admin policy attach local rag-silver --user "$MINIO_SILVER_USER" >/dev/null
mc admin policy attach local rag-gold --user "$MINIO_GOLD_USER" >/dev/null
echo 'Buckets and application policies are ready.'
