#!/bin/sh
# Runs inside floci once it is ready (/etc/floci/init/ready.d). Creates the local S3 buckets, the
# queues and the topics the Ingestion Service names (LLD 11.1, 11.5, 8.6). Idempotent. DEV ONLY:
# floci is an emulator, so nothing built on it is Proven (docs/build-tracker.md, section 4 and 4b).
# Bucket names are local dev names (the real ones are Platform's, LLD OQ-2). The purge queue name is
# IAM's convention, not an agreed name (LLD OQ-2).
set -eu
export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_DEFAULT_REGION=eu-west-1
aws() { command aws --region eu-west-1 --endpoint-url http://localhost:4566 "$@"; }

# Our working bucket (S3_BUCKET, LLD 4.6) and a separate bucket standing for Tender's source storage
# (SOURCE_BUCKET): the source is read by VersionId and the erase lists every object version and
# delete marker (LLD 4.6, 8.5), so both are versioned.
for bucket in ingestion-dev-objects ingestion-dev-source; do
  aws s3api head-bucket --bucket "$bucket" 2>/dev/null || aws s3api create-bucket \
    --bucket "$bucket" --create-bucket-configuration LocationConstraint=eu-west-1
  aws s3api put-bucket-versioning --bucket "$bucket" --versioning-configuration Status=Enabled
done
# The erasure ledger lives in a bucket with Object Lock (LLD 8.6).
aws s3api head-bucket --bucket ingestion-dev-ledger 2>/dev/null || aws s3api create-bucket \
  --bucket ingestion-dev-ledger --create-bucket-configuration LocationConstraint=eu-west-1 \
  --object-lock-enabled-for-bucket

for topic in tender.events iam.membership.events llm.document.events; do
  aws sns create-topic --name "$topic" >/dev/null
done

# Each inbound queue gets a <name>-dlq and a redrive policy of five receives, and is subscribed to
# its topic with raw delivery.
subscribe() { # queue topic
  aws sqs create-queue --queue-name "$1-dlq" >/dev/null
  url=$(aws sqs create-queue --queue-name "$1" --query QueueUrl --output text)
  policy=$(printf '{\\"deadLetterTargetArn\\":\\"arn:aws:sqs:eu-west-1:000000000000:%s-dlq\\",\\"maxReceiveCount\\":\\"5\\"}' "$1")
  aws sqs set-queue-attributes --queue-url "$url" --attributes "{\"RedrivePolicy\":\"$policy\"}"
  aws sns subscribe --topic-arn "arn:aws:sns:eu-west-1:000000000000:$2" --protocol sqs \
    --notification-endpoint "arn:aws:sqs:eu-west-1:000000000000:$1" \
    --attributes RawMessageDelivery=true >/dev/null
}
subscribe tender-llm-ingestion-q tender.events
subscribe membership-ingestion-q iam.membership.events

# Dev probe: a queue on our outbound topic, so published events can be read back.
aws sqs create-queue --queue-name llm-document-events-probe-q >/dev/null
aws sns subscribe --topic-arn arn:aws:sns:eu-west-1:000000000000:llm.document.events --protocol sqs \
  --notification-endpoint arn:aws:sqs:eu-west-1:000000000000:llm-document-events-probe-q \
  --attributes RawMessageDelivery=true >/dev/null
echo "floci: 3 buckets, 3 topics, 2 inbound queues with DLQs and a probe queue ready"
