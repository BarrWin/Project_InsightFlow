#!/usr/bin/env bash
# Permanently deletes everything InsightFlow created in AWS, including all stored data.
# Run it only after the 7-day run and the review are finished.
set -euo pipefail
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
read -r -p "Delete ALL InsightFlow data and services in account $ACCOUNT? Type DELETE: " answer
[ "$answer" = "DELETE" ] || { echo "Nothing was deleted."; exit 1; }

for name in bronze lake athena; do
  aws s3 rm "s3://insightflow-$name-$ACCOUNT" --recursive --only-show-errors || true
done
aws cloudformation delete-stack --stack-name insightflow
aws cloudformation wait stack-delete-complete --stack-name insightflow
aws s3 rm "s3://insightflow-code-$ACCOUNT" --recursive --only-show-errors || true
aws cloudformation delete-stack --stack-name insightflow-bootstrap
aws cloudformation wait stack-delete-complete --stack-name insightflow-bootstrap
echo "Everything is deleted."
