#!/usr/bin/env bash
# Uploads the code and creates or updates the insightflow stack.
# GitHub Actions runs this on every push to main, with the values from the repo secrets.
set -euo pipefail
cd "$(dirname "$0")/.."

: "${WISTIA_TOKEN:?add WISTIA_TOKEN to the GitHub secrets}"
: "${SLACK_WEBHOOK_URL:?add SLACK_WEBHOOK_URL to the GitHub secrets}"
: "${DASHBOARD_ALLOWED_CIDR:?add DASHBOARD_ALLOWED_CIDR to the GitHub secrets}"

ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
CODE_BUCKET="insightflow-code-$ACCOUNT"

aws s3 sync src/glue_jobs "s3://$CODE_BUCKET/glue/" --exclude "*" --include "*.py"
aws s3 cp sql/views.sql "s3://$CODE_BUCKET/glue/views.sql"
aws s3 sync dashboard "s3://$CODE_BUCKET/dashboard/" --delete --exclude "*__pycache__*" --exclude "demo/*"

aws cloudformation package --template-file infra/insightflow.yaml \
  --s3-bucket "$CODE_BUCKET" --s3-prefix packages --output-template-file packaged.yaml >/dev/null

aws cloudformation deploy --stack-name insightflow --template-file packaged.yaml \
  --capabilities CAPABILITY_NAMED_IAM --no-fail-on-empty-changeset \
  --parameter-overrides \
  CodeBucket="$CODE_BUCKET" \
  WistiaToken="$WISTIA_TOKEN" \
  SlackWebhookUrl="$SLACK_WEBHOOK_URL" \
  CloseSignatureKey="${CLOSE_SIGNATURE_KEY:-}" \
  CalendlySigningKey="${CALENDLY_SIGNING_KEY:-}" \
  AllowUnsignedWebhooks="${ALLOW_UNSIGNED_WEBHOOKS:-false}" \
  MediaChannels="${MEDIA_CHANNELS:-none}" \
  DashboardAllowedCidr="$DASHBOARD_ALLOWED_CIDR"

aws cloudformation describe-stacks --stack-name insightflow \
  --query "Stacks[0].Outputs[?ends_with(OutputKey, 'WebhookUrl')].[OutputKey,OutputValue]" --output table
