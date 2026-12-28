#!/usr/bin/env bash
# Stops the daily run and the dashboard server. Webhooks keep working.
set -euo pipefail
ID=$(aws cloudformation describe-stacks --stack-name insightflow \
  --query "Stacks[0].Outputs[?OutputKey=='DashboardServerId'].OutputValue" --output text)
aws glue stop-trigger --name insightflow-start-daily
aws ec2 stop-instances --instance-ids "$ID" >/dev/null
echo "Paused. Run scripts/resume.sh to start again."
