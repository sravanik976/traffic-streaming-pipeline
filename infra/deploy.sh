#!/usr/bin/env bash
# Packages the Lambda and deploys the CloudFormation stack.
#   ./infra/deploy.sh <artifact-bucket> [stack-name] [alert-email]
set -euo pipefail

ARTIFACT_BUCKET=${1:?usage: deploy.sh <artifact-bucket> [stack-name] [alert-email]}
STACK=${2:-traffic-stream}
EMAIL=${3:-}
KEY="lambda/alert_notifier-$(date +%Y%m%d%H%M%S).zip"

here="$(cd "$(dirname "$0")" && pwd)"
build="$(mktemp -d)"
trap 'rm -rf "$build"' EXIT

(cd "$here/../lambdas/alert_notifier" && zip -q -r "$build/alert_notifier.zip" handler.py)
aws s3 cp "$build/alert_notifier.zip" "s3://$ARTIFACT_BUCKET/$KEY"

aws cloudformation deploy \
  --stack-name "$STACK" \
  --template-file "$here/cloudformation.yaml" \
  --capabilities CAPABILITY_NAMED_IAM \
  --parameter-overrides \
      ProjectName="$STACK" \
      LambdaCodeBucket="$ARTIFACT_BUCKET" \
      LambdaCodeKey="$KEY" \
      AlertEmail="$EMAIL"

aws cloudformation describe-stacks --stack-name "$STACK" \
  --query "Stacks[0].Outputs" --output table
