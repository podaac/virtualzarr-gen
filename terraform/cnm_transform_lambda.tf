/* ---------------------------------------------------------
   CNM-R Transform Lambda: SNS → inbox SQS → transform → SQS FIFO

   The inbox queue sits between SNS and the Lambda so a failed transform is
   retried and, after repeated failures, lands in a DLQ (with an alarm) instead
   of being dropped by SNS's asynchronous Lambda invocation.
   --------------------------------------------------------- */

# --- Lambda package ---

data "archive_file" "cnm_transform_zip" {
  type        = "zip"
  source_file = "${path.module}/cnm_transform_lambda.py"
  output_path = "${path.module}/cnm_transform_lambda.zip"
}

# --- Lambda Function ---

resource "aws_lambda_function" "cnm_transform" {
  function_name = "${local.resource_prefix}-cnm-transform"
  role          = aws_iam_role.cnm_transform_role.arn

  handler = "cnm_transform_lambda.handler"
  runtime = "python3.12"

  timeout     = 60
  memory_size = 128

  filename         = data.archive_file.cnm_transform_zip.output_path
  source_code_hash = data.archive_file.cnm_transform_zip.output_base64sha256

  environment {
    variables = {
      APPEND_QUEUE_URL     = aws_sqs_queue.append_granule.url
      COLLECTION_ALLOWLIST = var.cnm_collection_allowlist
    }
  }

  tags = {
    Name = "${local.resource_prefix}-cnm-transform"
  }
}

# --- Owned CNM-R SNS Topic ---
# We own this topic (rather than subscribing to Cumulus's shared response
# topic). Cumulus is configured to publish CNM-R messages here; the access
# policy below grants the configured publisher principals sns:Publish.

resource "aws_sns_topic" "cnm_response" {
  name = "${local.resource_prefix}-cnm-response"

  tags = {
    Name = "${local.resource_prefix}-cnm-response"
  }
}

data "aws_ssm_parameter" "cnm_publisher_principals" {
  count = var.ssm_cnm_publisher_principals_name != "" ? 1 : 0
  name  = var.ssm_cnm_publisher_principals_name
}

locals {
  # Always include this account's root, then add any extra principals from
  # the tfvars list and/or the SSM parameter on top.
  cnm_publisher_principals = distinct(concat(
    ["arn:aws:iam::${data.aws_caller_identity.current.account_id}:root"],
    var.cnm_publisher_principal_arns,
    var.ssm_cnm_publisher_principals_name != ""
    # Only entries starting with "arn:" are used, so a placeholder like
    # "none" (SSM can't store empty values) adds nothing.
    ? [for a in split(",", data.aws_ssm_parameter.cnm_publisher_principals[0].value) : trimspace(a) if startswith(trimspace(a), "arn:")]
    : [],
  ))
}

# Other accounts allowed to subscribe their own inbox queue to this topic
# (topic-owner side of the cross-account feed). Off unless the SSM name is set.
data "aws_ssm_parameter" "cnm_subscriber_principals" {
  count = var.ssm_cnm_subscriber_principals_name != "" ? 1 : 0
  name  = var.ssm_cnm_subscriber_principals_name
}

locals {
  cnm_subscriber_principals = var.ssm_cnm_subscriber_principals_name != "" ? [
    for a in split(",", data.aws_ssm_parameter.cnm_subscriber_principals[0].value) : trimspace(a)
    if startswith(trimspace(a), "arn:")
  ] : []
}

# Another account's CNM-R topic to feed this stage's inbox queue from
# (subscriber side). Off unless the SSM name is set.
data "aws_ssm_parameter" "external_cnm_topic_arn" {
  count = var.ssm_external_cnm_topic_arn_name != "" ? 1 : 0
  name  = var.ssm_external_cnm_topic_arn_name
}

resource "aws_sns_topic_policy" "cnm_response" {
  arn = aws_sns_topic.cnm_response.arn

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat([
      {
        # Account owner retains full control of the topic. Topic resource
        # policies only accept resource-scoped actions (not SNS:* which would
        # include account-level actions and is rejected as "out of service
        # scope"); this is the standard owner action set.
        Sid       = "Owner"
        Effect    = "Allow"
        Principal = { AWS = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:root" }
        Action = [
          "SNS:GetTopicAttributes",
          "SNS:SetTopicAttributes",
          "SNS:AddPermission",
          "SNS:RemovePermission",
          "SNS:DeleteTopic",
          "SNS:Subscribe",
          "SNS:ListSubscriptionsByTopic",
          "SNS:Publish",
        ]
        Resource = aws_sns_topic.cnm_response.arn
      },
      {
        # Publishers (e.g. the Cumulus publish role). Defaults to this account
        # when var.cnm_publisher_principal_arns is empty.
        Sid    = "AllowPublish"
        Effect = "Allow"
        Principal = {
          AWS = local.cnm_publisher_principals
        }
        Action   = "SNS:Publish"
        Resource = aws_sns_topic.cnm_response.arn
      },
      ],
      var.ssm_cnm_subscriber_principals_name != "" ? [
        {
          # Other accounts (e.g. UAT) may subscribe their inbox queue to this
          # topic. Narrowed to SQS endpoints named like our inbox queues.
          Sid       = "AllowCrossAccountSubscribe"
          Effect    = "Allow"
          Principal = { AWS = local.cnm_subscriber_principals }
          Action    = "SNS:Subscribe"
          Resource  = aws_sns_topic.cnm_response.arn
          Condition = {
            StringEquals = { "sns:Protocol" = "sqs" }
            StringLike   = { "sns:Endpoint" = "arn:aws:sqs:${var.region}:*:service-virtualzarr-gen-*-cnm-inbox" }
          }
        },
      ] : [],
    )
  })
}

# --- Inbox queue: SNS -> standard SQS (durable, retryable) ---

resource "aws_sqs_queue" "cnm_inbox_dlq" {
  name                      = "${local.resource_prefix}-cnm-inbox-dlq"
  message_retention_seconds = 1209600 # 14 days

  tags = {
    Name = "${local.resource_prefix}-cnm-inbox-dlq"
  }
}

resource "aws_sqs_queue" "cnm_inbox" {
  name                       = "${local.resource_prefix}-cnm-inbox"
  visibility_timeout_seconds = 360     # >= 6x the transform Lambda timeout (60s)
  message_retention_seconds  = 1209600 # 14 days

  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.cnm_inbox_dlq.arn
    maxReceiveCount     = 3
  })

  tags = {
    Name = "${local.resource_prefix}-cnm-inbox"
  }
}

# Only the owned CNM-R topic may send to the inbox queue.
resource "aws_sqs_queue_policy" "cnm_inbox" {
  queue_url = aws_sqs_queue.cnm_inbox.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat(
      [{
        Sid       = "AllowCnmTopicSend"
        Effect    = "Allow"
        Principal = { Service = "sns.amazonaws.com" }
        Action    = "sqs:SendMessage"
        Resource  = aws_sqs_queue.cnm_inbox.arn
        Condition = { ArnEquals = { "aws:SourceArn" = aws_sns_topic.cnm_response.arn } }
      }],
      var.ssm_external_cnm_topic_arn_name != "" ? [{
        # The other account's topic may also send here.
        Sid       = "AllowExternalCnmTopicSend"
        Effect    = "Allow"
        Principal = { Service = "sns.amazonaws.com" }
        Action    = "sqs:SendMessage"
        Resource  = aws_sqs_queue.cnm_inbox.arn
        Condition = { ArnEquals = { "aws:SourceArn" = data.aws_ssm_parameter.external_cnm_topic_arn[0].value } }
      }] : [],
    )
  })
}

# --- SNS Subscription (inbox queue to the owned topic) ---
# Raw delivery: the SQS body is the CNM-R message itself (the handler also
# accepts the SNS envelope, so toggling this is safe).

resource "aws_sns_topic_subscription" "cnm_to_inbox" {
  topic_arn            = aws_sns_topic.cnm_response.arn
  protocol             = "sqs"
  endpoint             = aws_sqs_queue.cnm_inbox.arn
  raw_message_delivery = true

  depends_on = [aws_sqs_queue_policy.cnm_inbox]
}

# --- Optional: also feed the inbox from another account's CNM-R topic ---
# Created by THIS account's credentials (the queue owner). It is refused until
# the topic owner's policy allows us to subscribe, so deploy their stage first.
# If it shows PendingConfirmation, confirm it with `aws sns confirm-subscription`
# using the token in the confirmation message that lands in the inbox queue.

resource "aws_sns_topic_subscription" "external_cnm_to_inbox" {
  count                = var.ssm_external_cnm_topic_arn_name != "" ? 1 : 0
  topic_arn            = data.aws_ssm_parameter.external_cnm_topic_arn[0].value
  protocol             = "sqs"
  endpoint             = aws_sqs_queue.cnm_inbox.arn
  raw_message_delivery = true

  depends_on = [aws_sqs_queue_policy.cnm_inbox]
}

# --- Inbox -> transform Lambda ---

resource "aws_lambda_event_source_mapping" "cnm_inbox" {
  event_source_arn = aws_sqs_queue.cnm_inbox.arn
  function_name    = aws_lambda_function.cnm_transform.arn
  enabled          = true
  batch_size       = 10

  # A failed send retries only that message (see handler batchItemFailures).
  function_response_types = ["ReportBatchItemFailures"]

  depends_on = [aws_iam_role_policy.cnm_transform_inbox]
}

# --- DLQ alarm: a CNM-R that failed to transform 3 times needs attention ---

resource "aws_cloudwatch_metric_alarm" "cnm_inbox_dlq" {
  alarm_name          = "${local.resource_prefix}-cnm-inbox-dlq-not-empty"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "ApproximateNumberOfMessagesVisible"
  namespace           = "AWS/SQS"
  period              = 300
  statistic           = "Maximum"
  threshold           = 0
  alarm_description   = "A CNM-R message failed to transform 3 times and is in the cnm-inbox DLQ; its granules were not queued for append."
  treat_missing_data  = "notBreaching"

  dimensions = {
    QueueName = aws_sqs_queue.cnm_inbox_dlq.name
  }

  tags = {
    Name = "${local.resource_prefix}-cnm-inbox-dlq-alarm"
  }
}

# --- Output: hand this ARN to Cumulus so it publishes CNM-R here ---

output "cnm_response_topic_arn" {
  value       = aws_sns_topic.cnm_response.arn
  description = "SNS topic ARN that Cumulus should publish CNM-R messages to."
}

# --- IAM Role ---

resource "aws_iam_role" "cnm_transform_role" {
  name                 = "${local.resource_prefix}-cnm-transform-role"
  permissions_boundary = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:policy/NGAPShRoleBoundary"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "cnm_transform_basic" {
  role       = aws_iam_role.cnm_transform_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

resource "aws_iam_role_policy" "cnm_transform_inbox" {
  name = "inbox-read"
  role = aws_iam_role.cnm_transform_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = [
        "sqs:ReceiveMessage",
        "sqs:DeleteMessage",
        "sqs:GetQueueAttributes",
      ]
      Resource = aws_sqs_queue.cnm_inbox.arn
    }]
  })
}

resource "aws_iam_role_policy" "cnm_transform_sqs" {
  name = "sqs-send"
  role = aws_iam_role.cnm_transform_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["sqs:SendMessage"]
      Resource = aws_sqs_queue.append_granule.arn
    }]
  })
}
