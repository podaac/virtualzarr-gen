variable "app_name" {
    default = "virtualzarr-gen"
    type = string
}

variable "app_version" {
    type = string
}

variable "default_tags" {
    type = map(string)
    default = {}
}

variable "stage" {
    type = string
}

variable "output_bucket" {
    type = list(string)
}

# Optional override for where icechunk stores are written. Leave empty to use
# the per-stage default (see local.store_bucket in locals.tf). The bucket must
# also be listed in output_bucket so the IAM policies grant access to it.
variable "store_bucket" {
    type    = string
    default = ""
}

variable "region" {
    default = "us-west-2"
    type = string
}

variable "ami_id_ssm_name" {
    default = "/ngap/amis/image_id_ecs_al2023_x86"
    description = "Name of the SSM Parameter that contains the NGAP approved ECS AMI ID."
}

variable "image_name" {
  description = "ECS container image name"
  type        = string
  default     = "ghcr.io/podaac/virtualzarr-gen:main"
}

variable "append_lambda_max_concurrency" {
  description = "Max concurrent Lambda invocations for the append queue (one per collection)"
  type        = number
  default     = 10
}

# We now OWN the CNM-R topic (aws_sns_topic.cnm_response) and point Cumulus at
# it, instead of subscribing to Cumulus's shared response topic. This variable
# lists the principals allowed to publish to our topic (e.g. the Cumulus publish
# role ARN). Empty = allow this account's root (fine when Cumulus is same-account).
variable "cnm_publisher_principal_arns" {
  description = "IAM ARNs allowed to publish to the owned CNM-R SNS topic. Empty defaults to this account root."
  type        = list(string)
  default     = []
}

# Name of an SSM parameter holding the principals allowed to publish to the
# CNM-R topic. Keeps account IDs out of the repo and out of plan output (SSM
# values are sensitive). These are ADDED to this account's root (always
# allowed) and to cnm_publisher_principal_arns.
#
# Parameter Store example:
#   Name:  /service/virtualzarr-gen/cnm-publisher-principals
#   Type:  StringList (String / SecureString also work)
#   Value: arn:aws:iam::111111111111:role/cumulus-sns-publish-role,arn:aws:iam::222222222222:root
#          (comma-separated ARNs, no quotes or brackets; spaces are trimmed)
#
# Create it with:
#   aws ssm put-parameter --region us-west-2 --type StringList \
#     --name /service/virtualzarr-gen/cnm-publisher-principals \
#     --value "arn:aws:iam::111111111111:role/cumulus-sns-publish-role,arn:aws:iam::222222222222:root"
variable "ssm_cnm_publisher_principals_name" {
  description = "SSM parameter name with comma-separated publisher principal ARNs for the CNM-R topic. Empty = use cnm_publisher_principal_arns."
  type        = string
  default     = ""
}

# --- Cross-account CNM-R feed (e.g. the OPS topic -> the UAT inbox queue) ---
# Both variables default to "" = off, so nothing changes until you set them.
#
# OPS (topic owner) side: SSM parameter with comma-separated principal ARNs that
# may SUBSCRIBE to this stage's CNM-R topic (typically the UAT account root).
# They may only subscribe an SQS queue named service-virtualzarr-gen-*-cnm-inbox.
#   aws ssm put-parameter --region us-west-2 --type StringList \
#     --name /service/virtualzarr-gen/cnm-subscriber-principals \
#     --value "arn:aws:iam::<UAT account id>:root"
variable "ssm_cnm_subscriber_principals_name" {
  description = "SSM parameter name with comma-separated principal ARNs allowed to subscribe to the CNM-R topic. Empty = no cross-account subscribers."
  type        = string
  default     = ""
}

# UAT (subscriber) side: SSM parameter holding the ARN of another account's CNM-R
# topic to feed this stage's inbox queue from. Deploy the topic owner's stage
# first: the Subscribe call is refused until their topic policy allows it.
#   aws ssm put-parameter --region us-west-2 --type String \
#     --name /service/virtualzarr-gen/external-cnm-topic-arn \
#     --value "arn:aws:sns:us-west-2:<OPS account id>:service-virtualzarr-gen-ops-cnm-response"
variable "ssm_external_cnm_topic_arn_name" {
  description = "SSM parameter name with the ARN of an external (other-account) CNM-R topic to subscribe the inbox queue to. Empty = off."
  type        = string
  default     = ""
}

variable "cnm_collection_allowlist" {
  description = "Comma-separated list of collection short names to process. Empty = all collections."
  type        = string
  default     = ""
}

variable "ssm_edl_username_name" {
  description = "Name of the SSM parameter holding the Earthdata (EDL) username."
  type        = string
  default     = ""
}

variable "ssm_edl_password_name" {
  description = "Name of the SSM parameter holding the Earthdata (EDL) password."
  type        = string
  default     = ""
}

variable "ssm_edl_token_name" {
  description = "Name of the SSM parameter holding an Earthdata (EDL) token. Takes precedence over username/password if set."
  type        = string
  default     = ""
}

# Direct EDL credentials (temporary alternative to SSM). Set via tfvars or
# TF_VAR_edl_* env vars. If provided, the append Lambda uses these directly.
# NOTE: these end up in terraform state in plaintext; prefer SSM for anything
# long-lived.
variable "edl_username" {
  description = "Earthdata (EDL) username set directly on the append Lambda."
  type        = string
  default     = ""
  sensitive   = true
}

variable "edl_password" {
  description = "Earthdata (EDL) password set directly on the append Lambda."
  type        = string
  default     = ""
  sensitive   = true
}

variable "edl_token" {
  description = "Earthdata (EDL) token set directly on the append Lambda. Takes precedence over username/password."
  type        = string
  default     = ""
  sensitive   = true
}
