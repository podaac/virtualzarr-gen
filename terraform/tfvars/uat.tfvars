app_name        = "virtualzarr-gen"
default_tags    = {}
stage   = "uat"
app_version = "1.0"
output_bucket = ["podaac-uat-services-cloud-optimizer", "simon-vds-staging", "podaac-uat-cumulus-public"]
image_name = "ghcr.io/podaac/virtualzarr-gen:uat"
#image_name = "ghcr.io/podaac/virtualzarr-gen:0.4.0a202611231926"
ssm_cnm_publisher_principals_name = "/service/virtualzarr-gen/cnm-publisher-principals"
# Also feed the UAT inbox from the OPS CNM-R topic. Needs the OPS topic policy to allow
# this account to subscribe (statement AllowCrossAccountSubscribe; added by hand in OPS,
# later by `terraform apply` in OPS) and the SSM parameter below to exist in this account.
ssm_external_cnm_topic_arn_name = "/service/virtualzarr-gen/external-cnm-topic-arn"
# Append writes the icechunk stores into the Cumulus public bucket (must also be in output_bucket for IAM).
store_bucket = "podaac-uat-cumulus-public"

# SSM parameter names (not secret values) for Earthdata credentials used by the append Lambda.
ssm_edl_username_name = "generate-edl-username"
ssm_edl_password_name = "generate-edl-password"
