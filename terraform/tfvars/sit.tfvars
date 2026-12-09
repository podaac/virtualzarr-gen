app_name        = "virtualzarr-gen"
default_tags    = {}
stage   = "sit"
app_version = "1.0"
output_bucket = ["podaac-sit-services-cloud-optimizer", "simon-vds-staging"]
image_name = "ghcr.io/podaac/virtualzarr-gen:sit"
ssm_cnm_publisher_principals_name = "/service/virtualzarr-gen/cnm-publisher-principals"
ssm_external_cnm_topic_arn_name = "/service/virtualzarr-gen/external-cnm-topic-arn"
# Append writes the icechunk stores into the services cloud-optimizer bucket (must also be in output_bucket for IAM).
store_bucket = "podaac-sit-services-cloud-optimizer"

# SSM parameter names (not secret values) for Earthdata credentials used by the append Lambda.
ssm_edl_username_name = "generate-edl-username"
ssm_edl_password_name = "generate-edl-password"
