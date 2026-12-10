app_name        = "virtualzarr-gen"
default_tags    = {}
stage   = "ops"
app_version = "1.0"
output_bucket = ["podaac-ops-services-cloud-optimizer", "podaac-ops-cumulus-public", "podaac-uat-cumulus-public"]
image_name = "ghcr.io/podaac/virtualzarr-gen:ops"
ssm_cnm_publisher_principals_name = "/service/virtualzarr-gen/cnm-publisher-principals"
# Let other accounts (UAT) subscribe their inbox queue to this stage's topic.
# The SSM parameter must exist in the OPS account before the next /deploy ops
# (see variables.tf for the command), otherwise the plan fails on a missing parameter.
ssm_cnm_subscriber_principals_name = "/service/virtualzarr-gen/cnm-subscriber-principals"
# Append writes the icechunk stores into the Cumulus public bucket (must also be in output_bucket for IAM).
store_bucket = "podaac-ops-cumulus-public"

# SSM parameter names (not secret values) for Earthdata credentials used by the append Lambda.
ssm_edl_username_name = "generate-edl-username"
ssm_edl_password_name = "generate-edl-password"
