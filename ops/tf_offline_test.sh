#!/bin/sh
# Offline `terraform test` of a root: a COPY of the root without its S3 backend block (the test would
# otherwise try the backend's credentials), no AWS credentials in the environment, and mock providers
# only. No AWS call. Usage: ops/tf_offline_test.sh infra/terraform/envs/scale
set -eu
src="$1"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
cp -R "$src"/. "$tmp"/
rm -rf "$tmp/.terraform" "$tmp/terraform.tfvars"
python3 - "$tmp/versions.tf" <<'PY'
import re, sys
p = sys.argv[1]
s = open(p).read()
i = s.find('backend "s3"')
if i >= 0:
    j = s.index("{", i)
    depth, k = 0, j
    while True:
        depth += s[k] == "{"
        depth -= s[k] == "}"
        k += 1
        if depth == 0:
            break
    s = s[:i] + s[k:]
open(p, "w").write(s)
PY
env -u AWS_PROFILE -u AWS_ACCESS_KEY_ID -u AWS_SECRET_ACCESS_KEY -u AWS_SESSION_TOKEN \
    AWS_EC2_METADATA_DISABLED=true TF_IN_AUTOMATION=1 \
    sh -c "terraform -chdir='$tmp' init -input=false >/dev/null && terraform -chdir='$tmp' test -no-color"
