# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2026 Andrew Stevens
#
# Copy to terraform.tfvars and fill in.
project_id = "your-gcp-project"
region     = "australia-southeast1" # required, no default
image      = "australia-southeast1-docker.pkg.dev/your-gcp-project/tollgate/tollgate:latest"

# First deploy only (see the README's deployment section), then remove:
# deletion_protection = false
