# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2026 Andrew Stevens

variable "project_id" {
  type        = string
  description = "GCP project ID where Tollgate will be deployed."
}

variable "region" {
  type        = string
  description = "GCP region for Cloud Run, Cloud SQL, Memorystore, and Artifact Registry. Required - no default."
}

variable "name_prefix" {
  type        = string
  description = "Prefix applied to all created resources to allow multiple environments per project."
  default     = "tollgate"
}

variable "image" {
  type        = string
  description = "Fully qualified container image, e.g. {region}-docker.pkg.dev/{project}/tollgate/tollgate:{tag}."
}

variable "cloud_sql_tier" {
  type        = string
  description = <<-EOT
    Cloud SQL machine tier. A tier starting db-perf-optimized- gives an
    Enterprise Plus instance; any other tier (shared core such as db-f1-micro,
    or db-custom-*) gives an Enterprise instance. Tiers that need Hyperdisk
    (C4A, C4, C4D, N4) are not supported, because the module uses an SSD
    persistent disk.
  EOT
  default     = "db-f1-micro"
}

variable "deletion_protection" {
  type        = bool
  description = <<-EOT
    Stops Terraform from deleting the Cloud SQL instance, which holds the spend
    ledger, and the Cloud Run service, so that `terraform destroy` is refused
    before anything holding data is deleted. Set it to false and apply before
    `terraform destroy`. Terraform-side only: deletion from the console or
    gcloud is not blocked.
  EOT
  default     = true
}

variable "cloud_sql_disk_size_gb" {
  type        = number
  description = "Initial Cloud SQL disk size in GB."
  default     = 20
}

variable "provider_env" {
  type = map(string)
  description = <<-EOT
    Extra TOLLGATE_* environment variables for the Cloud Run container, for
    enabling upstream providers.

    Every provider is DISABLED by default, so leaving this empty deploys a
    gateway that answers health, metrics and the console and refuses every
    proxied request: `400 unpriced` on the buffered routes, `503 backend_error`
    on the streaming ones. That is fail-closed and intended; this variable is
    how you opt in.

    Example, Vertex only (no secret needed, the runtime service account carries
    the credential):

      provider_env = {
        TOLLGATE_PROVIDERS__VERTEX__ENABLED  = "true"
        TOLLGATE_PROVIDERS__VERTEX__PROJECT  = "my-project"
        TOLLGATE_PROVIDERS__VERTEX__LOCATION = "us-central1"
      }

    Do NOT put an API key here. Values land in Terraform state in plaintext.
    For Anthropic or a custom OpenAI-compatible upstream, add the key to Secret
    Manager and reference it in cloudrun.tf the way the database URL is. The
    same applies to an egress proxy URL that carries a user name or password.
  EOT
  default     = {}

  validation {
    # Every secret-shaped name, not just API_KEY. Vertex takes a static OAuth
    # token via ACCESS_TOKEN, which is exactly as sensitive and would otherwise
    # have sailed through this guard into Terraform state.
    condition = !anytrue([
      for k in keys(var.provider_env) :
      can(regex("API_KEY|ACCESS_TOKEN|SECRET|PASSWORD|PEPPER|CREDENTIAL|DATABASE__URL", k))
    ])
    error_message = "Do not pass credentials through provider_env: Terraform state stores them in plaintext. Put the value in Secret Manager and reference it with a secret_key_ref in cloudrun.tf, the way the database URL and the API-key pepper already are."
  }

  validation {
    # A URL with a user name or password in any value, such as an egress proxy
    # URL with credentials. The first rule refuses any @ after any scheme://, so
    # it also refuses an @ later in a path, and it does not see values without
    # ://. The second refuses any @ at all under the egress proxy key. The key
    # is compared after removing every whitespace character anywhere in it,
    # ignoring case and reading a dot as __. Tollgate trims Unicode whitespace
    # from both ends of the key and from the part after the TOLLGATE_ prefix,
    # so it reads all of those forms as the same key. Removing whitespace from
    # the middle too refuses some keys Tollgate would not read, which is safe.
    # The class is RE2's \s plus \pZ, vertical tab and next line, which is
    # the Unicode whitespace set that Rust's trim uses.
    condition = !anytrue([
      for k, v in var.provider_env :
      can(regex("[A-Za-z][A-Za-z0-9+.-]*://[^@]*@", v))
      || (replace(replace(upper(k), "/[\\s\\pZ\u000B\u0085]/", ""), ".", "__") == "TOLLGATE_PROVIDERS__EGRESS_PROXY" && strcontains(v, "@"))
    ])
    error_message = "A provider_env value contains a URL with a user name or password. Terraform state stores it in plaintext. Put a credential-bearing egress proxy URL in Secret Manager instead."
  }
}

variable "valkey_node_type" {
  type        = string
  description = "Memorystore for Valkey node type (e.g. SHARED_CORE_NANO, STANDARD_SMALL)."
  default     = "SHARED_CORE_NANO"
}

variable "valkey_shard_count" {
  type = number
  description = <<-EOT
    Memorystore for Valkey shard count. Must be 1.

    The module creates the instance with cluster mode disabled, which has
    exactly one shard. A request reserves against several budgets at once (its
    key, the provider, the model, the global one) in one Lua script, and that
    needs every counter in one keyspace. Kept as a variable so existing tfvars
    that set it to 1 still apply.
  EOT
  default     = 1

  validation {
    condition     = var.valkey_shard_count == 1
    error_message = "The Valkey instance runs with cluster mode disabled, which has exactly one shard. See the description above."
  }
}

variable "valkey_engine_version" {
  type        = string
  description = "Memorystore for Valkey engine version."
  default     = "VALKEY_8_0"
}

variable "cloud_run_min_instances" {
  type        = number
  description = "Cloud Run minimum instances."
  default     = 0
}

variable "cloud_run_max_instances" {
  type        = number
  description = "Cloud Run maximum instances."
  default     = 10
}

variable "cloud_run_concurrency" {
  type        = number
  description = "Maximum concurrent requests per Cloud Run instance."
  default     = 80
}

variable "allow_public_invoke" {
  type        = bool
  description = "Whether to grant allUsers the run.invoker role. Set false for VPC-internal deployments."
  default     = false
}

variable "labels" {
  type        = map(string)
  description = "Labels applied to all created resources."
  default = {
    product   = "tollgate"
    component = "gateway"
  }
}
