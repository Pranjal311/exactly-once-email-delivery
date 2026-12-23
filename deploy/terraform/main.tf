# GCP deployment (not applied; see README). Maps each local component to its
# managed GCP service:
#   app-db / provider-db -> Cloud SQL for PostgreSQL 16 (regional HA)
#   pubsub emulator      -> Pub/Sub topics + subscriptions
#   api / worker / dispatcher -> Cloud Run (min 2 instances each)
#   nginx lb             -> Cloud Run's built-in load balancing (+ external HTTPS LB)
#   secrets              -> Secret Manager
terraform {
  required_version = ">= 1.6"
  required_providers {
    google = { source = "hashicorp/google", version = "~> 6.0" }
    random = { source = "hashicorp/random", version = "~> 3.6" }
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}

variable "project_id" { type = string }
variable "region" {
  type    = string
  default = "europe-west1"
}
variable "image" {
  type        = string
  description = "Container image, e.g. europe-west1-docker.pkg.dev/PROJECT/emailcamp/app:TAG"
}
variable "provider_url" {
  type        = string
  description = "Base URL of the real email provider"
}

locals {
  services = ["sqladmin", "run", "pubsub", "secretmanager", "artifactregistry", "servicenetworking", "compute"]
}

resource "google_project_service" "apis" {
  for_each           = toset(local.services)
  service            = "${each.value}.googleapis.com"
  disable_on_destroy = false
}

resource "google_artifact_registry_repository" "repo" {
  location      = var.region
  repository_id = "emailcamp"
  format        = "DOCKER"
}

# ---------------- Networking ----------------
# Cloud SQL gets a private IP only (no public endpoint). That needs a reserved
# range peered with Google's service network; Cloud Run reaches it through
# Direct VPC egress.
data "google_compute_network" "default" {
  name = "default"
}

data "google_compute_subnetwork" "default" {
  name   = "default"
  region = var.region
}

resource "google_compute_global_address" "sql_private_range" {
  name          = "emailcamp-sql-range"
  purpose       = "VPC_PEERING"
  address_type  = "INTERNAL"
  prefix_length = 16
  network       = data.google_compute_network.default.id
}

resource "google_service_networking_connection" "sql" {
  network                 = data.google_compute_network.default.id
  service                 = "servicenetworking.googleapis.com"
  reserved_peering_ranges = [google_compute_global_address.sql_private_range.name]
  depends_on              = [google_project_service.apis]
}

# ---------------- Cloud SQL ----------------
resource "google_sql_database_instance" "app" {
  name             = "emailcamp-app"
  database_version = "POSTGRES_16"
  region           = var.region
  settings {
    tier              = "db-custom-8-32768"
    availability_type = "REGIONAL" # synchronous standby, automatic failover
    disk_autoresize   = true
    backup_configuration {
      enabled                        = true
      point_in_time_recovery_enabled = true
    }
    ip_configuration {
      ipv4_enabled    = false
      private_network = data.google_compute_network.default.id
    }
    database_flags {
      name  = "max_connections"
      value = "800"
    }
  }
  deletion_protection = true
  depends_on          = [google_project_service.apis, google_service_networking_connection.sql]
}

resource "google_sql_database" "app" {
  name     = "emailcamp"
  instance = google_sql_database_instance.app.name
}

resource "random_password" "db" {
  for_each = toset(["migrator", "app_api", "app_system"])
  length   = 32
  special  = false
}

resource "google_sql_user" "users" {
  for_each = random_password.db
  name     = each.key
  instance = google_sql_database_instance.app.name
  password = each.value.result
}

# ---------------- Secrets ----------------
resource "google_secret_manager_secret" "s" {
  for_each  = toset(["api-database-url", "system-database-url", "migrate-database-url", "webhook-secret"])
  secret_id = each.value
  replication {
    auto {}
  }
}

locals {
  db_host = google_sql_database_instance.app.private_ip_address
  dsn = {
    "api-database-url"     = "postgres://app_api:${random_password.db["app_api"].result}@${local.db_host}:5432/emailcamp"
    "system-database-url"  = "postgres://app_system:${random_password.db["app_system"].result}@${local.db_host}:5432/emailcamp"
    "migrate-database-url" = "postgres://migrator:${random_password.db["migrator"].result}@${local.db_host}:5432/emailcamp"
  }
}

resource "google_secret_manager_secret_version" "dsn" {
  for_each    = local.dsn
  secret      = google_secret_manager_secret.s[each.key].id
  secret_data = each.value
}

# webhook-secret's value is set out of band (shared with the provider).

# ---------------- Pub/Sub ----------------
resource "google_pubsub_topic" "t" {
  for_each = toset(["campaign-expand", "campaign-send"])
  name     = each.value
}

resource "google_pubsub_topic" "dead_letter" {
  name = "campaign-dead-letter"
}

resource "google_pubsub_subscription" "workers" {
  for_each             = google_pubsub_topic.t
  name                 = "${each.value.name}-workers"
  topic                = each.value.id
  ack_deadline_seconds = 60
  retry_policy {
    minimum_backoff = "1s"
    maximum_backoff = "30s"
  }
  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.dead_letter.id
    max_delivery_attempts = 50 # the dispatcher re-kicks from Postgres anyway
  }
}

# ---------------- Service account ----------------
resource "google_service_account" "app" {
  account_id = "emailcamp-app"
}

resource "google_project_iam_member" "app" {
  for_each = toset(["roles/pubsub.editor", "roles/secretmanager.secretAccessor", "roles/cloudsql.client"])
  project  = var.project_id
  role     = each.value
  member   = "serviceAccount:${google_service_account.app.email}"
}

# ---------------- Cloud Run ----------------
locals {
  run = {
    api        = { cmd = "/app/api", min = 2, max = 20, public = true, cpu_always = false }
    worker     = { cmd = "/app/worker", min = 2, max = 50, public = false, cpu_always = true }
    dispatcher = { cmd = "/app/dispatcher", min = 2, max = 4, public = false, cpu_always = true }
  }
}

resource "google_cloud_run_v2_service" "svc" {
  for_each = local.run
  name     = "emailcamp-${each.key}"
  location = var.region
  ingress  = each.value.public ? "INGRESS_TRAFFIC_ALL" : "INGRESS_TRAFFIC_INTERNAL_ONLY"

  template {
    service_account = google_service_account.app.email
    scaling {
      min_instance_count = each.value.min
      max_instance_count = each.value.max
    }
    vpc_access {
      network_interfaces {
        network    = data.google_compute_network.default.id
        subnetwork = data.google_compute_subnetwork.default.id
      }
      egress = "PRIVATE_RANGES_ONLY"
    }
    containers {
      image   = var.image
      command = [each.value.cmd]
      resources {
        cpu_idle = !each.value.cpu_always # workers pull from Pub/Sub: CPU always on
        limits   = { cpu = "2", memory = "1Gi" }
      }
      env {
        name  = "PROVIDER_URL"
        value = var.provider_url
      }
      env {
        name  = "PUBSUB_PROJECT_ID"
        value = var.project_id
      }
      dynamic "env" {
        for_each = { API_DATABASE_URL = "api-database-url", SYSTEM_DATABASE_URL = "system-database-url", WEBHOOK_SECRET = "webhook-secret" }
        content {
          name = env.key
          value_source {
            secret_key_ref {
              secret  = google_secret_manager_secret.s[env.value].secret_id
              version = "latest"
            }
          }
        }
      }
    }
  }
  depends_on = [google_project_service.apis]
}

# Migrations run as a Cloud Run job before each rollout (deploy.sh).
resource "google_cloud_run_v2_job" "migrate" {
  name     = "emailcamp-migrate"
  location = var.region
  template {
    template {
      service_account = google_service_account.app.email
      vpc_access {
        network_interfaces {
          network    = data.google_compute_network.default.id
          subnetwork = data.google_compute_subnetwork.default.id
        }
        egress = "PRIVATE_RANGES_ONLY"
      }
      containers {
        image   = var.image
        command = ["/app/migrate"]
        env {
          name = "MIGRATE_DATABASE_URL"
          value_source {
            secret_key_ref {
              secret  = google_secret_manager_secret.s["migrate-database-url"].secret_id
              version = "latest"
            }
          }
        }
      }
    }
  }
}

resource "google_cloud_run_v2_service_iam_member" "public_api" {
  name     = google_cloud_run_v2_service.svc["api"].name
  location = var.region
  role     = "roles/run.invoker"
  member   = "allUsers" # tenant auth is done at the gateway (README assumption)
}

output "api_url" {
  value = google_cloud_run_v2_service.svc["api"].uri
}
