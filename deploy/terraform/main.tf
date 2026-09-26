# One zonal GKE cluster for the evidence runs. Kafka and Flink run on
# on-demand nodes, so a spot preemption can never pose as an injected fault;
# everything else is spot. Every resource carries the streamline label, which
# script/gcp_leftovers.sh uses to prove nothing was left after destroy.
terraform {
  required_version = ">= 1.9"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 7.0"
    }
  }
}

variable "project" { type = string }

variable "region" {
  type    = string
  default = "us-central1"
}

variable "zone" {
  type    = string
  default = "us-central1-a"
}

provider "google" {
  project = var.project
  region  = var.region
  default_labels = {
    streamline = "true"
  }
}

locals {
  labels = { streamline = "true" }
}

resource "google_compute_network" "streamline" {
  name                    = "streamline"
  auto_create_subnetworks = false
}

resource "google_compute_subnetwork" "streamline" {
  name                     = "streamline"
  network                  = google_compute_network.streamline.id
  region                   = var.region
  ip_cidr_range            = "10.20.0.0/20"
  private_ip_google_access = true
  secondary_ip_range {
    range_name    = "pods"
    ip_cidr_range = "10.80.0.0/14"
  }
  secondary_ip_range {
    range_name    = "services"
    ip_cidr_range = "10.84.0.0/20"
  }
}

# Every node is private, so the whole cluster uses one NAT address for image
# pulls from public registries instead of one external address per node.
resource "google_compute_router" "streamline" {
  name    = "streamline"
  network = google_compute_network.streamline.id
  region  = var.region
}

resource "google_compute_router_nat" "streamline" {
  name                               = "streamline"
  router                             = google_compute_router.streamline.name
  region                             = var.region
  nat_ip_allocate_option             = "AUTO_ONLY"
  source_subnetwork_ip_ranges_to_nat = "ALL_SUBNETWORKS_ALL_IP_RANGES"
}

resource "google_artifact_registry_repository" "streamline" {
  repository_id = "streamline"
  location      = var.region
  format        = "DOCKER"
  labels        = local.labels
}

# The lake: Iceberg data and metadata, Flink checkpoints and savepoints.
# force_destroy stays off so that destroy cannot delete evidence data
# without someone emptying the bucket on purpose first.
resource "google_storage_bucket" "lake" {
  name                        = "streamline-lake-${var.project}"
  location                    = var.region
  force_destroy               = false
  uniform_bucket_level_access = true
  labels                      = local.labels
}

resource "google_service_account" "nodes" {
  account_id   = "streamline-nodes"
  display_name = "Streamline GKE nodes"
}

resource "google_project_iam_member" "nodes" {
  for_each = toset([
    "roles/logging.logWriter",
    "roles/monitoring.metricWriter",
    "roles/monitoring.viewer",
    "roles/artifactregistry.reader",
  ])
  project = var.project
  role    = each.value
  member  = "serviceAccount:${google_service_account.nodes.email}"
}

# Pods reach the lake as this account through Workload Identity, and only
# the lake: it holds no project-wide role.
resource "google_service_account" "workload" {
  account_id   = "streamline-workload"
  display_name = "Streamline jobs"
}

resource "google_storage_bucket_iam_member" "workload" {
  bucket = google_storage_bucket.lake.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.workload.email}"
}

resource "google_service_account_iam_member" "workload_identity" {
  service_account_id = google_service_account.workload.id
  role               = "roles/iam.workloadIdentityUser"
  member             = "serviceAccount:${var.project}.svc.id.goog[streamline/streamline]"
  depends_on         = [google_container_cluster.streamline]
}

resource "google_container_cluster" "streamline" {
  name                     = "streamline"
  location                 = var.zone
  network                  = google_compute_network.streamline.id
  subnetwork               = google_compute_subnetwork.streamline.id
  depends_on               = [google_project_iam_member.nodes]
  remove_default_node_pool = true
  initial_node_count       = 1
  node_config {
    service_account = google_service_account.nodes.email
    oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]
  }
  # GKE reports the first node pool's settings back as the cluster's
  # node_config, and any difference forces the whole cluster to be replaced.
  # The pools are managed below; this block only seeds the default pool that
  # is removed on creation.
  lifecycle {
    ignore_changes = [node_config]
  }
  deletion_protection = false
  resource_labels     = local.labels
  release_channel {
    channel = "REGULAR"
  }
  private_cluster_config {
    enable_private_nodes    = true
    enable_private_endpoint = false
    master_ipv4_cidr_block  = "172.16.20.0/28"
  }
  ip_allocation_policy {
    cluster_secondary_range_name  = "pods"
    services_secondary_range_name = "services"
  }
  # Dataplane V2 enforces the NetworkPolicy that isolates a broker in the
  # Kafka fault runs.
  datapath_provider = "ADVANCED_DATAPATH"
  workload_identity_config {
    workload_pool = "${var.project}.svc.id.goog"
  }
  logging_config {
    enable_components = ["SYSTEM_COMPONENTS"]
  }
  # Metrics come from the in-cluster Prometheus; the managed collectors are
  # off so the runs do not pay for two monitoring stacks.
  monitoring_config {
    enable_components = ["SYSTEM_COMPONENTS"]
    managed_prometheus {
      enabled = false
    }
  }
}

locals {
  # name => machine, nodes, spot, and whether the pool autoscales. The
  # project's 48-CPU quota fits two compute nodes beside the fixed pools, and
  # a pool allowed to shrink between runs once could not grow back within
  # that quota, so the compute pool holds at two.
  pools = {
    system  = { machine = "n2-standard-4", nodes = 2, spot = true, autoscale = false }
    kafka   = { machine = "n2-standard-4", nodes = 3, spot = false, autoscale = false }
    flink   = { machine = "n2-standard-4", nodes = 3, spot = false, autoscale = false }
    compute = { machine = "n2-standard-8", nodes = 2, spot = true, autoscale = true }
  }
}

resource "google_container_node_pool" "pool" {
  for_each           = local.pools
  name               = each.key
  cluster            = google_container_cluster.streamline.id
  location           = var.zone
  node_count         = each.value.autoscale ? null : each.value.nodes
  initial_node_count = each.value.autoscale ? 0 : null
  dynamic "autoscaling" {
    for_each = each.value.autoscale ? [1] : []
    content {
      min_node_count = each.value.nodes
      max_node_count = each.value.nodes
    }
  }
  node_config {
    machine_type = each.value.machine
    spot         = each.value.spot
    # Standard boot disks keep the SSD quota for the Kafka volumes.
    disk_size_gb    = 50
    disk_type       = "pd-standard"
    resource_labels = local.labels
    labels          = { "streamline.dev/pool" = each.key }
    service_account = google_service_account.nodes.email
    oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]
    workload_metadata_config {
      mode = "GKE_METADATA"
    }
    dynamic "taint" {
      for_each = each.key == "system" ? [] : [1]
      content {
        key    = "streamline.dev/pool"
        value  = each.key
        effect = "NO_SCHEDULE"
      }
    }
  }
}

# Cloud Build runs as its own account too, staging source in a bucket that
# holds nothing but build inputs.
resource "google_service_account" "build" {
  account_id   = "streamline-build"
  display_name = "Streamline image builds"
}

resource "google_project_iam_member" "build" {
  for_each = toset([
    "roles/logging.logWriter",
    "roles/artifactregistry.writer",
  ])
  project = var.project
  role    = each.value
  member  = "serviceAccount:${google_service_account.build.email}"
}

resource "google_storage_bucket" "build" {
  name                        = "streamline-build-${var.project}"
  location                    = var.region
  force_destroy               = true
  uniform_bucket_level_access = true
  labels                      = local.labels
}

resource "google_storage_bucket_iam_member" "build" {
  bucket = google_storage_bucket.build.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_service_account.build.email}"
}

output "registry" {
  value = "${var.region}-docker.pkg.dev/${var.project}/${google_artifact_registry_repository.streamline.repository_id}"
}

output "get_credentials" {
  value = "gcloud container clusters get-credentials streamline --zone ${var.zone} --project ${var.project}"
}

output "lake_bucket" {
  value = google_storage_bucket.lake.name
}

output "workload_service_account" {
  value = google_service_account.workload.email
}

output "build_service_account" {
  value = google_service_account.build.id
}

output "build_bucket" {
  value = google_storage_bucket.build.name
}
