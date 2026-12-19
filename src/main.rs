mod ownership;

extern crate time;

use http::Request;
use k8s_openapi::api::core::v1::{Node, Pod};
use kube::api::ListParams;
use kube::{Api, ResourceExt};
use log::{info, trace, warn};
use protobuf::Message;
use reqwest::{Client, Response, Url};
use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::fmt;
use std::time::Duration;

mod protocol {
    #![allow(renamed_and_removed_lints)]
    include!("../protocol/mod.rs");
}

use protocol::kubernetes::{
    Container, ContainerStatus, KubernetesMetrics, KubernetesMetricsBatch, OwnerReference, PodPhase,
};

use crate::ownership::{OwnershipResolver, ResourceIdentifier};

// The threshold for metrics batch size, in bytes.
// The body of a request to AppSignal will only exceed this threshold
// if a single metric somehow exceeds it.
const BATCH_SIZE_THRESHOLD: u32 = 400_000;

const DEFAULT_ENDPOINT: &str = "https://appsignal-endpoint.net";
const API_KEY_VARIABLE: &str = "APPSIGNAL_API_KEY";
const NAMESPACE_API_KEY_MAP_VARIABLE: &str = "APPSIGNAL_NAMESPACE_API_KEY_MAP";
const ENDPOINT_VARIABLE: &str = "APPSIGNAL_ENDPOINT";

type Error = Box<dyn std::error::Error + Send + Sync + 'static>;

impl KubernetesMetrics {
    pub fn from_node_json(json: serde_json::Value) -> Option<KubernetesMetrics> {
        match json["nodeName"].as_str() {
            Some(node_name) => {
                let mut metric = KubernetesMetrics::new();

                metric.set_node_name(node_name.to_string());

                metric.set_timestamp(now_timestamp());

                if let Some(cpu_usage_nano_cores) = Self::extract_i64(&json, "/cpu/usageNanoCores")
                {
                    metric.set_cpu_usage_nano_cores(cpu_usage_nano_cores);
                }

                if let Some(cpu_usage_core_nano_seconds) =
                    Self::extract_i64(&json, "/cpu/usageCoreNanoSeconds")
                {
                    metric.set_cpu_usage_core_nano_seconds(cpu_usage_core_nano_seconds);
                }

                if let Some(memory_available_bytes) =
                    Self::extract_i64(&json, "/memory/availableBytes")
                {
                    metric.set_memory_available_bytes(memory_available_bytes);
                }

                if let Some(memory_usage_bytes) = Self::extract_i64(&json, "/memory/usageBytes") {
                    metric.set_memory_usage_bytes(memory_usage_bytes);
                }

                if let Some(memory_working_set_bytes) =
                    Self::extract_i64(&json, "/memory/workingSetBytes")
                {
                    metric.set_memory_working_set_bytes(memory_working_set_bytes);
                }

                if let Some(memory_rss_bytes) = Self::extract_i64(&json, "/memory/rssBytes") {
                    metric.set_memory_rss_bytes(memory_rss_bytes);
                }

                if let Some(memory_page_faults) = Self::extract_i64(&json, "/memory/pageFaults") {
                    metric.set_memory_page_faults(memory_page_faults as i32);
                }

                if let Some(memory_major_page_faults) =
                    Self::extract_i64(&json, "/memory/majorPageFaults")
                {
                    metric.set_memory_major_page_faults(memory_major_page_faults as i32);
                }

                if let (
                    Some(memory_available_bytes),
                    Some(memory_usage_bytes),
                    Some(memory_rss_bytes),
                ) = (
                    Self::extract_f64(&json, "/memory/availableBytes"),
                    Self::extract_f64(&json, "/memory/usageBytes"),
                    Self::extract_f64(&json, "/memory/rssBytes"),
                ) {
                    metric.set_memory_usage(Self::percentage_from(
                        memory_usage_bytes - memory_rss_bytes,
                        memory_usage_bytes + memory_available_bytes - memory_rss_bytes,
                    ));
                }

                if let Some(network_rx_bytes) = Self::extract_i64(&json, "/network/rxBytes") {
                    metric.set_network_rx_bytes(network_rx_bytes);
                }

                if let Some(network_rx_errors) = Self::extract_i64(&json, "/network/rxErrors") {
                    metric.set_network_rx_errors(network_rx_errors as i32);
                }

                if let Some(network_tx_bytes) = Self::extract_i64(&json, "/network/txBytes") {
                    metric.set_network_tx_bytes(network_tx_bytes);
                }

                if let Some(network_tx_errors) = Self::extract_i64(&json, "/network/txErrors") {
                    metric.set_network_tx_errors(network_tx_errors as i32);
                }

                if let Some(fs_available_bytes) = Self::extract_i64(&json, "/fs/availableBytes") {
                    metric.set_fs_available_bytes(fs_available_bytes);
                }

                if let Some(fs_capacity_bytes) = Self::extract_i64(&json, "/fs/capacityBytes") {
                    metric.set_fs_capacity_bytes(fs_capacity_bytes);
                }

                if let Some(fs_used_bytes) = Self::extract_i64(&json, "/fs/usedBytes") {
                    metric.set_fs_used_bytes(fs_used_bytes);
                }

                if let (Some(fs_capacity_bytes), Some(fs_used_bytes)) = (
                    Self::extract_f64(&json, "/fs/capacityBytes"),
                    Self::extract_f64(&json, "/fs/usedBytes"),
                ) {
                    metric.set_disk_usage(Self::percentage_from(fs_used_bytes, fs_capacity_bytes));
                }

                if let Some(fs_inodes_free) = Self::extract_i64(&json, "/fs/inodesFree") {
                    metric.set_fs_inodes_free(fs_inodes_free);
                }

                if let Some(fs_inodes) = Self::extract_i64(&json, "/fs/inodes") {
                    metric.set_fs_inodes(fs_inodes);
                }

                if let Some(fs_inodes_used) = Self::extract_i64(&json, "/fs/inodesUsed") {
                    metric.set_fs_inodes_used(fs_inodes_used);
                }

                if let Some(rlimit_maxpid) = Self::extract_i64(&json, "/rlimit/maxpid") {
                    metric.set_rlimit_maxpid(rlimit_maxpid as i32);
                }

                if let Some(rlimit_curproc) = Self::extract_i64(&json, "/rlimit/curproc") {
                    metric.set_rlimit_curproc(rlimit_curproc as i32);
                }

                if let Some(swap_usage_bytes) = Self::extract_i64(&json, "/swap/swapUsageBytes") {
                    metric.set_swap_usage_bytes(swap_usage_bytes);
                }

                if let Some(swap_available_bytes) =
                    Self::extract_i64(&json, "/swap/swapAvailableBytes")
                {
                    metric.set_swap_available_bytes(swap_available_bytes);
                }

                if let (Some(swap_available_bytes), Some(swap_usage_bytes)) = (
                    Self::extract_f64(&json, "/swap/swapAvailableBytes"),
                    Self::extract_f64(&json, "/swap/swapUsageBytes"),
                ) {
                    metric.set_swap_usage(Self::percentage_from(
                        swap_usage_bytes,
                        swap_usage_bytes + swap_available_bytes,
                    ));
                }

                Some(metric)
            }
            _ => None,
        }
    }

    pub fn from_pod_api(pod: &Pod) -> Option<KubernetesMetrics> {
        let pod_name = pod.metadata.name.as_ref()?;
        let pod_namespace = pod.metadata.namespace.as_ref()?;
        let pod_uuid = pod.metadata.uid.as_ref()?;
        let node_name = pod.spec.as_ref()?.node_name.as_ref()?;

        let mut metric = KubernetesMetrics::new();

        metric.set_node_name(node_name.to_string());
        metric.set_pod_name(pod_name.to_string());
        metric.set_pod_namespace(pod_namespace.to_string());
        metric.set_pod_uuid(pod_uuid.to_string());
        metric.set_timestamp(now_timestamp());

        // Extract phase
        if let Some(status) = &pod.status {
            if let Some(phase) = &status.phase {
                let pod_phase = match phase.as_str() {
                    "Pending" => PodPhase::POD_PHASE_PENDING,
                    "Running" => PodPhase::POD_PHASE_RUNNING,
                    "Succeeded" => PodPhase::POD_PHASE_SUCCEEDED,
                    "Failed" => PodPhase::POD_PHASE_FAILED,
                    _ => PodPhase::POD_PHASE_UNKNOWN,
                };
                metric.set_pod_phase(pod_phase);
            }
        }

        Some(metric)
    }

    pub fn enrich_with_stats(&mut self, json: serde_json::Value) {
        if let Some(cpu_usage_nano_cores) = Self::extract_i64(&json, "/cpu/usageNanoCores") {
            self.set_cpu_usage_nano_cores(cpu_usage_nano_cores);
        }

        if let Some(cpu_usage_core_nano_seconds) =
            Self::extract_i64(&json, "/cpu/usageCoreNanoSeconds")
        {
            self.set_cpu_usage_core_nano_seconds(cpu_usage_core_nano_seconds);
        }

        if let Some(memory_usage_bytes) = Self::extract_i64(&json, "/memory/usageBytes") {
            self.set_memory_usage_bytes(memory_usage_bytes);
        }

        if let Some(memory_working_set_bytes) = Self::extract_i64(&json, "/memory/workingSetBytes")
        {
            self.set_memory_working_set_bytes(memory_working_set_bytes);
        }

        if let Some(memory_rss_bytes) = Self::extract_i64(&json, "/memory/rssBytes") {
            self.set_memory_rss_bytes(memory_rss_bytes);
        }

        if let Some(memory_page_faults) = Self::extract_i64(&json, "/memory/pageFaults") {
            self.set_memory_page_faults(memory_page_faults as i32);
        }

        if let Some(memory_major_page_faults) = Self::extract_i64(&json, "/memory/majorPageFaults")
        {
            self.set_memory_major_page_faults(memory_major_page_faults as i32);
        }

        if let Some(network_rx_bytes) = Self::extract_i64(&json, "/network/rxBytes") {
            self.set_network_rx_bytes(network_rx_bytes);
        }

        if let Some(network_rx_errors) = Self::extract_i64(&json, "/network/rxErrors") {
            self.set_network_rx_errors(network_rx_errors as i32);
        }

        if let Some(network_tx_bytes) = Self::extract_i64(&json, "/network/txBytes") {
            self.set_network_tx_bytes(network_tx_bytes);
        }

        if let Some(network_tx_errors) = Self::extract_i64(&json, "/network/txErrors") {
            self.set_network_tx_errors(network_tx_errors as i32);
        }

        if let Some(ephemeral_storage_available_bytes) =
            Self::extract_i64(&json, "/ephemeral-storage/availableBytes")
        {
            self.set_ephemeral_storage_available_bytes(ephemeral_storage_available_bytes);
        }

        if let Some(ephemeral_storage_capacity_bytes) =
            Self::extract_i64(&json, "/ephemeral-storage/capacityBytes")
        {
            self.set_ephemeral_storage_capacity_bytes(ephemeral_storage_capacity_bytes);
        }

        if let Some(ephemeral_storage_used_bytes) =
            Self::extract_i64(&json, "/ephemeral-storage/usedBytes")
        {
            self.set_ephemeral_storage_used_bytes(ephemeral_storage_used_bytes);
        }

        if let Some(ephemeral_storage_inodes_free) =
            Self::extract_i64(&json, "/ephemeral-storage/inodesFree")
        {
            self.set_ephemeral_storage_inodes_free(ephemeral_storage_inodes_free);
        }

        if let Some(ephemeral_storage_inodes) =
            Self::extract_i64(&json, "/ephemeral-storage/inodes")
        {
            self.set_ephemeral_storage_inodes(ephemeral_storage_inodes);
        }

        if let Some(ephemeral_storage_inodes_used) =
            Self::extract_i64(&json, "/ephemeral-storage/inodesUsed")
        {
            self.set_ephemeral_storage_inodes_used(ephemeral_storage_inodes_used);
        }

        if let Some(process_count) = Self::extract_i64(&json, "/process_stats/process_count") {
            self.set_process_count(process_count as i32);
        }

        if let Some(swap_usage_bytes) = Self::extract_i64(&json, "/swap/swapUsageBytes") {
            self.set_swap_usage_bytes(swap_usage_bytes);
        }
    }

    pub fn from_volume_json(
        node_name: Option<&str>,
        json: serde_json::Value,
    ) -> Option<KubernetesMetrics> {
        match (node_name, json["name"].as_str()) {
            (Some(node_name), Some(volume_name)) => {
                let mut metric = KubernetesMetrics::new();

                metric.set_node_name(node_name.to_string());
                metric.set_volume_name(volume_name.to_string());

                metric.set_timestamp(now_timestamp());

                if let Some(fs_available_bytes) = json["availableBytes"].as_i64() {
                    metric.set_fs_available_bytes(fs_available_bytes);
                }

                if let Some(fs_capacity_bytes) = json["capacityBytes"].as_i64() {
                    metric.set_fs_capacity_bytes(fs_capacity_bytes);
                }

                if let Some(fs_used_bytes) = json["usedBytes"].as_i64() {
                    metric.set_fs_used_bytes(fs_used_bytes);
                }

                if let Some(fs_inodes_free) = json["inodesFree"].as_i64() {
                    metric.set_fs_inodes_free(fs_inodes_free);
                }

                if let Some(fs_inodes) = json["inodes"].as_i64() {
                    metric.set_fs_inodes(fs_inodes);
                }

                if let Some(fs_inodes_used) = json["inodesUsed"].as_i64() {
                    metric.set_fs_inodes_used(fs_inodes_used);
                }

                Some(metric)
            }
            _ => None,
        }
    }

    pub fn is_node(&self) -> bool {
        !self.is_pod() && !self.is_volume()
    }

    pub fn is_pod(&self) -> bool {
        !self.pod_uuid.is_empty()
    }

    pub fn is_volume(&self) -> bool {
        !self.volume_name.is_empty()
    }

    pub fn delta(&self, previous: KubernetesMetrics) -> KubernetesMetrics {
        let mut new = self.clone();

        new.set_network_rx_bytes(new.get_network_rx_bytes() - previous.get_network_rx_bytes());

        new.set_network_rx_errors(new.get_network_rx_errors() - previous.get_network_rx_errors());

        new.set_network_tx_bytes(new.get_network_tx_bytes() - previous.get_network_tx_bytes());

        new.set_network_tx_errors(new.get_network_tx_errors() - previous.get_network_tx_errors());

        new
    }

    pub fn delta_from(&self, previous: Vec<KubernetesMetrics>) -> Option<KubernetesMetrics> {
        previous
            .iter()
            .find(|&p| {
                (self.is_pod() && p.pod_uuid == self.pod_uuid)
                    || (self.is_node() && p.node_name == self.node_name)
                    || (self.is_volume() && p.volume_name == self.volume_name)
            })
            .map(|previous| self.delta(previous.clone()))
    }

    pub fn extract_containers(&mut self, pods: &kube::api::ObjectList<Pod>) {
        if let Some(pod_data) = pods.iter().find(|pod| match &pod.metadata.name {
            Some(name) => name == &self.pod_name,
            _ => false,
        }) {
            if let Some(status) = &pod_data.status {
                if let Some(container_statuses) = &status.container_statuses {
                    let mut proto_containers = protobuf::RepeatedField::new();

                    for container_status in container_statuses {
                        let mut proto_container = Container::new();

                        // Set container name
                        proto_container.set_name(container_status.name.clone());

                        // Extract container status, reason, and exit code based on container state
                        if let Some(ref state) = container_status.state {
                            if let Some(ref _running) = state.running {
                                proto_container
                                    .set_status(ContainerStatus::CONTAINER_STATUS_RUNNING);
                                // Running state doesn't have reason or exit_code
                            } else if let Some(ref waiting) = state.waiting {
                                proto_container
                                    .set_status(ContainerStatus::CONTAINER_STATUS_WAITING);
                                if let Some(ref reason) = waiting.reason {
                                    proto_container.set_reason(reason.clone());
                                }
                                // Waiting state doesn't have exit_code
                            } else if let Some(ref terminated) = state.terminated {
                                proto_container
                                    .set_status(ContainerStatus::CONTAINER_STATUS_TERMINATED);
                                if let Some(ref reason) = terminated.reason {
                                    proto_container.set_reason(reason.clone());
                                }
                                proto_container.set_exit_code(terminated.exit_code);
                            }
                        } else {
                            // If no state is present, default to unknown
                            proto_container.set_status(ContainerStatus::CONTAINER_STATUS_UNKNOWN);
                        }

                        proto_containers.push(proto_container);
                    }

                    self.set_containers(proto_containers);
                }
            }
        };
    }

    pub fn extract_pod_restart_count_and_uptime(&mut self, pods: &kube::api::ObjectList<Pod>) {
        if let Some(pod_data) = pods.iter().find(|pod| match &pod.metadata.name {
            Some(name) => name == &self.pod_name,
            _ => false,
        }) {
            if let Some(status) = &pod_data.status {
                // Calculate restart count from container statuses
                let mut total_restart_count = 0;
                if let Some(container_statuses) = &status.container_statuses {
                    for container_status in container_statuses {
                        total_restart_count += container_status.restart_count;
                    }
                }
                self.set_pod_restart_count(total_restart_count);

                // Calculate uptime from pod start time
                if let Some(start_time) = &status.start_time {
                    let now = chrono::Utc::now();
                    if let Ok(start_time_parsed) =
                        chrono::DateTime::parse_from_rfc3339(&start_time.0.to_rfc3339())
                    {
                        let uptime_duration = now
                            .signed_duration_since(start_time_parsed.with_timezone(&chrono::Utc));
                        let uptime_seconds = uptime_duration.num_seconds().max(0);
                        self.set_pod_uptime_seconds(uptime_seconds);
                    }
                }
            }
        };
    }

    pub fn extract_pod_labels(&mut self, pods: &kube::api::ObjectList<Pod>) {
        if let Some(pod_data) = pods.iter().find(|pod| match &pod.metadata.name {
            Some(name) => name == &self.pod_name,
            _ => false,
        }) {
            if let Some(labels) = &pod_data.metadata.labels {
                let mut labels_map = std::collections::HashMap::new();
                for (key, value) in labels {
                    labels_map.insert(key.clone(), value.clone());
                }
                self.set_labels(labels_map);
            }
        };
    }

    pub fn extract_node_labels(&mut self, nodes: &kube::api::ObjectList<Node>) {
        if let Some(node_data) = nodes.iter().find(|node| match &node.metadata.name {
            Some(name) => name == &self.node_name,
            _ => false,
        }) {
            if let Some(labels) = &node_data.metadata.labels {
                let mut labels_map = std::collections::HashMap::new();
                for (key, value) in labels {
                    labels_map.insert(key.clone(), value.clone());
                }
                self.set_labels(labels_map);
            }
        };
    }

    pub async fn extract_owner_references(
        &mut self,
        resolver: &mut OwnershipResolver,
        pods: &kube::api::ObjectList<Pod>,
    ) -> Result<(), Error> {
        if let Some(pod) = pods.iter().find(|pod| match &pod.metadata.name {
            Some(name) => name == &self.pod_name,
            _ => false,
        }) {
            let resource = ResourceIdentifier::from_pod(pod);
            let owner_references = resolver.resolve_top_level_owners(&resource).await?;
            for owner_reference in owner_references {
                let mut protocol_owner_reference = OwnerReference::new();
                protocol_owner_reference.set_name(owner_reference.name);
                protocol_owner_reference.set_kind(owner_reference.gvk.kind);
                if let Some(namespace) = owner_reference.namespace {
                    protocol_owner_reference.set_namespace(namespace);
                }

                self.mut_owner_references().push(protocol_owner_reference);
            }
        };

        Ok(())
    }

    fn extract_i64(data: &serde_json::Value, path: &str) -> Option<i64> {
        Self::extract(data, path)?.as_i64()
    }

    fn extract_f64(data: &serde_json::Value, path: &str) -> Option<f64> {
        Self::extract(data, path)?.as_f64()
    }

    fn extract(data: &serde_json::Value, path: &str) -> Option<serde_json::Value> {
        let value = data.pointer(path);
        let number = value?.as_i64()?;

        if number.is_negative() {
            warn!("Unexpected negative value for {}: {}", path, number);

            None
        } else {
            value.cloned()
        }
    }

    fn percentage_from(value: f64, total: f64) -> i32 {
        (value / total * 100.0).clamp(0.0, 100.0).round() as i32
    }
}

// One AppSignal app that metrics are sent to.
struct Destination {
    api_key: String,
    // The namespaces whose pod and volume metrics this app receives.
    // `None` means every namespace.
    namespaces: Option<BTreeSet<String>>,
}

impl Destination {
    // Whether a metric belongs to this app. The namespace is that of the pod
    // the metric is about; metrics that are not about a pod (node metrics)
    // have none and are sent to every app.
    fn accepts(&self, namespace: Option<&str>) -> bool {
        match (namespace, &self.namespaces) {
            (Some(namespace), Some(namespaces)) => namespaces.contains(namespace),
            _ => true,
        }
    }

    // How this app is named in log messages. It must never include the API
    // key.
    fn description(&self) -> String {
        match &self.namespaces {
            Some(namespaces) => {
                let namespaces: Vec<&str> = namespaces.iter().map(String::as_str).collect();
                format!("the Appsignal app for namespaces {}", namespaces.join(", "))
            }
            None => "Appsignal".to_owned(),
        }
    }
}

// The configuration is logged at startup, so the API key must never be part
// of its debug output.
impl fmt::Debug for Destination {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut output = f.debug_struct("Destination");
        match &self.namespaces {
            Some(namespaces) => output.field("namespaces", namespaces),
            None => output.field("namespaces", &format_args!("all")),
        };
        output.field("api_key", &"[REDACTED]").finish()
    }
}

#[derive(Debug)]
struct Config {
    endpoint: String,
    destinations: Vec<Destination>,
}

impl Config {
    fn from_env() -> Result<Config, String> {
        Config::from_values(
            env::var(API_KEY_VARIABLE).ok(),
            env::var(NAMESPACE_API_KEY_MAP_VARIABLE).ok(),
            env::var(ENDPOINT_VARIABLE).ok(),
        )
    }

    // Builds the configuration from the values of the environment variables.
    // A variable that is empty is treated as one that is not set.
    //
    // When a namespace map is given it decides on its own what is sent where,
    // and the single API key is ignored.
    fn from_values(
        api_key: Option<String>,
        namespace_api_key_map: Option<String>,
        endpoint: Option<String>,
    ) -> Result<Config, String> {
        let endpoint = non_empty(endpoint).unwrap_or(DEFAULT_ENDPOINT.to_owned());

        let destinations = match (non_empty(namespace_api_key_map), non_empty(api_key)) {
            (Some(namespace_api_key_map), _) => {
                let mut destinations: Vec<Destination> = Vec::new();

                // Namespaces that share an API key belong to the same app.
                for (namespace, api_key) in parse_namespace_api_key_map(&namespace_api_key_map)? {
                    let namespaces = match destinations
                        .iter_mut()
                        .find(|destination| destination.api_key == api_key)
                    {
                        Some(destination) => &mut destination.namespaces,
                        None => {
                            destinations.push(Destination {
                                api_key,
                                namespaces: None,
                            });
                            &mut destinations.last_mut().unwrap().namespaces
                        }
                    };

                    namespaces
                        .get_or_insert_with(BTreeSet::new)
                        .insert(namespace);
                }

                destinations
            }
            (None, Some(api_key)) => vec![Destination {
                api_key,
                namespaces: None,
            }],
            (None, None) => {
                return Err(format!(
                    "Neither {} nor {} is set",
                    NAMESPACE_API_KEY_MAP_VARIABLE, API_KEY_VARIABLE
                ))
            }
        };

        Ok(Config {
            endpoint,
            destinations,
        })
    }

    // Whether the metrics of pods in this namespace are sent to any app.
    fn collects_namespace(&self, namespace: &str) -> bool {
        self.destinations
            .iter()
            .any(|destination| destination.accepts(Some(namespace)))
    }
}

fn non_empty(value: Option<String>) -> Option<String> {
    value.filter(|value| !value.trim().is_empty())
}

// Parses a map in the form `namespace=key,namespace=key`.
//
// The error messages point at an entry by its position or its namespace, and
// never repeat the entry itself, because it may hold an API key.
fn parse_namespace_api_key_map(value: &str) -> Result<BTreeMap<String, String>, String> {
    let mut map = BTreeMap::new();

    let entries = value
        .split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty());

    for (index, entry) in entries.enumerate() {
        let position = index + 1;

        let (namespace, api_key) = entry.split_once('=').ok_or_else(|| {
            format!(
                "Entry {} of {} is not in the form namespace=key",
                position, NAMESPACE_API_KEY_MAP_VARIABLE
            )
        })?;
        let namespace = namespace.trim();
        let api_key = api_key.trim();

        if namespace.is_empty() {
            return Err(format!(
                "Entry {} of {} has no namespace",
                position, NAMESPACE_API_KEY_MAP_VARIABLE
            ));
        }

        if api_key.is_empty() {
            return Err(format!(
                "Namespace {} in {} has no API key",
                namespace, NAMESPACE_API_KEY_MAP_VARIABLE
            ));
        }

        if map
            .insert(namespace.to_owned(), api_key.to_owned())
            .is_some()
        {
            return Err(format!(
                "Namespace {} is listed more than once in {}",
                namespace, NAMESPACE_API_KEY_MAP_VARIABLE
            ));
        }
    }

    if map.is_empty() {
        return Err(format!("{} has no entries", NAMESPACE_API_KEY_MAP_VARIABLE));
    }

    Ok(map)
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    env_logger::init();

    let config = Config::from_env()?;

    info!(
        "Starting Appsignal for Kubernetes with configuration: {:?}",
        config
    );

    let client = kube::Client::try_default().await?;
    let mut resolver = OwnershipResolver::new(client.clone());
    let duration = Duration::new(60, 0);
    let mut interval = tokio::time::interval(duration);
    let mut previous = Vec::new();

    loop {
        interval.tick().await;

        match run(&client, &mut resolver, &config, previous).await {
            Ok(results) => previous = results,
            Err(err) => {
                warn!("Failed to extract and report metrics: {}", err);
                previous = Vec::new();
            }
        }

        resolver.reset();
    }
}

async fn run(
    client: &kube::Client,
    resolver: &mut OwnershipResolver,
    config: &Config,
    previous: Vec<KubernetesMetrics>,
) -> Result<Vec<KubernetesMetrics>, Error> {
    info!("Extracting metrics from Kubernetes cluster");

    let nodes: Api<Node> = Api::all(client.clone());
    let nodes_list = nodes.list(&ListParams::default()).await?;

    let pods: Api<Pod> = Api::all(client.clone());
    let pods_list = pods.list(&ListParams::default()).await?;

    let mut metrics = Vec::new();

    // The metrics to send, each with the namespace of the pod it is about.
    // Node metrics are not about a pod and have none.
    let mut payload: Vec<(Option<String>, KubernetesMetrics)> = Vec::new();

    // Collect all stats/summary data from all nodes
    let mut stats_data = std::collections::HashMap::new();

    // Nodes whose stats could not be fetched in this cycle
    let mut unreachable_nodes = std::collections::HashSet::new();

    for node in &nodes_list {
        let name = node.name_any();
        let url = format!("/api/v1/nodes/{}/proxy/stats/summary", name);

        let kube_request = Request::get(url).body(Default::default())?;
        // A node whose kubelet cannot be reached (for example, a node that is
        // not ready) must not prevent metrics from being reported for the
        // other nodes.
        let kube_response = match client
            .request::<serde_json::Value>(kube_request.clone())
            .await
        {
            Ok(response) => response,
            Err(err) => {
                warn!(
                    "Failed to fetch stats for node {}, skipping it: {}",
                    name, err
                );
                unreachable_nodes.insert(name);
                continue;
            }
        };

        trace!("JSON: {:?}", kube_response);

        // Process node metrics
        if let Some(mut node_metric) =
            KubernetesMetrics::from_node_json(kube_response["node"].clone())
        {
            node_metric.extract_node_labels(&nodes_list);

            if let Some(metric) = node_metric.delta_from(previous.clone()) {
                payload.push((None, metric));
            }

            metrics.push(node_metric.clone());

            trace!("Node: {:?}", node_metric);
        };

        // Store stats data for later pod enrichment
        if let Some(pods) = kube_response["pods"].as_array() {
            for pod in pods {
                if let Some(pod_ref) = pod.get("podRef") {
                    if let Some(pod_uid) = pod_ref.get("uid").and_then(|uid| uid.as_str()) {
                        stats_data.insert(pod_uid.to_string(), pod.clone());
                    }
                }
            }
        }

        // Process volume metrics
        if let Some(pods) = kube_response["pods"].as_array() {
            for pod in pods {
                // A volume belongs to the namespace of the pod that mounts it.
                let namespace = pod["podRef"]["namespace"].as_str().unwrap_or_default();

                if !config.collects_namespace(namespace) {
                    continue;
                }

                if let Some(volumes) = pod["volume"].as_array() {
                    for volume in volumes {
                        if let Some(volume_metric) = KubernetesMetrics::from_volume_json(
                            kube_response["node"]["nodeName"].as_str(),
                            volume.clone(),
                        ) {
                            if let Some(metric) = volume_metric.delta_from(previous.clone()) {
                                payload.push((Some(namespace.to_owned()), metric));
                            }

                            metrics.push(volume_metric.clone());

                            trace!("Volume: {:?}", volume_metric);
                        };
                    }
                }
            }
        }
    }

    // Process all pods from Kubernetes API
    for pod in &pods_list {
        if let Some(mut pod_metric) = KubernetesMetrics::from_pod_api(pod) {
            // Pods in namespaces that are not sent to any app are left out
            // before anything else is looked up for them.
            if !config.collects_namespace(&pod_metric.pod_namespace) {
                continue;
            }

            // Without stats, a pod on an unreachable node would be reported
            // with zero resource usage and a bogus network delta. Leave it
            // out until its node can be reached again.
            if unreachable_nodes.contains(&pod_metric.node_name) {
                continue;
            }

            // Extract additional metadata from Kubernetes API
            pod_metric.extract_containers(&pods_list);
            pod_metric.extract_pod_labels(&pods_list);
            pod_metric.extract_pod_restart_count_and_uptime(&pods_list);

            if let Err(err) = pod_metric
                .extract_owner_references(resolver, &pods_list)
                .await
            {
                warn!(
                    "Failed to extract owner references for pod {}: {}",
                    pod_metric.pod_name, err
                );
            }

            // Enrich with stats data if available
            if let Some(stats_json) = stats_data.get(&pod_metric.pod_uuid) {
                pod_metric.enrich_with_stats(stats_json.clone());
            }

            if let Some(metric) = pod_metric.delta_from(previous.clone()) {
                payload.push((Some(pod_metric.pod_namespace.clone()), metric));
            }

            metrics.push(pod_metric.clone());

            trace!("Pod: {:?}", pod_metric);
        }
    }

    info!("Extracted {} metrics", metrics.len());

    let base = Url::parse(&config.endpoint).expect("Could not parse endpoint");

    let reqwest_client = Client::builder().timeout(Duration::from_secs(30)).build()?;

    let mut first_error = None;

    for destination in &config.destinations {
        let destination_payload: Vec<KubernetesMetrics> = payload
            .iter()
            .filter(|(namespace, _)| destination.accepts(namespace.as_deref()))
            .map(|(_, metric)| metric.clone())
            .collect();

        info!(
            "Sending {} metrics to {}",
            destination_payload.len(),
            destination.description()
        );

        // A failure to send to one app must not prevent the metrics for the
        // other apps from being sent.
        if let Err(err) =
            send_to_destination(destination_payload, destination, &base, &reqwest_client).await
        {
            warn!(
                "Failed to send metrics to {}: {}",
                destination.description(),
                err
            );
            first_error.get_or_insert(err);
        }
    }

    if let Some(err) = first_error {
        return Err(err);
    }

    info!("All metrics sent");

    Ok(metrics)
}

async fn send_to_destination(
    metrics: Vec<KubernetesMetrics>,
    destination: &Destination,
    base: &Url,
    client: &Client,
) -> Result<(), Error> {
    let path = format!("metrics/kubernetes?api_key={}", destination.api_key);
    let url = base.join(&path).expect("Could not build request URL");

    for batch in split_into_batches(metrics) {
        send_batch(batch, &url, client).await?;
    }

    Ok(())
}

// Splits metrics into batches that stay under the batch size threshold. A
// batch only exceeds the threshold if a single metric somehow exceeds it.
fn split_into_batches(metrics: Vec<KubernetesMetrics>) -> Vec<KubernetesMetricsBatch> {
    let mut batches = Vec::new();
    let mut batch = KubernetesMetricsBatch::new();

    for metric in metrics {
        batch.mut_metrics().push(metric);

        if batch.compute_size() > BATCH_SIZE_THRESHOLD {
            // Remove the metric that went over the threshold from the batch,
            // unless it is the only metric in the batch.
            let metric = if batch.get_metrics().len() > 1 {
                batch.mut_metrics().pop()
            } else {
                None
            };

            batches.push(std::mem::take(&mut batch));

            // Add the metric that went over the threshold to the next batch.
            if let Some(metric) = metric {
                batch.mut_metrics().push(metric);
            }
        }
    }

    if !batch.get_metrics().is_empty() {
        batches.push(batch);
    }

    batches
}

async fn send_batch(
    batch: KubernetesMetricsBatch,
    url: &Url,
    client: &Client,
) -> Result<Response, Error> {
    let batch_bytes = batch.write_to_bytes().expect("Could not serialize batch");

    // The request URL carries the API key in its query string, and reqwest
    // includes the URL in its error messages. Strip it so that a failed
    // request cannot leak the key into the logs.
    let response = client
        .post(url.clone())
        .body(batch_bytes)
        .send()
        .await
        .map_err(reqwest::Error::without_url)?;

    let status = response.status();

    if status.is_success() {
        info!(
            "Batch of {} metrics sent successfully (HTTP response status: {})",
            batch.get_metrics().len(),
            status
        );
    } else if status == 401 {
        warn!(
            "Batch of {} metrics failed to send (HTTP response status: {}) - make sure you're using an *app-level* push API key",
            batch.get_metrics().len(),
            status
        );
    } else {
        warn!(
            "Batch of {} metrics failed to send (HTTP response status: {})",
            batch.get_metrics().len(),
            status
        );
    }

    Ok(response)
}

fn now_timestamp() -> i64 {
    let timestamp = time::now_utc().to_timespec().sec;
    timestamp - timestamp % 60
}

#[cfg(test)]
mod tests {
    use crate::{
        parse_namespace_api_key_map, send_batch, split_into_batches, Config, Destination,
        KubernetesMetrics, KubernetesMetricsBatch, BATCH_SIZE_THRESHOLD,
    };
    use protobuf::Message;
    use reqwest::{Client, Url};
    use serde_json::json;
    use std::assert_eq;
    use std::fs::File;

    fn digitalocean_fixture() -> serde_json::Value {
        let file =
            File::open("test/fixtures/digitalocean.json").expect("Could not open example file");
        serde_json::from_reader(file).expect("Could not parse example file")
    }

    fn negative_fixture() -> serde_json::Value {
        let file = File::open("test/fixtures/negative.json").expect("Could not open example file");
        serde_json::from_reader(file).expect("Could not parse example file")
    }

    #[test]
    fn extract_node_metrics_with_empty_results() {
        assert_eq!(None, KubernetesMetrics::from_node_json(json!([])));
    }

    #[test]
    fn extract_node_metrics_with_results() {
        let metric =
            KubernetesMetrics::from_node_json(digitalocean_fixture()["node"].clone()).unwrap();

        assert_eq!("pool-k1f1it7zb-ekz6u", metric.node_name);

        assert!(metric.is_node());
        assert!(!metric.is_pod());
        assert!(!metric.is_volume());

        assert!(metric.timestamp > 1736429031);
        assert!(metric.timestamp % 60 == 0);

        assert_eq!(44128133, metric.cpu_usage_nano_cores);
        assert_eq!(83361299610000, metric.cpu_usage_core_nano_seconds);

        assert_eq!(1039441920, metric.memory_available_bytes);
        assert_eq!(1565478912, metric.memory_usage_bytes);
        assert_eq!(1023315968, metric.memory_working_set_bytes);
        assert_eq!(450433024, metric.memory_rss_bytes);
        assert_eq!(97153339, metric.memory_page_faults);
        assert_eq!(3780, metric.memory_major_page_faults);

        assert_eq!(52, metric.memory_usage);

        assert_eq!(6011987255, metric.network_rx_bytes);
        assert_eq!(42, metric.network_rx_errors);
        assert_eq!(5541026205, metric.network_tx_bytes);
        assert_eq!(42, metric.network_tx_errors);

        assert_eq!(36804550656, metric.fs_available_bytes);
        assert_eq!(52666433536, metric.fs_capacity_bytes);
        assert_eq!(13682970624, metric.fs_used_bytes);
        assert_eq!(3148894, metric.fs_inodes_free);
        assert_eq!(3268608, metric.fs_inodes);
        assert_eq!(119714, metric.fs_inodes_used);

        assert_eq!(26, metric.disk_usage);

        assert_eq!(15432, metric.rlimit_maxpid);
        assert_eq!(363, metric.rlimit_curproc);

        assert_eq!(42, metric.swap_usage_bytes);
        assert_eq!(42, metric.swap_available_bytes);

        assert_eq!(50, metric.swap_usage);
    }

    #[test]
    fn extract_node_metrics_with_zero_disk_capacity_bytes() {
        let metric = KubernetesMetrics::from_node_json(json!({
          "nodeName": "node",
          "fs": {
              "capacityBytes": 0_u64,
              "usedBytes": 1024_u64
          }
        }))
        .unwrap();

        assert_eq!(100, metric.disk_usage);
    }

    #[test]
    fn extract_node_metrics_with_zero_disk_used_bytes() {
        let metric = KubernetesMetrics::from_node_json(json!({
          "nodeName": "node",
          "fs": {
              "capacityBytes": 1024_u64,
              "usedBytes": 0_u64
          }
        }))
        .unwrap();

        assert_eq!(0, metric.disk_usage);
    }

    #[test]
    fn extract_node_metrics_with_more_used_disk_bytes_than_capacity_bytes() {
        let metric = KubernetesMetrics::from_node_json(json!({
          "nodeName": "node",
          "fs": {
              "capacityBytes": 1024_u64,
              "usedBytes": 2048_u64
          }
        }))
        .unwrap();

        assert_eq!(100, metric.disk_usage);
    }

    #[test]
    fn extract_node_metrics_with_negative_disk_capacity_bytes() {
        let metric = KubernetesMetrics::from_node_json(json!({
          "nodeName": "node",
          "fs": {
              "capacityBytes": -1024_i64,
              "usedBytes": 1024_u64
          }
        }))
        .unwrap();

        assert_eq!(0, metric.disk_usage);
    }

    #[test]
    fn extract_node_metrics_with_negative_disk_used_bytes() {
        let metric = KubernetesMetrics::from_node_json(json!({
          "nodeName": "node",
          "fs": {
              "capacityBytes": 1024_u64,
              "usedBytes": -1024_i64
          }
        }))
        .unwrap();

        assert_eq!(0, metric.disk_usage);
    }

    #[test]
    fn extract_node_metrics_with_negative_memory_available_bytes() {
        let metric = KubernetesMetrics::from_node_json(json!({
          "nodeName": "node",
          "memory": {
              "availableBytes": -1024_i64,
              "usageBytes": 512_u64
          }
        }))
        .unwrap();

        assert_eq!(0, metric.memory_usage);
    }

    #[test]
    fn extract_node_metrics_with_swap_data() {
        let metric = KubernetesMetrics::from_node_json(json!({
          "nodeName": "node",
          "swap": {
              "time": "2025-01-31T10:57:18Z",
              "swapAvailableBytes": 10465738752_u64,
              "swapUsageBytes": 1024_u64
          }
        }))
        .unwrap();

        assert_eq!("node", metric.node_name);
        assert_eq!(1024, metric.swap_usage_bytes);
        assert_eq!(10465738752, metric.swap_available_bytes);
    }

    #[test]
    fn extract_node_metrics_with_negative_results() {
        let metric = KubernetesMetrics::from_node_json(negative_fixture()["node"].clone()).unwrap();

        assert_eq!("pool-k1f1it7zb-ekz6u", metric.node_name);

        assert_eq!(0, metric.cpu_usage_nano_cores);
        assert_eq!(0, metric.cpu_usage_core_nano_seconds);

        assert_eq!(0, metric.memory_available_bytes);
        assert_eq!(0, metric.memory_usage_bytes);
        assert_eq!(0, metric.memory_working_set_bytes);
        assert_eq!(0, metric.memory_rss_bytes);
        assert_eq!(0, metric.memory_page_faults);
        assert_eq!(0, metric.memory_major_page_faults);

        assert_eq!(0, metric.memory_usage);

        assert_eq!(0, metric.network_rx_bytes);
        assert_eq!(0, metric.network_rx_errors);
        assert_eq!(0, metric.network_tx_bytes);
        assert_eq!(0, metric.network_tx_errors);

        assert_eq!(0, metric.fs_available_bytes);
        assert_eq!(0, metric.fs_capacity_bytes);
        assert_eq!(0, metric.fs_used_bytes);
        assert_eq!(0, metric.fs_inodes_free);
        assert_eq!(0, metric.fs_inodes);
        assert_eq!(0, metric.fs_inodes_used);

        assert_eq!(0, metric.disk_usage);

        assert_eq!(0, metric.rlimit_maxpid);
        assert_eq!(0, metric.rlimit_curproc);

        assert_eq!(0, metric.swap_usage_bytes);
        assert_eq!(0, metric.swap_available_bytes);

        assert_eq!(0, metric.swap_usage);
    }

    #[test]
    fn enrich_with_stats_from_fixture() {
        use k8s_openapi::api::core::v1::{Pod, PodSpec};

        // Create a base pod metric
        let mut pod = Pod::default();
        pod.metadata.name = Some("konnectivity-agent-8qf4d".to_string());
        pod.metadata.namespace = Some("kube-system".to_string());
        pod.metadata.uid = Some("eba341db-5f3c-4cbf-9f2d-1ca9e926c7e4".to_string());

        let pod_spec = PodSpec {
            node_name: Some("node".to_string()),
            ..Default::default()
        };
        pod.spec = Some(pod_spec);

        let mut metric = KubernetesMetrics::from_pod_api(&pod).unwrap();

        // Enrich with stats from the fixture
        metric.enrich_with_stats(digitalocean_fixture()["pods"][0].clone());

        assert_eq!("node", metric.node_name);
        assert_eq!("konnectivity-agent-8qf4d", metric.pod_name);
        assert_eq!("kube-system", metric.pod_namespace);
        assert_eq!("eba341db-5f3c-4cbf-9f2d-1ca9e926c7e4", metric.pod_uuid);

        assert!(!metric.is_node());
        assert!(metric.is_pod());
        assert!(!metric.is_volume());

        assert!(metric.timestamp > 1736429031);
        assert!(metric.timestamp % 60 == 0);

        assert_eq!(409594, metric.cpu_usage_nano_cores);
        assert_eq!(631022780000, metric.cpu_usage_core_nano_seconds);

        assert_eq!(10760192, metric.memory_usage_bytes);
        assert_eq!(10702848, metric.memory_working_set_bytes);
        assert_eq!(9584640, metric.memory_rss_bytes);
        assert_eq!(2832, metric.memory_page_faults);
        assert_eq!(7, metric.memory_major_page_faults);

        assert_eq!(2732202444, metric.network_rx_bytes);
        assert_eq!(42, metric.network_rx_errors);
        assert_eq!(2814051624, metric.network_tx_bytes);
        assert_eq!(42, metric.network_tx_errors);

        assert_eq!(36804550656, metric.ephemeral_storage_available_bytes);
        assert_eq!(52666433536, metric.ephemeral_storage_capacity_bytes);
        assert_eq!(15360000, metric.ephemeral_storage_used_bytes);
        assert_eq!(3148894, metric.ephemeral_storage_inodes_free);
        assert_eq!(3268608, metric.ephemeral_storage_inodes);
        assert_eq!(17, metric.ephemeral_storage_inodes_used);

        assert_eq!(1, metric.process_count);

        assert_eq!(42, metric.swap_usage_bytes);
    }

    #[test]
    fn extract_volume_metrics_with_empty_results() {
        assert_eq!(None, KubernetesMetrics::from_volume_json(None, json!([])));
    }

    #[test]
    fn extract_volume_metrics_with_results() {
        let metric = KubernetesMetrics::from_volume_json(
            Some("node"),
            json!({
                "time": "2024-10-08T13:42:48Z",
                "availableBytes": 8318251008_u64,
                "capacityBytes": 8318263296_u64,
                "usedBytes": 12288,
                "inodesFree": 1015404,
                "inodes": 1015413,
                "inodesUsed": 9,
                "name": "kube-api-access-qz4b4"
            }),
        )
        .unwrap();

        assert_eq!("node", metric.node_name);
        assert_eq!("kube-api-access-qz4b4", metric.volume_name);

        assert!(!metric.is_node());
        assert!(!metric.is_pod());
        assert!(metric.is_volume());

        assert!(metric.timestamp > 1736429031);
        assert!(metric.timestamp % 60 == 0);

        assert_eq!(8318251008, metric.fs_available_bytes);
    }

    #[test]
    fn delta_subtracts_network_data() {
        let metric =
            KubernetesMetrics::from_node_json(digitalocean_fixture()["node"].clone()).unwrap();

        let new = metric.delta(metric.clone());

        assert_eq!(0, new.network_rx_bytes);
        assert_eq!(0, new.network_rx_errors);
        assert_eq!(0, new.network_tx_bytes);
        assert_eq!(0, new.network_tx_errors);
    }

    #[test]
    fn delta_from_node() {
        let node = KubernetesMetrics::from_node_json(json!({
            "nodeName": "node",
            "network": {
                "rxBytes": 6011987255_u64,
            }
        }))
        .unwrap();

        let previous = vec![
            KubernetesMetrics::from_node_json(json!({
                "nodeName": "other_node",
                "network": {
                    "rxBytes": 6011987255_u64,
                }
            }))
            .unwrap(),
            KubernetesMetrics::from_node_json(json!({
                "nodeName": "node",
                "network": {
                    "rxBytes": 6011987250_u64,
                }
            }))
            .unwrap(),
        ];

        let new = node.delta_from(previous).unwrap();

        assert_eq!(5, new.network_rx_bytes);
    }

    #[test]
    fn delta_from_pod() {
        use k8s_openapi::api::core::v1::{Pod, PodSpec};

        // Create current pod metric
        let mut pod = Pod::default();
        pod.metadata.name = Some("pod".to_string());
        pod.metadata.namespace = Some("default".to_string());
        pod.metadata.uid = Some("eba341db-5f3c-4cbf-9f2d-1ca9e926c7e4".to_string());

        let pod_spec = PodSpec {
            node_name: Some("node".to_string()),
            ..Default::default()
        };
        pod.spec = Some(pod_spec);

        let mut current = KubernetesMetrics::from_pod_api(&pod).unwrap();
        current.enrich_with_stats(json!({
            "network": {
                "rxBytes": 2732202444_u64,
            }
        }));

        // Create previous pod metrics
        let mut previous_different = current.clone();
        previous_different.set_pod_uuid("differen-tuid-4cbf-9f2d-1ca9e926c7e4".to_string());
        previous_different.set_network_rx_bytes(2732202444);

        let mut previous_same = current.clone();
        previous_same.set_network_rx_bytes(2732202440);

        let previous = vec![previous_different, previous_same];

        let new = current.delta_from(previous).unwrap();

        assert_eq!(4, new.network_rx_bytes);
    }

    #[test]
    fn enrich_with_stats_handles_negative_values() {
        use k8s_openapi::api::core::v1::{Pod, PodSpec};

        // Create a base pod metric
        let mut pod = Pod::default();
        pod.metadata.name = Some("test-pod".to_string());
        pod.metadata.namespace = Some("default".to_string());
        pod.metadata.uid = Some("test-uid".to_string());

        let pod_spec = PodSpec {
            node_name: Some("node".to_string()),
            ..Default::default()
        };
        pod.spec = Some(pod_spec);

        let mut metric = KubernetesMetrics::from_pod_api(&pod).unwrap();

        // Enrich with negative fixture data
        metric.enrich_with_stats(negative_fixture()["pods"][0].clone());

        assert_eq!(0, metric.cpu_usage_nano_cores);
        assert_eq!(0, metric.cpu_usage_core_nano_seconds);

        assert_eq!(0, metric.memory_usage_bytes);
        assert_eq!(0, metric.memory_working_set_bytes);
        assert_eq!(0, metric.memory_rss_bytes);
        assert_eq!(0, metric.memory_page_faults);
        assert_eq!(0, metric.memory_major_page_faults);

        assert_eq!(0, metric.network_rx_bytes);
        assert_eq!(0, metric.network_rx_errors);
        assert_eq!(0, metric.network_tx_bytes);
        assert_eq!(0, metric.network_tx_errors);

        assert_eq!(0, metric.ephemeral_storage_available_bytes);
        assert_eq!(0, metric.ephemeral_storage_capacity_bytes);
        assert_eq!(0, metric.ephemeral_storage_used_bytes);
        assert_eq!(0, metric.ephemeral_storage_inodes_free);
        assert_eq!(0, metric.ephemeral_storage_inodes);
        assert_eq!(0, metric.ephemeral_storage_inodes_used);

        assert_eq!(0, metric.process_count);

        assert_eq!(0, metric.swap_usage_bytes);
    }

    #[test]
    fn from_pod_api_creates_base_metrics() {
        use k8s_openapi::api::core::v1::{Pod, PodSpec};

        let mut pod = Pod::default();
        pod.metadata.name = Some("test-pod".to_string());
        pod.metadata.namespace = Some("default".to_string());
        pod.metadata.uid = Some("test-uid-123".to_string());

        let pod_spec = PodSpec {
            node_name: Some("test-node".to_string()),
            ..Default::default()
        };
        pod.spec = Some(pod_spec);

        let pod_status = k8s_openapi::api::core::v1::PodStatus {
            phase: Some("Running".to_string()),
            ..Default::default()
        };
        pod.status = Some(pod_status);

        let metric = KubernetesMetrics::from_pod_api(&pod).unwrap();

        assert_eq!("test-pod", metric.pod_name);
        assert_eq!("default", metric.pod_namespace);
        assert_eq!("test-uid-123", metric.pod_uuid);
        assert_eq!("test-node", metric.node_name);
        assert_eq!(
            crate::protocol::kubernetes::PodPhase::POD_PHASE_RUNNING,
            metric.pod_phase
        );
        assert!(metric.is_pod());
        assert!(!metric.is_node());
        assert!(!metric.is_volume());

        // Should have default values for stats-based metrics
        assert_eq!(0, metric.cpu_usage_nano_cores);
        assert_eq!(0, metric.memory_usage_bytes);
        assert_eq!(0, metric.network_rx_bytes);
    }

    #[test]
    fn enrich_with_stats_adds_metrics() {
        use k8s_openapi::api::core::v1::{Pod, PodSpec};

        let mut pod = Pod::default();
        pod.metadata.name = Some("test-pod".to_string());
        pod.metadata.namespace = Some("default".to_string());
        pod.metadata.uid = Some("test-uid-123".to_string());

        let pod_spec = PodSpec {
            node_name: Some("test-node".to_string()),
            ..Default::default()
        };
        pod.spec = Some(pod_spec);

        let mut metric = KubernetesMetrics::from_pod_api(&pod).unwrap();

        let stats_json = json!({
            "cpu": {
                "usageNanoCores": 1000000,
                "usageCoreNanoSeconds": 2000000000
            },
            "memory": {
                "usageBytes": 1048576,
                "workingSetBytes": 2097152
            },
            "network": {
                "rxBytes": 1024,
                "txBytes": 2048
            }
        });

        metric.enrich_with_stats(stats_json);

        assert_eq!(1000000, metric.cpu_usage_nano_cores);
        assert_eq!(2000000000, metric.cpu_usage_core_nano_seconds);
        assert_eq!(1048576, metric.memory_usage_bytes);
        assert_eq!(2097152, metric.memory_working_set_bytes);
        assert_eq!(1024, metric.network_rx_bytes);
        assert_eq!(2048, metric.network_tx_bytes);
    }

    fn config_from(api_key: Option<&str>, map: Option<&str>) -> Result<Config, String> {
        Config::from_values(api_key.map(str::to_owned), map.map(str::to_owned), None)
    }

    fn namespaces_of(destination: &Destination) -> Option<Vec<&str>> {
        destination
            .namespaces
            .as_ref()
            .map(|namespaces| namespaces.iter().map(String::as_str).collect())
    }

    fn metric_of_size(name: &str, size: usize) -> KubernetesMetrics {
        let mut metric = KubernetesMetrics::new();
        metric.set_node_name(name.to_owned());
        metric.set_pod_name("x".repeat(size));
        metric
    }

    fn names_in(batch: &KubernetesMetricsBatch) -> Vec<&str> {
        batch
            .get_metrics()
            .iter()
            .map(|metric| metric.get_node_name())
            .collect()
    }

    #[test]
    fn parse_namespace_api_key_map_with_valid_map() {
        let map = parse_namespace_api_key_map("web=key-a,jobs=key-b").unwrap();

        assert_eq!(2, map.len());
        assert_eq!("key-a", map["web"]);
        assert_eq!("key-b", map["jobs"]);
    }

    #[test]
    fn parse_namespace_api_key_map_ignores_whitespace_and_empty_entries() {
        let map = parse_namespace_api_key_map(" web = key-a ,\n jobs=key-b,, ").unwrap();

        assert_eq!(2, map.len());
        assert_eq!("key-a", map["web"]);
        assert_eq!("key-b", map["jobs"]);
    }

    #[test]
    fn parse_namespace_api_key_map_rejects_malformed_maps() {
        let malformed = [
            // No separator between namespace and key
            "web=key-a,secret-key",
            // No namespace
            "web=key-a,=secret-key",
            // No key
            "web=secret-key,jobs=",
            // The same namespace twice
            "web=secret-key,web=secret-other",
            // No entries at all
            " , ",
        ];

        for value in malformed {
            let error = parse_namespace_api_key_map(value).unwrap_err();

            assert!(
                error.contains("APPSIGNAL_NAMESPACE_API_KEY_MAP"),
                "Error does not name the variable: {}",
                error
            );
            assert!(!error.contains("secret"), "Error contains a key: {}", error);
        }
    }

    #[test]
    fn config_with_only_an_api_key_sends_everything_to_it() {
        let config = config_from(Some("key-a"), None).unwrap();

        assert_eq!("https://appsignal-endpoint.net", config.endpoint);
        assert_eq!(1, config.destinations.len());
        assert_eq!("key-a", config.destinations[0].api_key);
        assert_eq!(None, config.destinations[0].namespaces);
    }

    #[test]
    fn config_with_a_namespace_map_groups_namespaces_by_api_key() {
        let config = config_from(None, Some("web=key-a,jobs=key-b,api=key-a")).unwrap();

        assert_eq!(2, config.destinations.len());
        assert_eq!("key-a", config.destinations[0].api_key);
        assert_eq!(
            Some(vec!["api", "web"]),
            namespaces_of(&config.destinations[0])
        );
        assert_eq!("key-b", config.destinations[1].api_key);
        assert_eq!(Some(vec!["jobs"]), namespaces_of(&config.destinations[1]));
    }

    #[test]
    fn config_with_a_namespace_map_ignores_the_api_key() {
        let config = config_from(Some("key-default"), Some("web=key-a")).unwrap();

        assert_eq!(1, config.destinations.len());
        assert_eq!("key-a", config.destinations[0].api_key);
        assert_eq!(Some(vec!["web"]), namespaces_of(&config.destinations[0]));
    }

    #[test]
    fn config_treats_empty_values_as_not_set() {
        let config = Config::from_values(
            Some("key-a".to_owned()),
            Some(" ".to_owned()),
            Some("".to_owned()),
        )
        .unwrap();

        assert_eq!("https://appsignal-endpoint.net", config.endpoint);
        assert_eq!(1, config.destinations.len());
        assert_eq!(None, config.destinations[0].namespaces);
    }

    #[test]
    fn config_uses_the_given_endpoint() {
        let config = Config::from_values(
            Some("key-a".to_owned()),
            None,
            Some("https://example.com".to_owned()),
        )
        .unwrap();

        assert_eq!("https://example.com", config.endpoint);
    }

    #[test]
    fn config_without_an_api_key_or_namespace_map_is_an_error() {
        for api_key in [None, Some("")] {
            let error = config_from(api_key, None).unwrap_err();

            assert!(error.contains("APPSIGNAL_API_KEY"));
            assert!(error.contains("APPSIGNAL_NAMESPACE_API_KEY_MAP"));
        }
    }

    #[test]
    fn config_with_a_malformed_namespace_map_is_an_error() {
        let error = config_from(Some("key-default"), Some("web")).unwrap_err();

        assert!(error.contains("APPSIGNAL_NAMESPACE_API_KEY_MAP"));
    }

    #[test]
    fn config_debug_output_redacts_api_keys() {
        let configs = [
            config_from(Some("secret-push-api-key"), None).unwrap(),
            config_from(
                Some("secret-push-api-key"),
                Some("web=secret-key-a,jobs=secret-key-b"),
            )
            .unwrap(),
        ];

        for config in configs {
            let output = format!("{:?} {:#?}", config, config);

            assert!(
                !output.contains("secret"),
                "Output contains a key: {}",
                output
            );
            assert!(output.contains("https://appsignal-endpoint.net"));
            assert!(output.contains("[REDACTED]"));
        }
    }

    #[test]
    fn config_debug_output_names_the_namespaces() {
        let config = config_from(None, Some("web=secret-key-a")).unwrap();
        assert!(format!("{:?}", config).contains("web"));

        let config = config_from(Some("secret-push-api-key"), None).unwrap();
        assert!(format!("{:?}", config).contains("namespaces: all"));
    }

    #[test]
    fn destination_description_does_not_contain_the_api_key() {
        let config = config_from(None, Some("web=secret-key-a,api=secret-key-a")).unwrap();
        let description = config.destinations[0].description();

        assert!(description.contains("api, web"));
        assert!(!description.contains("secret"));

        let config = config_from(Some("secret-push-api-key"), None).unwrap();

        assert!(!config.destinations[0].description().contains("secret"));
    }

    #[test]
    fn namespace_map_routes_pods_and_volumes_to_the_app_of_their_namespace() {
        let config = config_from(None, Some("web=key-a,jobs=key-b,api=key-a")).unwrap();
        let (app_a, app_b) = (&config.destinations[0], &config.destinations[1]);

        assert!(app_a.accepts(Some("web")));
        assert!(app_a.accepts(Some("api")));
        assert!(!app_a.accepts(Some("jobs")));

        assert!(app_b.accepts(Some("jobs")));
        assert!(!app_b.accepts(Some("web")));
        assert!(!app_b.accepts(Some("api")));
    }

    #[test]
    fn namespace_map_drops_namespaces_that_are_not_in_it() {
        let config = config_from(None, Some("web=key-a,jobs=key-b")).unwrap();

        assert!(config.collects_namespace("web"));
        assert!(config.collects_namespace("jobs"));
        assert!(!config.collects_namespace("kube-system"));
        assert!(!config.collects_namespace(""));

        for destination in &config.destinations {
            assert!(!destination.accepts(Some("kube-system")));
            assert!(!destination.accepts(Some("")));
        }
    }

    #[test]
    fn namespace_map_sends_node_metrics_to_every_app() {
        let config = config_from(None, Some("web=key-a,jobs=key-b")).unwrap();

        for destination in &config.destinations {
            assert!(destination.accepts(None));
        }
    }

    #[test]
    fn single_api_key_receives_every_namespace() {
        let config = config_from(Some("key-a"), None).unwrap();

        assert!(config.collects_namespace("web"));
        assert!(config.collects_namespace("kube-system"));
        assert!(config.collects_namespace(""));
        assert!(config.destinations[0].accepts(Some("web")));
        assert!(config.destinations[0].accepts(Some("")));
        assert!(config.destinations[0].accepts(None));
    }

    #[test]
    fn split_into_batches_with_no_metrics() {
        assert!(split_into_batches(Vec::new()).is_empty());
    }

    #[test]
    fn split_into_batches_keeps_small_payloads_in_one_batch() {
        let batches = split_into_batches(vec![
            metric_of_size("first", 1_000),
            metric_of_size("second", 1_000),
        ]);

        assert_eq!(1, batches.len());
        assert_eq!(vec!["first", "second"], names_in(&batches[0]));
    }

    #[test]
    fn split_into_batches_starts_a_new_batch_at_the_threshold() {
        let batches = split_into_batches(vec![
            metric_of_size("first", 150_000),
            metric_of_size("second", 150_000),
            metric_of_size("third", 150_000),
            metric_of_size("fourth", 150_000),
            metric_of_size("fifth", 150_000),
        ]);

        assert_eq!(3, batches.len());
        assert_eq!(vec!["first", "second"], names_in(&batches[0]));
        assert_eq!(vec!["third", "fourth"], names_in(&batches[1]));
        assert_eq!(vec!["fifth"], names_in(&batches[2]));

        for batch in &batches {
            assert!(batch.compute_size() <= BATCH_SIZE_THRESHOLD);
        }
    }

    #[test]
    fn split_into_batches_sends_an_oversized_metric_on_its_own() {
        let batches = split_into_batches(vec![
            metric_of_size("first", 1_000),
            metric_of_size("oversized", 500_000),
            metric_of_size("third", 1_000),
        ]);

        assert_eq!(3, batches.len());
        assert_eq!(vec!["first"], names_in(&batches[0]));
        assert_eq!(vec!["oversized"], names_in(&batches[1]));
        assert_eq!(vec!["third"], names_in(&batches[2]));
    }

    #[tokio::test]
    async fn send_batch_error_does_not_contain_api_key() {
        // Bind to a free port and release it again, so that the request is
        // refused.
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .expect("Could not bind to a local port")
            .local_addr()
            .expect("Could not read local address")
            .port();
        let url = Url::parse(&format!(
            "http://127.0.0.1:{}/metrics/kubernetes?api_key=secret-push-api-key",
            port
        ))
        .expect("Could not parse URL");

        let error = send_batch(KubernetesMetricsBatch::new(), &url, &Client::new())
            .await
            .expect_err("Request to a closed port should fail");

        let output = format!("{} {:?}", error, error);

        assert!(!output.contains("secret-push-api-key"));
        assert!(!output.contains("api_key"));
    }
}
