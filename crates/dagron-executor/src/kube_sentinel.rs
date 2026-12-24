//! The network sentinel: the address an allowlist's gate asks.
//!
//! A task held to an allowlist (`isolation: { network: allow:<name> }`)
//! starts behind a gate (`dagron-ci-exec wait-allowlist SECS PROBE`) that
//! holds it until its pod is seen to be held. Seen how: an address its list
//! does not admit stops answering it. The API server was that address once,
//! which made an allowlist that allows the API server (an action's pod must
//! reach it) one whose tasks failed unstarted, the API server answering
//! them to the end.
//!
//! So each task namespace has a sentinel: the Service [`SENTINEL_SERVICE`],
//! in front of pods that run `dagron-ci-exec sentinel PORT` (the chart makes
//! both). As it dispatches a task held to an allowlist, the engine reads it
//! and names it to the gate as `PROBE` only where all of this holds, and
//! refuses the task, saying which does not, where any does not:
//!
//! - **It is a listener that is up.** The Service has a cluster address and
//!   one TCP port, and at least one of the pods it selects is running and
//!   ready, with a TCP readiness probe on the port the Service sends to. The
//!   kubelet connected to that port to call it ready, from outside any
//!   policy. A refusal at the Service's address is then the policy's: k3s
//!   refuses at once both what a policy denies and a port nothing listens
//!   on, and a refusal alone would prove nothing. The Service's address
//!   routes only to a ready pod.
//! - **Nothing but the task's own policy stands between.** No policy of the
//!   namespace holds the sentinel's pods to an ingress list that leaves out
//!   any pod on its port. Otherwise a pod could be refused by the sentinel's
//!   policy, and be taken for held by its own.
//! - **The allowlist does not admit it.** None of the allowlist's egress
//!   rules can be read as admitting the sentinel's pods or its address on
//!   its port, at any of their addresses (`podIPs`, `clusterIPs`). What
//!   cannot be told is taken to admit: a named port the sentinel's pod does
//!   not declare, a namespace selector that does not rule the namespace out
//!   by its name, a block that cannot be read. An allowlist that admitted
//!   the sentinel would never be seen held, and its tasks would fail at the
//!   gate.
//!
//! A named port is read against the sentinel's container ports, which the
//! pods read say. Where a rule names one they do not declare, it is taken
//! the way that refuses: an egress rule's may admit the sentinel, and an
//! ingress rule's does not let a pod in on its port.
//!
//! **Where the gate asks.** At the Service's address, and at every address
//! of every sentinel pod that is up, on its port ([`Reading::probes`]); the
//! pod is held once all of them are silent. A pod's own address is reached
//! by the CNI's routing alone, not the Service's, so a node whose kube-proxy
//! (or the CNI's own Service routing) has yet to learn the Service does not
//! make an unheld pod look held: it still reaches the sentinel's pods. What
//! is left: a task whose node cannot reach the sentinel's pods at all (its
//! pod network to them broken, policy or not) looks held while that lasts,
//! and is let through. A refusal is not told apart from a timeout in deciding: CNIs that
//! enforce by dropping (Calico's and Cilium's defaults) time out, and k3s's
//! refuses. The gate says which it saw.
//!
//! **The sentinel standing still while the gate asks.** The engine reads it
//! before the task's pod is made, and the gate asks it once the pod has
//! started: after scheduling, image pulls, and whatever the pod waits for
//! first, up to `DAGRON_KUBE_PENDING_SECS`. A sentinel that went down in
//! between (rolled, its Service made again with another address, a replica
//! restarted) would be silent, and its silence taken for the policy's. So
//! what was read is kept ([`Reading`]), and the pod has one more init
//! container after the gate, which waits for the engine's word. Once the gate
//! has let the pod through, the engine reads the sentinel again and gives
//! that word only where it is [`unchanged`]: the same Service (uid and
//! addresses), the same pods, each up then still up with no restart and its
//! Ready condition not moved since (so ready all through the gate), none
//! new, none gone, and the policies that select them, and the allowlist's
//! own, at the same versions. Otherwise the pod is deleted and the task is
//! handed back to be tried again, never having started.
//!
//! What that does not see: a change that came and went between the two
//! readings without leaving a mark (a policy made and deleted again in
//! between), and a node that died silently under a sentinel pod, until the
//! cluster marks the pod not ready (the node monitor's grace period, 40 s
//! by default). The chart spreads the sentinel's pods across nodes and keeps
//! one up through a drain for that reason.
//!
//! Only `networking.k8s.io/v1` NetworkPolicy is read. A CNI's own policies
//! (Cilium's, Calico's) and AdminNetworkPolicy are not: one that admits the
//! sentinel shows as tasks failing at the gate, and one that keeps pods out
//! of it is not seen at all, and must not be applied to its pods.

use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr};

use k8s_openapi::api::core::v1::{Container, Pod, Service};
use k8s_openapi::api::networking::v1::{NetworkPolicy, NetworkPolicyPeer, NetworkPolicyPort};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{LabelSelector, Time};
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;

use crate::kube_executor::selects;

/// The Service, in the task namespace, that an allowlist's gate asks: the
/// name is the engine's, as the policies' names are.
pub const SENTINEL_SERVICE: &str = "dagron-task-network-sentinel";

/// The label every namespace carries with its own name.
const NAMESPACE_NAME: &str = "kubernetes.io/metadata.name";

/// One of the sentinel's pods that is up: its name, its addresses (its
/// `podIPs`, `podIP` first), the port the Service sends to on it, the TCP
/// ports its containers declare by name, and its labels, which policies
/// select by.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SentinelPod {
    pub name: String,
    pub ips: Vec<IpAddr>,
    pub port: u16,
    pub named: BTreeMap<String, u16>,
    pub labels: BTreeMap<String, String>,
}

/// The sentinel as read: the Service's address and port, which the gate is
/// given, every address the Service has (its `clusterIPs`), and the pods
/// behind it that are up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sentinel {
    pub addr: SocketAddr,
    pub service_ips: Vec<IpAddr>,
    pub pods: Vec<SentinelPod>,
    /// The Service's uid, and each pod its selector found, up or not, by uid.
    service_uid: Option<String>,
    marks: BTreeMap<String, Mark>,
    /// The labels of every pod its selector found, which a policy may select.
    all_labels: Vec<BTreeMap<String, String>>,
}

/// What a pod of the sentinel was, as read: enough to tell, read again,
/// whether it may have stopped answering in between.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Mark {
    name: String,
    up: bool,
    deleting: bool,
    restarts: i32,
    /// Its Ready condition: whether it is, and when that last changed.
    ready: Option<(String, Option<Time>)>,
}

impl Mark {
    fn of(pod: &Pod, up: bool) -> Self {
        let status = pod.status.as_ref();
        Self {
            name: pod.metadata.name.clone().unwrap_or_default(),
            up,
            deleting: pod.metadata.deletion_timestamp.is_some(),
            restarts: status
                .and_then(|s| s.container_statuses.as_ref())
                .into_iter()
                .flatten()
                .map(|c| c.restart_count)
                .sum(),
            ready: status
                .and_then(|s| s.conditions.as_ref())
                .and_then(|cs| cs.iter().find(|c| c.type_ == "Ready"))
                .map(|c| (c.status.clone(), c.last_transition_time.clone())),
        }
    }
}

/// What the Service selects its pods by: what the engine lists them with.
pub fn selector_of(service: &Service) -> Result<BTreeMap<String, String>, String> {
    let selector = service
        .spec
        .as_ref()
        .and_then(|spec| spec.selector.clone())
        .unwrap_or_default();
    if selector.is_empty() {
        return Err(format!(
            "the Service '{SENTINEL_SERVICE}' selects no pods (it has no selector), so \
             nothing shows that what answers at its address is a sentinel that is up"
        ));
    }
    Ok(selector)
}

/// `selector` as a label selector the API takes: `k=v,k2=v2`.
pub fn selector_string(selector: &BTreeMap<String, String>) -> String {
    selector
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join(",")
}

/// Why the sentinel is not one a gate can ask, and whether that is only for
/// now: it is as it should be, and none of its pods is up at the moment (a
/// rollout, a drain, a cluster coming back). Everything else (no Service,
/// one of the wrong shape, a policy over it, a list that takes it in) is
/// the operator's to change, and stays so until they do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unfit {
    pub why: String,
    /// Whether it is unfit only for having no pod up. How long it has been
    /// so is the engine's to keep (from when it first read it so): what the
    /// API says of its pods (a pod's age, when its readiness last changed)
    /// is not when the last of them stopped being up.
    pub not_up: bool,
    /// Whether a pod of it was read up, and what is wrong is past that (a
    /// policy over it, a list that takes it in): it is not down.
    pub up: bool,
}

impl Unfit {
    /// Unfit for good, with a pod of it read up.
    fn seen_up(why: String) -> Self {
        Self {
            why,
            not_up: false,
            up: true,
        }
    }
}

impl From<String> for Unfit {
    fn from(why: String) -> Self {
        Self {
            why,
            not_up: false,
            up: false,
        }
    }
}

impl std::fmt::Display for Unfit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.why)
    }
}

/// The sentinel, from its Service (`None`: not there) and the pods its
/// selector found: `Err` says why it is not one the gate can ask, and
/// whether only for now ([`Unfit`]).
pub fn sentinel_of(service: Option<&Service>, pods: &[Pod]) -> Result<Sentinel, Unfit> {
    let mut not_up = false;
    sentinel_checked(service, pods, &mut not_up).map_err(|why| Unfit {
        why,
        not_up,
        up: false,
    })
}

/// [`sentinel_of`], saying in `not_up` where what is wrong is only that no
/// pod is up.
fn sentinel_checked(
    service: Option<&Service>,
    pods: &[Pod],
    not_up: &mut bool,
) -> Result<Sentinel, String> {
    let Some(service) = service else {
        return Err(format!(
            "the Service '{SENTINEL_SERVICE}' is not there. An allowlist's gate asks it, \
             and a pod is held once it stops answering; the chart makes it, with pods that \
             run `dagron-ci-exec sentinel 8080`, from engine.taskNetworkAllowlists"
        ));
    };
    let selector = selector_of(service)?;
    let spec = service.spec.as_ref().expect("selector_of found a spec");
    let ip: IpAddr = match spec.cluster_ip.as_deref().map(str::parse) {
        Some(Ok(ip)) => ip,
        _ => {
            return Err(format!(
                "the Service '{SENTINEL_SERVICE}' has no cluster address (clusterIP is {:?}): \
                 the gate asks the sentinel at one, which routes only to a sentinel that is \
                 ready",
                spec.cluster_ip.as_deref().unwrap_or_default()
            ))
        }
    };
    // A Service that sends to pods that are not ready would send a gate to
    // one that may not listen, whose refusal would be taken for a policy's.
    if spec.publish_not_ready_addresses == Some(true) {
        return Err(format!(
            "the Service '{SENTINEL_SERVICE}' publishes the addresses of pods that are not \
             ready (publishNotReadyAddresses: true), so a gate could be sent to a sentinel \
             that does not listen, and take its refusal for the policy's"
        ));
    }
    // One that sends a pod only to sentinels on its own node would leave a
    // pod on a node with none nothing to reach, and its silence taken for
    // the policy's.
    if let Some(policy) = spec
        .internal_traffic_policy
        .as_deref()
        .filter(|p| *p != "Cluster")
    {
        return Err(format!(
            "the Service '{SENTINEL_SERVICE}''s internalTrafficPolicy is {policy}: a pod on a \
             node with no sentinel of its own would reach none, and be taken for held. Leave \
             it out, or make it Cluster"
        ));
    }
    let ports = spec.ports.as_deref().unwrap_or_default();
    let [port] = ports else {
        return Err(format!(
            "the Service '{SENTINEL_SERVICE}' has {} ports, and a sentinel has one",
            ports.len()
        ));
    };
    if port.protocol.as_deref().is_some_and(|p| p != "TCP") {
        return Err(format!(
            "the Service '{SENTINEL_SERVICE}''s port is {}, and the gate asks by TCP",
            port.protocol.as_deref().unwrap_or_default()
        ));
    }
    let Some(service_port) = u16::try_from(port.port).ok().filter(|p| *p > 0) else {
        return Err(format!(
            "the Service '{SENTINEL_SERVICE}''s port is {}, which is no port",
            port.port
        ));
    };

    // Every address of the Service, its clusterIP first. One that cannot be
    // read is no address a pod could reach it at, and is left out.
    let mut service_ips = vec![ip];
    for other in spec.cluster_ips.iter().flatten() {
        if let Ok(other) = other.parse::<IpAddr>() {
            if !service_ips.contains(&other) {
                service_ips.push(other);
            }
        }
    }

    let mut up = Vec::new();
    let mut down = Vec::new();
    let mut strays = Vec::new();
    let mut marks = BTreeMap::new();
    let mut all_labels = Vec::new();
    for pod in pods {
        let name = pod.metadata.name.clone().unwrap_or_default();
        let labels = pod.metadata.labels.clone().unwrap_or_default();
        if !selector.iter().all(|(k, v)| labels.get(k) == Some(v)) {
            continue;
        }
        let uid = pod.metadata.uid.clone().unwrap_or_else(|| name.clone());
        all_labels.push(labels.clone());
        match pod_up(pod, port) {
            Ok((ips, port, named)) => {
                marks.insert(uid, Mark::of(pod, true));
                up.push(SentinelPod {
                    name,
                    ips,
                    port,
                    named,
                    labels,
                })
            }
            Err(why) => {
                let mark = Mark::of(pod, false);
                // Ready, and not going: the Service sends to it all the
                // same, and what it does with a connection is not known.
                if !mark.deleting && mark.ready.as_ref().is_some_and(|(s, _)| s == "True") {
                    strays.push(format!("'{name}' {why}"));
                }
                marks.insert(uid, mark);
                down.push(format!("'{name}' {why}"))
            }
        }
    }
    if !strays.is_empty() {
        return Err(format!(
            "the Service '{SENTINEL_SERVICE}' sends to pods that are ready and are not \
             sentinels that are up: {}. One that refuses a connection would be taken for \
             a policy holding the pod that asked",
            strays.join("; ")
        ));
    }
    if up.is_empty() {
        let found = if down.is_empty() {
            format!("it selects no pod ({})", selector_string(&selector))
        } else {
            format!("of the pods it selects, {}", down.join("; "))
        };
        *not_up = true;
        return Err(format!(
            "the Service '{SENTINEL_SERVICE}' has no sentinel behind it that is up: {found}. \
             A refusal at its address would then say nothing of a policy, so a pod held to \
             an allowlist cannot be seen to be held"
        ));
    }
    Ok(Sentinel {
        addr: SocketAddr::new(ip, service_port),
        service_ips,
        pods: up,
        service_uid: service.metadata.uid.clone(),
        marks,
        all_labels,
    })
}

/// Whether `pod` is a sentinel that is up behind a Service whose port is
/// `service_port`: running, not going, ready, with an address, and ready by
/// a TCP probe of the port the Service sends to. Its addresses (`podIP`
/// first, then the rest of `podIPs`), that port, and the TCP ports its
/// containers declare by name.
#[allow(clippy::type_complexity)]
fn pod_up(
    pod: &Pod,
    service_port: &k8s_openapi::api::core::v1::ServicePort,
) -> Result<(Vec<IpAddr>, u16, BTreeMap<String, u16>), String> {
    if pod.metadata.deletion_timestamp.is_some() {
        return Err("is being deleted".into());
    }
    let status = pod.status.as_ref();
    if status.and_then(|s| s.phase.as_deref()) != Some("Running") {
        return Err("is not running".into());
    }
    let ready = status
        .and_then(|s| s.conditions.as_ref())
        .is_some_and(|cs| cs.iter().any(|c| c.type_ == "Ready" && c.status == "True"));
    if !ready {
        return Err("is not ready".into());
    }
    let Some(ip) = status
        .and_then(|s| s.pod_ip.as_deref())
        .and_then(|ip| ip.parse::<IpAddr>().ok())
    else {
        return Err("has no address".into());
    };
    let mut ips = vec![ip];
    for other in status
        .and_then(|s| s.pod_ips.as_ref())
        .into_iter()
        .flatten()
    {
        if let Ok(other) = other.ip.parse::<IpAddr>() {
            if !ips.contains(&other) {
                ips.push(other);
            }
        }
    }
    let containers = pod
        .spec
        .as_ref()
        .map(|s| s.containers.as_slice())
        .unwrap_or_default();
    let target = match &service_port.target_port {
        None => u16::try_from(service_port.port).ok(),
        Some(IntOrString::Int(n)) => u16::try_from(*n).ok(),
        Some(IntOrString::String(name)) => containers.iter().find_map(|c| named_port(c, name)),
    };
    let Some(target) = target.filter(|p| *p > 0) else {
        return Err("has no port the Service's targetPort names".into());
    };
    // Of the pod itself: a probe with another host asks somewhere else, and
    // its success says nothing of this pod's port.
    let probed = containers.iter().any(|c| {
        c.readiness_probe
            .as_ref()
            .and_then(|p| p.tcp_socket.as_ref())
            .filter(|tcp| {
                tcp.host
                    .as_deref()
                    .is_none_or(|host| host.is_empty() || host.parse::<IpAddr>() == Ok(ip))
            })
            .and_then(|tcp| match &tcp.port {
                IntOrString::Int(n) => u16::try_from(*n).ok(),
                IntOrString::String(name) => named_port(c, name),
            })
            == Some(target)
    });
    if !probed {
        return Err(format!(
            "is not made ready by a TCP readiness probe of port {target} at its own \
             address, so its being ready does not show that anything listens there"
        ));
    }
    let named = containers
        .iter()
        .flat_map(|c| c.ports.iter().flatten())
        .filter(|p| p.protocol.as_deref().is_none_or(|proto| proto == "TCP"))
        .filter_map(|p| {
            let name = p.name.clone()?;
            let number = u16::try_from(p.container_port).ok().filter(|n| *n > 0)?;
            Some((name, number))
        })
        .collect();
    Ok((ips, target, named))
}

/// The number of the port `name` of `container`.
fn named_port(container: &Container, name: &str) -> Option<u16> {
    container
        .ports
        .iter()
        .flatten()
        .find(|p| p.name.as_deref() == Some(name))
        .and_then(|p| u16::try_from(p.container_port).ok())
}

/// Whether a policy is one of ingress, as the API has it: where it names
/// its types, if it names Ingress, and where it names none, always.
fn of_ingress(policy: &NetworkPolicy) -> bool {
    policy
        .spec
        .as_ref()
        .and_then(|s| s.policy_types.as_ref())
        .is_none_or(|types| types.iter().any(|t| t == "Ingress"))
}

/// Whether a label selector selects everything: no labels and no
/// expressions to match.
fn selects_all(selector: &LabelSelector) -> bool {
    selector
        .match_labels
        .as_ref()
        .is_none_or(BTreeMap::is_empty)
        && selector
            .match_expressions
            .as_ref()
            .is_none_or(Vec::is_empty)
}

/// Whether an ingress rule's `from` (of a policy over the sentinel's pods)
/// provably lets in every pod a task can run in, which is a pod of
/// the sentinel's own namespace. That is a rule with no `from`, or one of
/// whose peers is:
///
/// - every pod of the namespace, or of every namespace: a `podSelector`
///   that selects all, beside no `namespaceSelector` (the policy's own
///   namespace, the task's) or one that selects all, or a
///   `namespaceSelector` that selects all with no `podSelector`.
///
/// An `ipBlock` is not one, not even `0.0.0.0/0`: whether a block matches a
/// pod's own address is the CNI's to decide (the API has blocks for
/// addresses outside the cluster), and one that does not would keep every
/// task's pod out. Anything else is taken to leave some pod out: the answer
/// that refuses.
fn from_every_pod(from: Option<&[NetworkPolicyPeer]>) -> bool {
    let Some(peers) = from.filter(|peers| !peers.is_empty()) else {
        return true;
    };
    peers.iter().any(|peer| {
        if peer.ip_block.is_some() {
            return false;
        }
        match (&peer.pod_selector, &peer.namespace_selector) {
            (Some(pods), None) => selects_all(pods),
            (Some(pods), Some(namespaces)) => selects_all(pods) && selects_all(namespaces),
            (None, Some(namespaces)) => selects_all(namespaces),
            (None, None) => false,
        }
    })
}

/// How a rule's named port is taken where the sentinel's pod declares no
/// port of that name: the way that refuses the task, which is not the same
/// for both directions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Unnamed {
    /// An allowlist's egress rule: it may take the sentinel in.
    Admits,
    /// An ingress rule of a policy that holds the sentinel: it does not let
    /// a pod in.
    KeepsOut,
}

/// Whether `ports` (a rule's) admits TCP to the sentinel's pod `pod` on the
/// port the Service sends to, or by number to `also` (the Service's own
/// port, which a CNI may judge a connection to its address by). No ports is
/// every port. A named port is the pod's port of that name, which is a
/// container port the pod declares; where it declares none of that name,
/// `unnamed` says.
fn ports_admit(
    ports: Option<&Vec<NetworkPolicyPort>>,
    pod: &SentinelPod,
    also: Option<u16>,
    unnamed: Unnamed,
) -> bool {
    let Some(ports) = ports.filter(|ports| !ports.is_empty()) else {
        return true;
    };
    let numbered = |n: i32, end: Option<i32>, port: u16| match end {
        Some(end) => n <= i32::from(port) && i32::from(port) <= end,
        None => n == i32::from(port),
    };
    ports.iter().any(|p| {
        p.protocol.as_deref().is_none_or(|proto| proto == "TCP")
            && match &p.port {
                None => true,
                Some(IntOrString::String(name)) => match pod.named.get(name) {
                    Some(port) => *port == pod.port,
                    None => unnamed == Unnamed::Admits,
                },
                Some(IntOrString::Int(n)) => std::iter::once(pod.port)
                    .chain(also)
                    .any(|port| numbered(*n, p.end_port, port)),
            }
    })
}

/// Where no policy of `policies` that selects a sentinel's pod and is one of
/// ingress lets every pod in on its port, the first such pod and the
/// policies that hold it. A pod would be refused at the sentinel by them,
/// and be taken for held by its own. A rule's named port lets a pod in only
/// where the sentinel's pod declares that name for the port.
pub fn fenced(policies: &[NetworkPolicy], sentinel: &Sentinel) -> Result<(), String> {
    for pod in &sentinel.pods {
        let holding: Vec<&NetworkPolicy> = policies
            .iter()
            .filter(|p| {
                p.spec
                    .as_ref()
                    .is_some_and(|s| selects(s.pod_selector.as_ref(), &pod.labels))
                    && of_ingress(p)
            })
            .collect();
        if holding.is_empty() {
            continue;
        }
        let open = holding.iter().any(|p| {
            p.spec
                .as_ref()
                .and_then(|s| s.ingress.as_ref())
                .into_iter()
                .flatten()
                .any(|rule| {
                    from_every_pod(rule.from.as_deref())
                        && ports_admit(rule.ports.as_ref(), pod, None, Unnamed::KeepsOut)
                })
        });
        if !open {
            let names: Vec<String> = holding
                .iter()
                .map(|p| format!("'{}'", p.metadata.name.as_deref().unwrap_or_default()))
                .collect();
            return Err(format!(
                "the network sentinel's pod '{}' is held by the NetworkPolicy {} to an \
                 ingress list that does not let every pod in on its port {}. A pod refused \
                 at the sentinel by that policy would be taken for held by its own. Let \
                 every pod in on that port (an ingress rule with no `from`, or one from \
                 `podSelector: {{}}` or `namespaceSelector: {{}}`, naming the port by its \
                 number or by a name the sentinel's container declares; an ipBlock is not \
                 taken for every pod), or keep the policy from the sentinel's pods",
                pod.name,
                names.join(", "),
                pod.port
            ));
        }
    }
    Ok(())
}

/// Whether `selector`, a peer's namespace selector, rules out the namespace
/// `namespace` by its name. Its other labels are not known here, so nothing
/// else rules it out.
fn rules_out_namespace(selector: &LabelSelector, namespace: &str) -> bool {
    let by_label = selector
        .match_labels
        .as_ref()
        .and_then(|labels| labels.get(NAMESPACE_NAME))
        .is_some_and(|name| name != namespace);
    let by_expression = selector.match_expressions.iter().flatten().any(|e| {
        e.key == NAMESPACE_NAME && {
            let values = e.values.as_deref().unwrap_or_default();
            let named = values.iter().any(|v| v == namespace);
            match e.operator.as_str() {
                "In" => !named,
                "NotIn" => named,
                "DoesNotExist" => true,
                _ => false,
            }
        }
    });
    by_label || by_expression
}

/// Whether `cidr` holds `ip`. `None` where `cidr` cannot be read.
fn cidr_holds(cidr: &str, ip: IpAddr) -> Option<bool> {
    let (addr, bits) = cidr.trim().split_once('/')?;
    let addr: IpAddr = addr.parse().ok()?;
    let bits: u32 = bits.parse().ok()?;
    match (addr, ip) {
        (IpAddr::V4(net), IpAddr::V4(ip)) if bits <= 32 => {
            let mask = u32::MAX.checked_shl(32 - bits).unwrap_or(0);
            Some(u32::from(net) & mask == u32::from(ip) & mask)
        }
        (IpAddr::V6(net), IpAddr::V6(ip)) if bits <= 128 => {
            let mask = u128::MAX.checked_shl(128 - bits).unwrap_or(0);
            Some(u128::from(net) & mask == u128::from(ip) & mask)
        }
        (IpAddr::V4(_), IpAddr::V6(_)) | (IpAddr::V6(_), IpAddr::V4(_)) => Some(false),
        _ => None,
    }
}

/// Whether `peer` (of an egress rule of a policy in `namespace`) may be the
/// sentinel's pod `pod`, at any of its addresses, or its Service at any of
/// `service`. What cannot be told is taken to be.
fn peer_admits(
    peer: &NetworkPolicyPeer,
    pod: &SentinelPod,
    service: &[IpAddr],
    namespace: &str,
) -> bool {
    if let Some(block) = &peer.ip_block {
        return pod.ips.iter().chain(service).any(|&ip| {
            let held = cidr_holds(&block.cidr, ip).unwrap_or(true);
            let excepted = block
                .except
                .iter()
                .flatten()
                .any(|except| cidr_holds(except, ip) == Some(true));
            held && !excepted
        });
    }
    if let Some(ns) = &peer.namespace_selector {
        if rules_out_namespace(ns, namespace) {
            return false;
        }
    }
    selects(peer.pod_selector.as_ref(), &pod.labels)
}

/// Where the allowlist's policy `policy` (in `namespace`) may admit the
/// sentinel, the first of its egress rules that may, said as a reason.
pub fn admitted_by(policy: &NetworkPolicy, sentinel: &Sentinel, namespace: &str) -> Option<String> {
    let rules = policy.spec.as_ref()?.egress.as_ref()?;
    for (n, rule) in rules.iter().enumerate() {
        for pod in &sentinel.pods {
            let on_its_port = ports_admit(
                rule.ports.as_ref(),
                pod,
                Some(sentinel.addr.port()),
                Unnamed::Admits,
            );
            // No `to`, or an empty one, is every address: the sentinel's
            // among them. (Elsewhere such a rule is refused as well; this
            // says so of itself.)
            let to_it = rule.to.as_ref().is_none_or(Vec::is_empty)
                || rule
                    .to
                    .iter()
                    .flatten()
                    .any(|peer| peer_admits(peer, pod, &sentinel.service_ips, namespace));
            if on_its_port && to_it {
                let addrs = |ips: &[IpAddr]| {
                    ips.iter()
                        .map(IpAddr::to_string)
                        .collect::<Vec<_>>()
                        .join(", ")
                };
                return Some(format!(
                    "its egress rule {} may admit the network sentinel (the pod '{}' at {}:{} \
                     ({}), or the Service '{SENTINEL_SERVICE}' at {} ({})). A pod is seen to \
                     be held by the sentinel no longer answering it, so an allowlist must \
                     leave it out: a rule whose podSelector, ipBlock or ports take it in would \
                     have every task under this allowlist fail unstarted. A named port the \
                     sentinel's pod does not declare, or a namespaceSelector that does not \
                     rule out namespace '{namespace}' by its name ({NAMESPACE_NAME}), is taken \
                     to take it in",
                    n + 1,
                    pod.name,
                    pod.ips[0],
                    pod.port,
                    addrs(&pod.ips),
                    sentinel.addr,
                    addrs(&sentinel.service_ips),
                ));
            }
        }
    }
    None
}

/// The probe an allowlist's gate is given: the sentinel's address, where the
/// sentinel is up (`service`, `pods`), nothing of `policies` stands between
/// it and a pod but the pod's own, and the allowlist's policy (`policy`,
/// named so in `policies`) does not admit it. `Err` says which is not so.
pub fn probe_for(
    policies: &[NetworkPolicy],
    policy: &str,
    service: Option<&Service>,
    pods: &[Pod],
    namespace: &str,
) -> Result<SocketAddr, Unfit> {
    read(policies, policy, service, pods, namespace).map(|reading| reading.addr)
}

/// What the engine read of the sentinel for one task, before its pod was
/// made: the probe its gate is given, and what is read again, once the gate
/// has let the pod through, to see that nothing of it moved while the gate
/// asked ([`unchanged`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reading {
    /// The Service's address and port.
    pub addr: SocketAddr,
    /// What the gate asks, all of which must go silent: the Service's
    /// address, and each address of each pod behind it that is up, on the
    /// port the Service sends to. A pod's own address does not depend on the
    /// Service's routing having reached the task's node, so a pod whose node
    /// has not learnt the Service yet is not taken for held for that; and
    /// [`admitted_by`] reads the allowlist against those addresses as well.
    pub probes: Vec<SocketAddr>,
    service_ips: Vec<IpAddr>,
    service_uid: Option<String>,
    /// Each pod the Service's selector found, up or not, by uid.
    pods: BTreeMap<String, Mark>,
    /// Each policy that selects any of those pods, and the allowlist's own,
    /// by name: its uid and resourceVersion.
    policies: BTreeMap<String, (Option<String>, Option<String>)>,
}

/// [`probe_for`], with what is kept of the sentinel to be read again: see
/// [`Reading`].
pub fn read(
    policies: &[NetworkPolicy],
    policy: &str,
    service: Option<&Service>,
    pods: &[Pod],
    namespace: &str,
) -> Result<Reading, Unfit> {
    let sentinel = sentinel_of(service, pods)?;
    fenced(policies, &sentinel).map_err(Unfit::seen_up)?;
    let own = policies
        .iter()
        .find(|p| p.metadata.name.as_deref() == Some(policy))
        .ok_or_else(|| Unfit::seen_up(format!("the NetworkPolicy '{policy}' is not there")))?;
    if let Some(why) = admitted_by(own, &sentinel, namespace) {
        return Err(Unfit::seen_up(format!(
            "the NetworkPolicy '{policy}' does not leave out the network sentinel: {why}"
        )));
    }
    let versions = policies
        .iter()
        .filter(|p| {
            p.metadata.name.as_deref() == Some(policy)
                || sentinel.all_labels.iter().any(|labels| {
                    p.spec
                        .as_ref()
                        .is_some_and(|s| selects(s.pod_selector.as_ref(), labels))
                })
        })
        .map(|p| {
            (
                p.metadata.name.clone().unwrap_or_default(),
                (p.metadata.uid.clone(), p.metadata.resource_version.clone()),
            )
        })
        .collect();
    let mut probes = vec![sentinel.addr];
    for pod in &sentinel.pods {
        for ip in &pod.ips {
            let probe = SocketAddr::new(*ip, pod.port);
            if !probes.contains(&probe) {
                probes.push(probe);
            }
        }
    }
    Ok(Reading {
        addr: sentinel.addr,
        probes,
        service_ips: sentinel.service_ips,
        service_uid: sentinel.service_uid,
        pods: sentinel.marks,
        policies: versions,
    })
}

/// Whether the sentinel, read as `now` once a task's gate has let its pod
/// through, is as it was read `before` the pod was made: if not, everything
/// that moved, said as a reason. Its silence through the gate is the
/// policy's only where it is.
///
/// - The same Service: uid, address, port and every address it has.
/// - The same pods. Each that was up is up, has not restarted, and its
///   Ready condition has not changed since (not even to come back: the
///   time it last changed is the same), so it was ready, and answering its
///   probe, all through. Each that was not up has not changed its Ready
///   condition either, so it was never ready, and never one the Service
///   sent to. None is gone, but one that was being deleted then, which the
///   Service no longer sent to; none is new.
/// - The policies that select any of them, and the allowlist's own, at the
///   same versions, none new and none gone.
///
/// `now` is itself a reading, so everything [`read`] asks of a sentinel
/// holds of it as well.
pub fn unchanged(before: &Reading, now: &Reading) -> Result<(), String> {
    let mut moved = Vec::new();
    if before.service_uid != now.service_uid {
        moved.push(format!(
            "the Service '{SENTINEL_SERVICE}' was made again (uid {} then, {} now)",
            before.service_uid.as_deref().unwrap_or("none"),
            now.service_uid.as_deref().unwrap_or("none")
        ));
    }
    if (before.addr, &before.service_ips) != (now.addr, &now.service_ips) {
        moved.push(format!(
            "the Service '{SENTINEL_SERVICE}' was at {} and is at {}",
            before.addr, now.addr
        ));
    }
    for (uid, then) in &before.pods {
        let Some(is) = now.pods.get(uid) else {
            if !then.deleting {
                moved.push(format!("its pod '{}' is gone", then.name));
            }
            continue;
        };
        if then.up {
            if !is.up {
                moved.push(format!("its pod '{}' is no longer up", then.name));
            } else if is.restarts != then.restarts {
                moved.push(format!(
                    "its pod '{}' restarted ({} restarts then, {} now)",
                    then.name, then.restarts, is.restarts
                ));
            } else if is.ready != then.ready {
                moved.push(format!(
                    "its pod '{}' was not ready all through (its Ready condition changed)",
                    then.name
                ));
            }
        } else if is.ready != then.ready || is.up {
            moved.push(format!(
                "its pod '{}', which was not up, changed its Ready condition, and may have \
                 been one the Service sent to",
                then.name
            ));
        }
    }
    for (uid, is) in &now.pods {
        if !before.pods.contains_key(uid) {
            moved.push(format!("its pod '{}' is new", is.name));
        }
    }
    for (name, then) in &before.policies {
        match now.policies.get(name) {
            None => moved.push(format!("the NetworkPolicy '{name}' is gone")),
            Some(is) if is != then => moved.push(format!("the NetworkPolicy '{name}' changed")),
            Some(_) => {}
        }
    }
    for name in now.policies.keys() {
        if !before.policies.contains_key(name) {
            moved.push(format!("the NetworkPolicy '{name}' is new"));
        }
    }
    if moved.is_empty() {
        Ok(())
    } else {
        Err(moved.join("; "))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NS: &str = "dagron";

    fn service(spec: serde_json::Value) -> Service {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": {"name": SENTINEL_SERVICE},
            "spec": spec,
        }))
        .unwrap()
    }

    fn the_service() -> Service {
        service(serde_json::json!({
            "clusterIP": "10.43.0.20",
            "selector": {"app.kubernetes.io/component": "task-network-sentinel"},
            "ports": [{"port": 8080, "targetPort": "sentinel", "protocol": "TCP"}],
        }))
    }

    /// A sentinel pod at `ip`, as the chart makes one, running and ready.
    fn a_pod(name: &str, ip: &str) -> Pod {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": name,
                "uid": format!("uid-{name}"),
                "labels": {"app.kubernetes.io/component": "task-network-sentinel"},
            },
            "spec": {"containers": [{
                "name": "sentinel",
                "image": "dagron-ci-exec",
                "args": ["sentinel", "8080"],
                "ports": [{"name": "sentinel", "containerPort": 8080}],
                "readinessProbe": {"tcpSocket": {"port": "sentinel"}},
            }]},
            "status": {
                "phase": "Running",
                "podIP": ip,
                "conditions": [{"type": "Ready", "status": "True"}],
            },
        }))
        .unwrap()
    }

    fn policy(name: &str, spec: serde_json::Value) -> NetworkPolicy {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "networking.k8s.io/v1",
            "kind": "NetworkPolicy",
            "metadata": {"name": name},
            "spec": spec,
        }))
        .unwrap()
    }

    fn allowlist(egress: serde_json::Value) -> NetworkPolicy {
        policy(
            "dagron-task-allow-dagron-action",
            serde_json::json!({
                "podSelector": {"matchLabels": {"dagron.dev/network": "allow-dagron-action"}},
                "policyTypes": ["Ingress", "Egress"],
                "egress": egress,
            }),
        )
    }

    fn sentinel() -> Sentinel {
        sentinel_of(Some(&the_service()), &[a_pod("s-1", "10.42.0.7")]).unwrap()
    }

    /// The sentinel is its Service's address and port, and the pods behind
    /// it that are up, each at the port the Service sends to.
    #[test]
    fn the_sentinel_is_its_service_s_address_and_the_pods_that_are_up() {
        let mut down = a_pod("s-2", "10.42.0.8");
        down.status.as_mut().unwrap().conditions = Some(vec![]);
        let mut other = a_pod("x", "10.42.0.9");
        other.metadata.labels = Some([("app".to_string(), "x".to_string())].into());
        let got = sentinel_of(
            Some(&the_service()),
            &[a_pod("s-1", "10.42.0.7"), down, other],
        )
        .unwrap();
        assert_eq!(got.addr, "10.43.0.20:8080".parse().unwrap());
        assert_eq!(got.pods.len(), 1);
        assert_eq!(got.pods[0].name, "s-1");
        assert_eq!(got.pods[0].ips, ["10.42.0.7".parse::<IpAddr>().unwrap()]);
        assert_eq!(got.pods[0].named, [("sentinel".to_string(), 8080)].into());
        assert_eq!(got.service_ips, ["10.43.0.20".parse::<IpAddr>().unwrap()]);
        assert_eq!(got.pods[0].port, 8080);
        assert_eq!(
            selector_string(&selector_of(&the_service()).unwrap()),
            "app.kubernetes.io/component=task-network-sentinel"
        );
    }

    /// No Service, one with no address, no selector, or more than one port,
    /// and no pod behind it that is up, is no sentinel, and each says why.
    #[test]
    fn a_sentinel_that_is_not_there_or_not_up_is_none() {
        let pods = [a_pod("s-1", "10.42.0.7")];
        let why = sentinel_of(None, &pods).unwrap_err().why;
        assert!(
            why.contains("is not there") && why.contains("engine.taskNetworkAllowlists"),
            "{why}"
        );
        let headless = service(serde_json::json!({
            "clusterIP": "None",
            "selector": {"app.kubernetes.io/component": "task-network-sentinel"},
            "ports": [{"port": 8080}],
        }));
        assert!(sentinel_of(Some(&headless), &pods)
            .unwrap_err()
            .why
            .contains("no cluster address"));
        let unselecting =
            service(serde_json::json!({"clusterIP": "10.43.0.20", "ports": [{"port": 8080}]}));
        assert!(sentinel_of(Some(&unselecting), &pods)
            .unwrap_err()
            .why
            .contains("no selector"));
        let two = service(serde_json::json!({
            "clusterIP": "10.43.0.20",
            "selector": {"app.kubernetes.io/component": "task-network-sentinel"},
            "ports": [{"port": 8080}, {"port": 8081}],
        }));
        assert!(sentinel_of(Some(&two), &pods)
            .unwrap_err()
            .why
            .contains("has 2 ports"));
        let udp = service(serde_json::json!({
            "clusterIP": "10.43.0.20",
            "selector": {"app.kubernetes.io/component": "task-network-sentinel"},
            "ports": [{"port": 8080, "protocol": "UDP"}],
        }));
        assert!(sentinel_of(Some(&udp), &pods)
            .unwrap_err()
            .why
            .contains("by TCP"));

        let why = sentinel_of(Some(&the_service()), &[]).unwrap_err().why;
        assert!(why.contains("it selects no pod"), "{why}");
        let not_ready = || {
            Some(vec![serde_json::from_value(
                serde_json::json!({"type": "Ready", "status": "False"}),
            )
            .unwrap()])
        };
        let mut pending = a_pod("s-1", "10.42.0.7");
        pending.status.as_mut().unwrap().phase = Some("Pending".into());
        pending.status.as_mut().unwrap().conditions = not_ready();
        let mut unready = a_pod("s-2", "10.42.0.8");
        unready.status.as_mut().unwrap().conditions = not_ready();
        let mut going = a_pod("s-6", "10.42.0.12");
        going.metadata.deletion_timestamp =
            Some(serde_json::from_value(serde_json::json!("2026-12-11T00:00:00Z")).unwrap());
        let why = sentinel_of(Some(&the_service()), &[pending, unready, going])
            .unwrap_err()
            .why;
        for said in [
            "'s-1' is not running",
            "'s-2' is not ready",
            "'s-6' is being deleted",
            "no sentinel behind it that is up",
        ] {
            assert!(why.contains(said), "{said}: {why}");
        }

        // Ready, and so sent to by the Service, and not a sentinel that is
        // known to listen: refused, even beside one that is up.
        let mut unprobed = a_pod("s-3", "10.42.0.9");
        unprobed.spec.as_mut().unwrap().containers[0].readiness_probe = None;
        let mut elsewhere = a_pod("s-4", "10.42.0.10");
        elsewhere.spec.as_mut().unwrap().containers[0].readiness_probe =
            Some(serde_json::from_value(serde_json::json!({"tcpSocket": {"port": 9090}})).unwrap());
        let mut execs = a_pod("s-5", "10.42.0.11");
        execs.spec.as_mut().unwrap().containers[0].readiness_probe = Some(
            serde_json::from_value(serde_json::json!({"exec": {"command": ["true"]}})).unwrap(),
        );
        let mut other_host = a_pod("s-7", "10.42.0.13");
        other_host.spec.as_mut().unwrap().containers[0].readiness_probe = Some(
            serde_json::from_value(
                serde_json::json!({"tcpSocket": {"port": "sentinel", "host": "10.42.0.99"}}),
            )
            .unwrap(),
        );
        let why = sentinel_of(
            Some(&the_service()),
            &[
                a_pod("s-0", "10.42.0.6"),
                unprobed,
                elsewhere,
                execs,
                other_host,
            ],
        )
        .unwrap_err()
        .why;
        for said in [
            "sends to pods that are ready and are not sentinels that are up",
            "'s-3' is not made ready by a TCP readiness probe of port 8080",
            "'s-4' is not made ready by a TCP readiness probe of port 8080",
            "'s-5' is not made ready",
            "'s-7' is not made ready by a TCP readiness probe of port 8080 at its own address",
        ] {
            assert!(why.contains(said), "{said}: {why}");
        }
        // A probe whose host is the pod's own address is of the pod.
        let mut own_host = a_pod("s-8", "10.42.0.14");
        own_host.spec.as_mut().unwrap().containers[0].readiness_probe = Some(
            serde_json::from_value(
                serde_json::json!({"tcpSocket": {"port": 8080, "host": "10.42.0.14"}}),
            )
            .unwrap(),
        );
        assert!(sentinel_of(Some(&the_service()), &[own_host]).is_ok());
    }

    /// An ingress rule lets every pod a task can run in through to the
    /// sentinel where its `from` is none, or names every pod of the
    /// namespace, or of every namespace. A block, even of every address, is
    /// not taken for that (whether it matches a pod is the CNI's); nor is a
    /// selector that selects some.
    #[test]
    fn an_ingress_rule_from_every_pod_lets_the_task_in() {
        let s = sentinel();
        let from = |peers: serde_json::Value| {
            policy(
                "default-deny-and-same-namespace",
                serde_json::json!({
                    "podSelector": {},
                    "policyTypes": ["Ingress"],
                    "ingress": [{"from": peers, "ports": [{"port": 8080}]}],
                }),
            )
        };
        for every in [
            serde_json::json!([{"podSelector": {}}]),
            serde_json::json!([{"podSelector": {"matchLabels": {}}}]),
            serde_json::json!([{"namespaceSelector": {}}]),
            serde_json::json!([{"namespaceSelector": {}, "podSelector": {}}]),
            serde_json::json!([
                {"podSelector": {"matchLabels": {"app": "engine"}}},
                {"podSelector": {}},
            ]),
            serde_json::json!([]),
        ] {
            assert_eq!(fenced(&[from(every.clone())], &s), Ok(()), "{every}");
        }
        for some in [
            serde_json::json!([{"podSelector": {"matchLabels": {"app": "engine"}}}]),
            serde_json::json!([{"podSelector": {"matchExpressions": [
                {"key": "dagron.dev/network", "operator": "DoesNotExist"}]}}]),
            serde_json::json!([{"podSelector": {}, "namespaceSelector": {"matchLabels": {"team": "a"}}}]),
            serde_json::json!([{"namespaceSelector": {"matchLabels": {"team": "a"}}}]),
            serde_json::json!([{"ipBlock": {"cidr": "0.0.0.0/0"}}]),
            serde_json::json!([{"ipBlock": {"cidr": "::/0"}}]),
            serde_json::json!([{"ipBlock": {"cidr": "10.42.0.0/16"}}]),
        ] {
            assert!(fenced(&[from(some.clone())], &s).is_err(), "{some}");
        }
    }

    /// An egress rule with no `to`, or an empty one, is every address: it
    /// admits the sentinel on its port, whatever else checks it.
    #[test]
    fn an_egress_rule_to_everywhere_admits_the_sentinel() {
        let s = sentinel();
        for rule in [
            serde_json::json!({"ports": [{"port": 8080}]}),
            serde_json::json!({"to": [], "ports": [{"port": 8080}]}),
            serde_json::json!({}),
        ] {
            let list = allowlist(serde_json::json!([rule.clone()]));
            assert!(admitted_by(&list, &s, NS).is_some(), "{rule}");
        }
        let elsewhere = allowlist(serde_json::json!([{"ports": [{"port": 443}]}]));
        assert_eq!(admitted_by(&elsewhere, &s, NS), None, "another port");
    }

    /// What is wrong past a pod read up says so, and what is wrong before
    /// any (no Service, no selector, none up) does not.
    #[test]
    fn an_unfit_sentinel_says_whether_a_pod_of_it_was_up() {
        let pods = [a_pod("s-1", "10.42.0.7")];
        let name = "dagron-task-allow-dagron-action";
        let own = allowlist(serde_json::json!([
            {"to": [{"ipBlock": {"cidr": "10.43.0.1/32"}}], "ports": [{"port": 443}]},
        ]));
        let deny_all = policy("deny-all", serde_json::json!({"podSelector": {}}));
        let fenced_off = read(&[own, deny_all], name, Some(&the_service()), &pods, NS).unwrap_err();
        assert!(fenced_off.up && !fenced_off.not_up, "{fenced_off}");
        let wide = allowlist(serde_json::json!([{"to": [{"podSelector": {}}]}]));
        let taken_in = read(&[wide], name, Some(&the_service()), &pods, NS).unwrap_err();
        assert!(taken_in.up, "{taken_in}");
        let missing = read(&[], name, None, &pods, NS).unwrap_err();
        assert!(!missing.up && !missing.not_up, "{missing}");
        let none_up = read(&[], name, Some(&the_service()), &[], NS).unwrap_err();
        assert!(!none_up.up && none_up.not_up, "{none_up}");
    }

    /// A sentinel as it should be with no pod up is unfit only for now,
    /// whether its pods are not ready, being deleted (a drain), or none;
    /// one unfit in any other way is unfit for good.
    #[test]
    fn a_sentinel_with_no_pod_up_is_down_for_now() {
        let mut down = a_pod("s-1", "10.42.0.7");
        down.status.as_mut().unwrap().conditions = Some(vec![serde_json::from_value(
            serde_json::json!({"type": "Ready", "status": "False"}),
        )
        .unwrap()]);
        let unfit = sentinel_of(Some(&the_service()), &[down]).unwrap_err();
        assert!(
            unfit.why.contains("no sentinel behind it that is up"),
            "{unfit}"
        );
        assert!(unfit.not_up);
        // Drained: still ready, and being deleted; the Service no longer
        // sends to it.
        let mut going = a_pod("s-2", "10.42.0.8");
        going.metadata.deletion_timestamp =
            Some(serde_json::from_value(serde_json::json!("2026-12-11T00:00:00Z")).unwrap());
        assert!(
            sentinel_of(Some(&the_service()), &[going])
                .unwrap_err()
                .not_up
        );
        assert!(sentinel_of(Some(&the_service()), &[]).unwrap_err().not_up);
        // For good: no Service, or a ready pod that is no sentinel.
        assert!(!sentinel_of(None, &[]).unwrap_err().not_up);
        let mut unprobed = a_pod("s-3", "10.42.0.9");
        unprobed.spec.as_mut().unwrap().containers[0].readiness_probe = None;
        assert!(
            !sentinel_of(Some(&the_service()), &[unprobed])
                .unwrap_err()
                .not_up
        );
    }

    /// A Service that sends to pods that are not ready, or only to those on
    /// the asking pod's node, is no sentinel a gate can ask.
    #[test]
    fn a_service_that_sends_where_nothing_may_listen_is_refused() {
        let pods = [a_pod("s-1", "10.42.0.7")];
        let with = |extra: serde_json::Value| {
            let mut spec = serde_json::json!({
                "clusterIP": "10.43.0.20",
                "selector": {"app.kubernetes.io/component": "task-network-sentinel"},
                "ports": [{"port": 8080, "targetPort": "sentinel"}],
            });
            spec.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            sentinel_of(Some(&service(spec)), &pods)
        };
        assert!(with(serde_json::json!({"publishNotReadyAddresses": true}))
            .unwrap_err()
            .why
            .contains("publishNotReadyAddresses: true"));
        assert!(with(serde_json::json!({"publishNotReadyAddresses": false})).is_ok());
        assert!(with(serde_json::json!({"internalTrafficPolicy": "Local"}))
            .unwrap_err()
            .why
            .contains("internalTrafficPolicy is Local"));
        assert!(with(serde_json::json!({"internalTrafficPolicy": "Cluster"})).is_ok());
        assert!(with(serde_json::json!({})).is_ok());
    }

    /// A numbered targetPort, or none (the Service's own port), is the port
    /// the probe has to be of.
    #[test]
    fn the_port_the_service_sends_to_is_the_one_probed() {
        let numbered = service(serde_json::json!({
            "clusterIP": "10.43.0.20",
            "selector": {"app.kubernetes.io/component": "task-network-sentinel"},
            "ports": [{"port": 80, "targetPort": 8080}],
        }));
        let got = sentinel_of(Some(&numbered), &[a_pod("s-1", "10.42.0.7")]).unwrap();
        assert_eq!((got.addr.port(), got.pods[0].port), (80, 8080));
        let same = service(serde_json::json!({
            "clusterIP": "10.43.0.20",
            "selector": {"app.kubernetes.io/component": "task-network-sentinel"},
            "ports": [{"port": 8080}],
        }));
        assert!(sentinel_of(Some(&same), &[a_pod("s-1", "10.42.0.7")]).is_ok());
        let wrong = service(serde_json::json!({
            "clusterIP": "10.43.0.20",
            "selector": {"app.kubernetes.io/component": "task-network-sentinel"},
            "ports": [{"port": 8080, "targetPort": 9090}],
        }));
        assert!(sentinel_of(Some(&wrong), &[a_pod("s-1", "10.42.0.7")]).is_err());
    }

    /// Nothing of the namespace may hold the sentinel to an ingress list
    /// that leaves out any pod on its port. A policy of egress alone, one
    /// that selects other pods, and one that lets every pod in on the port,
    /// are no such thing.
    #[test]
    fn a_sentinel_behind_an_ingress_list_is_refused() {
        let s = sentinel();
        let deny_all = policy("deny-all", serde_json::json!({"podSelector": {}}));
        let why = fenced(std::slice::from_ref(&deny_all), &s).unwrap_err();
        assert!(
            why.contains("'deny-all'") && why.contains("port 8080"),
            "{why}"
        );
        let from_some = policy(
            "from-some",
            serde_json::json!({
                "podSelector": {},
                "policyTypes": ["Ingress"],
                "ingress": [{"from": [{"podSelector": {"matchLabels": {"app": "engine"}}}]}],
            }),
        );
        assert!(fenced(&[from_some], &s).is_err());
        let other_port = policy(
            "other-port",
            serde_json::json!({
                "podSelector": {},
                "ingress": [{"ports": [{"port": 9090}]}],
            }),
        );
        assert!(fenced(&[other_port], &s).is_err());

        let egress_only = policy(
            "egress-only",
            serde_json::json!({"podSelector": {}, "policyTypes": ["Egress"]}),
        );
        let others = policy(
            "others",
            serde_json::json!({"podSelector": {"matchLabels": {"app": "engine"}}}),
        );
        let open = policy(
            "open-on-the-port",
            serde_json::json!({
                "podSelector": {"matchLabels": {"app.kubernetes.io/component": "task-network-sentinel"}},
                "ingress": [{"ports": [{"port": 8080, "protocol": "TCP"}]}],
            }),
        );
        assert_eq!(fenced(&[egress_only, others.clone()], &s), Ok(()));
        assert_eq!(
            fenced(&[deny_all, open, others], &s),
            Ok(()),
            "the open one lets every pod in"
        );
    }

    /// An allowlist must leave the sentinel out. Rules that name somewhere
    /// else (the API server's address, the name servers, another app's pods,
    /// a block with the sentinel excepted, another port) leave it out; a rule
    /// that takes in its pod, its Service's address, or that cannot be told
    /// not to, does not.
    #[test]
    fn an_allowlist_that_may_admit_the_sentinel_is_refused() {
        let s = sentinel();
        let leaves_out = allowlist(serde_json::json!([
            {"to": [{"ipBlock": {"cidr": "172.18.0.2/32"}}], "ports": [{"port": 6443}]},
            {"to": [{"ipBlock": {"cidr": "10.43.0.1/32"}}], "ports": [{"port": 443}]},
            {"to": [{"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "kube-system"}},
                     "podSelector": {"matchLabels": {"k8s-app": "kube-dns"}}}],
             "ports": [{"port": 53, "protocol": "UDP"}, {"port": 53, "protocol": "TCP"}]},
            {"to": [{"podSelector": {"matchLabels": {"app.kubernetes.io/component": "dagron-api"}}}]},
            {"to": [{"ipBlock": {"cidr": "10.0.0.0/8", "except": ["10.42.0.0/16", "10.43.0.0/16"]}}]},
            {"to": [{"podSelector": {}}], "ports": [{"port": 8000, "endPort": 8079}]},
            {"to": [{"namespaceSelector": {"matchExpressions": [
                {"key": "kubernetes.io/metadata.name", "operator": "NotIn", "values": [NS]}]}}]},
            {"to": [{"ipBlock": {"cidr": "fd00::/8"}}]},
        ]));
        assert_eq!(admitted_by(&leaves_out, &s, NS), None);

        for (n, takes_in) in [
            serde_json::json!({"to": [{"podSelector": {}}]}),
            serde_json::json!({"to": [{"ipBlock": {"cidr": "10.42.0.0/16"}}], "ports": [{"port": 8080}]}),
            serde_json::json!({"to": [{"ipBlock": {"cidr": "10.43.0.20/32"}}]}),
            serde_json::json!({"to": [{"ipBlock": {"cidr": "0.0.0.0/0"}}]}),
            serde_json::json!({"to": [{"ipBlock": {"cidr": "not-a-block"}}]}),
            serde_json::json!({"to": [{"namespaceSelector": {}}]}),
            serde_json::json!({"to": [{"namespaceSelector": {"matchLabels": {"team": "a"}}}]}),
            serde_json::json!({"to": [{"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": NS}}}]}),
            serde_json::json!({"to": [{"podSelector": {}}], "ports": [{"port": "http"}]}),
            serde_json::json!({"to": [{"podSelector": {}}], "ports": [{"port": 8000, "endPort": 9000}]}),
            serde_json::json!({"to": [{"podSelector": {"matchExpressions": [
                {"key": "app.kubernetes.io/component", "operator": "Exists"}]}}]}),
        ]
        .into_iter()
        .enumerate()
        {
            let list = allowlist(serde_json::json!([
                {"to": [{"ipBlock": {"cidr": "10.43.0.1/32"}}], "ports": [{"port": 443}]},
                takes_in,
            ]));
            let why = admitted_by(&list, &s, NS).unwrap_or_else(|| panic!("rule {n} takes it in"));
            assert!(
                why.contains("its egress rule 2 may admit the network sentinel")
                    && why.contains("'s-1' at 10.42.0.7:8080")
                    && why.contains("10.43.0.20:8080"),
                "{n}: {why}"
            );
        }
    }

    #[test]
    fn a_block_holds_the_addresses_it_says() {
        let ip = |s: &str| s.parse::<IpAddr>().unwrap();
        assert_eq!(cidr_holds("10.42.0.0/16", ip("10.42.3.4")), Some(true));
        assert_eq!(cidr_holds("10.42.0.0/16", ip("10.43.0.1")), Some(false));
        assert_eq!(cidr_holds("0.0.0.0/0", ip("192.0.2.1")), Some(true));
        assert_eq!(cidr_holds("10.43.0.20/32", ip("10.43.0.20")), Some(true));
        assert_eq!(cidr_holds("fd00::/8", ip("fd12::1")), Some(true));
        assert_eq!(cidr_holds("::/0", ip("fd12::1")), Some(true));
        assert_eq!(cidr_holds("fd00::/8", ip("10.0.0.1")), Some(false));
        assert_eq!(cidr_holds("10.0.0.0/33", ip("10.0.0.1")), None);
        assert_eq!(cidr_holds("10.0.0.0", ip("10.0.0.1")), None);
    }

    /// The probe is the sentinel's address where all three hold, and the
    /// first that does not is what is said.
    #[test]
    fn the_probe_is_the_sentinel_s_address_where_it_is_safe() {
        let pods = [a_pod("s-1", "10.42.0.7")];
        let own = allowlist(serde_json::json!([
            {"to": [{"ipBlock": {"cidr": "10.43.0.1/32"}}], "ports": [{"port": 443}]},
        ]));
        let name = "dagron-task-allow-dagron-action";
        assert_eq!(
            probe_for(
                std::slice::from_ref(&own),
                name,
                Some(&the_service()),
                &pods,
                NS
            ),
            Ok("10.43.0.20:8080".parse().unwrap())
        );
        assert!(probe_for(std::slice::from_ref(&own), name, None, &pods, NS)
            .unwrap_err()
            .why
            .contains("is not there"));
        let deny_all = policy("deny-all", serde_json::json!({"podSelector": {}}));
        assert!(
            probe_for(&[own, deny_all], name, Some(&the_service()), &pods, NS)
                .unwrap_err()
                .why
                .contains("'deny-all'")
        );
        let wide = allowlist(serde_json::json!([{"to": [{"podSelector": {}}]}]));
        let why = probe_for(&[wide], name, Some(&the_service()), &pods, NS)
            .unwrap_err()
            .why;
        assert!(
            why.contains(&format!(
                "the NetworkPolicy '{name}' does not leave out the network sentinel"
            )),
            "{why}"
        );
        assert!(probe_for(&[], name, Some(&the_service()), &pods, NS)
            .unwrap_err()
            .why
            .contains(&format!("'{name}' is not there")));
    }

    /// A named port in a policy that holds the sentinel lets a pod in only
    /// where the sentinel's container declares that name for its port. One
    /// it does not declare, or declares for another port, keeps pods out:
    /// the answer that refuses the task.
    #[test]
    fn a_named_ingress_port_lets_in_only_where_the_sentinel_declares_it() {
        let s = sentinel();
        let on = |port: serde_json::Value| {
            policy(
                "named",
                serde_json::json!({
                    "podSelector": {},
                    "policyTypes": ["Ingress"],
                    "ingress": [{"ports": [{"port": port}]}],
                }),
            )
        };
        assert_eq!(fenced(&[on(serde_json::json!("sentinel"))], &s), Ok(()));
        for keeps_out in ["http", "metrics"] {
            assert!(
                fenced(&[on(serde_json::json!(keeps_out))], &s).is_err(),
                "{keeps_out}"
            );
        }
        // Declared, for another port than the one the Service sends to.
        let mut two_ports = a_pod("s-1", "10.42.0.7");
        two_ports.spec.as_mut().unwrap().containers[0].ports = Some(
            serde_json::from_value(serde_json::json!([
                {"name": "sentinel", "containerPort": 8080},
                {"name": "metrics", "containerPort": 9090},
            ]))
            .unwrap(),
        );
        let s = sentinel_of(Some(&the_service()), &[two_ports]).unwrap();
        assert!(fenced(&[on(serde_json::json!("metrics"))], &s).is_err());
        assert_eq!(fenced(&[on(serde_json::json!("sentinel"))], &s), Ok(()));
    }

    /// In an allowlist's egress rule a named port the sentinel's pod declares
    /// for its port admits it, one it declares for another port does not,
    /// and one it does not declare at all may: the answer that refuses.
    #[test]
    fn a_named_egress_port_is_read_against_the_sentinel_s_ports() {
        let mut two_ports = a_pod("s-1", "10.42.0.7");
        two_ports.spec.as_mut().unwrap().containers[0].ports = Some(
            serde_json::from_value(serde_json::json!([
                {"name": "sentinel", "containerPort": 8080},
                {"name": "metrics", "containerPort": 9090},
            ]))
            .unwrap(),
        );
        let s = sentinel_of(Some(&the_service()), &[two_ports]).unwrap();
        let rule = |port: &str| {
            allowlist(serde_json::json!([
                {"to": [{"podSelector": {}}], "ports": [{"port": port}]},
            ]))
        };
        assert!(admitted_by(&rule("sentinel"), &s, NS).is_some());
        assert_eq!(admitted_by(&rule("metrics"), &s, NS), None);
        assert!(admitted_by(&rule("http"), &s, NS).is_some(), "not declared");
    }

    /// On a dual-stack cluster every address counts: a block that holds the
    /// pod's or the Service's second address takes the sentinel in, and the
    /// gate asks the Service and each address of each pod.
    #[test]
    fn every_address_of_a_dual_stack_sentinel_counts() {
        let dual = service(serde_json::json!({
            "clusterIP": "10.43.0.20",
            "clusterIPs": ["10.43.0.20", "fd00:43::20"],
            "selector": {"app.kubernetes.io/component": "task-network-sentinel"},
            "ports": [{"port": 8080, "targetPort": "sentinel", "protocol": "TCP"}],
        }));
        let mut pod = a_pod("s-1", "10.42.0.7");
        pod.status.as_mut().unwrap().pod_ips = Some(
            serde_json::from_value(serde_json::json!([{"ip": "10.42.0.7"}, {"ip": "fd00:42::7"}]))
                .unwrap(),
        );
        let s = sentinel_of(Some(&dual), std::slice::from_ref(&pod)).unwrap();
        assert_eq!(s.service_ips.len(), 2);
        assert_eq!(s.pods[0].ips.len(), 2);
        for block in ["fd00:42::/64", "fd00:43::20/128"] {
            let list = allowlist(serde_json::json!([{"to": [{"ipBlock": {"cidr": block}}]}]));
            assert!(admitted_by(&list, &s, NS).is_some(), "{block}");
        }
        let own = allowlist(serde_json::json!([
            {"to": [{"ipBlock": {"cidr": "10.43.0.1/32"}}], "ports": [{"port": 443}]},
        ]));
        let reading = read(
            &[own],
            "dagron-task-allow-dagron-action",
            Some(&dual),
            &[pod],
            NS,
        )
        .unwrap();
        let probes: Vec<String> = reading.probes.iter().map(|p| p.to_string()).collect();
        assert_eq!(
            probes,
            ["10.43.0.20:8080", "10.42.0.7:8080", "[fd00:42::7]:8080"]
        );
    }

    /// A reading of the sentinel, and the same read again once the gate has
    /// let a pod through: anything that moved in between is said, and
    /// nothing else is.
    #[test]
    fn a_sentinel_that_moved_while_the_gate_asked_is_seen_to_have() {
        let own = || {
            let mut own = allowlist(serde_json::json!([
                {"to": [{"ipBlock": {"cidr": "10.43.0.1/32"}}], "ports": [{"port": 443}]},
            ]));
            own.metadata.uid = Some("uid-own".into());
            own.metadata.resource_version = Some("1".into());
            own
        };
        let mut svc = the_service();
        svc.metadata.uid = Some("uid-svc".into());
        let ready_at = |pod: &mut Pod, at: &str| {
            pod.status.as_mut().unwrap().conditions = Some(vec![serde_json::from_value(
                serde_json::json!({"type": "Ready", "status": "True", "lastTransitionTime": at}),
            )
            .unwrap()]);
        };
        let mut a = a_pod("s-1", "10.42.0.7");
        ready_at(&mut a, "2026-12-11T00:00:00Z");
        let mut b = a_pod("s-2", "10.42.0.8");
        ready_at(&mut b, "2026-12-11T00:00:00Z");
        let mut down = a_pod("s-3", "10.42.0.9");
        down.status.as_mut().unwrap().conditions = Some(vec![serde_json::from_value(
            serde_json::json!({"type": "Ready", "status": "False", "lastTransitionTime": "2026-12-11T00:00:00Z"}),
        )
        .unwrap()]);
        let name = "dagron-task-allow-dagron-action";
        let reading = |policies: &[NetworkPolicy], svc: &Service, pods: &[Pod]| {
            read(policies, name, Some(svc), pods, NS).unwrap()
        };
        let before = reading(&[own()], &svc, &[a.clone(), b.clone(), down.clone()]);
        assert_eq!(
            unchanged(
                &before,
                &reading(&[own()], &svc, &[a.clone(), b.clone(), down.clone()])
            ),
            Ok(())
        );
        // A pod that went and came back: ready again, at a later time.
        let mut back = b.clone();
        ready_at(&mut back, "2026-12-11T00:00:05Z");
        let why = unchanged(
            &before,
            &reading(&[own()], &svc, &[a.clone(), back, down.clone()]),
        )
        .unwrap_err();
        assert!(why.contains("'s-2' was not ready all through"), "{why}");
        // One that restarted.
        let mut restarted = b.clone();
        restarted.status.as_mut().unwrap().container_statuses = Some(vec![serde_json::from_value(
            serde_json::json!({"name": "sentinel", "image": "x", "imageID": "", "ready": true, "restartCount": 1}),
        )
        .unwrap()]);
        let why = unchanged(
            &before,
            &reading(&[own()], &svc, &[a.clone(), restarted, down.clone()]),
        )
        .unwrap_err();
        assert!(why.contains("'s-2' restarted"), "{why}");
        // One gone, one new, one that was down and is up.
        let mut up_now = down.clone();
        ready_at(&mut up_now, "2026-12-11T00:00:03Z");
        let why = unchanged(
            &before,
            &reading(
                &[own()],
                &svc,
                &[a.clone(), up_now, a_pod("s-4", "10.42.0.10")],
            ),
        )
        .unwrap_err();
        for said in [
            "'s-2' is gone",
            "'s-4' is new",
            "'s-3', which was not up, changed its Ready condition",
        ] {
            assert!(why.contains(said), "{said}: {why}");
        }
        // The Service made again, at another address.
        let mut again = service(serde_json::json!({
            "clusterIP": "10.43.0.21",
            "selector": {"app.kubernetes.io/component": "task-network-sentinel"},
            "ports": [{"port": 8080, "targetPort": "sentinel", "protocol": "TCP"}],
        }));
        again.metadata.uid = Some("uid-svc-2".into());
        let why = unchanged(
            &before,
            &reading(&[own()], &again, &[a.clone(), b.clone(), down.clone()]),
        )
        .unwrap_err();
        assert!(
            why.contains("was made again") && why.contains("is at 10.43.0.21:8080"),
            "{why}"
        );
        // The allowlist changed, and a policy now selects the sentinel.
        let mut changed = own();
        changed.metadata.resource_version = Some("2".into());
        let open = policy(
            "open-on-the-port",
            serde_json::json!({
                "podSelector": {"matchLabels": {"app.kubernetes.io/component": "task-network-sentinel"}},
                "ingress": [{"ports": [{"port": 8080}]}],
            }),
        );
        let why = unchanged(
            &before,
            &reading(
                &[changed, open],
                &svc,
                &[a.clone(), b.clone(), down.clone()],
            ),
        )
        .unwrap_err();
        assert!(
            why.contains(&format!("the NetworkPolicy '{name}' changed"))
                && why.contains("the NetworkPolicy 'open-on-the-port' is new"),
            "{why}"
        );
        // A pod being deleted then, gone now: the Service no longer sent to it.
        let mut going = down.clone();
        going.metadata.deletion_timestamp =
            Some(serde_json::from_value(serde_json::json!("2026-12-11T00:00:00Z")).unwrap());
        let before = reading(&[own()], &svc, &[a.clone(), going]);
        assert_eq!(
            unchanged(&before, &reading(&[own()], &svc, &[a.clone()])),
            Ok(())
        );
    }
}
