//! `dagron-ci-exec wait-no-network SECS`: hold a pod until its network is
//! seen to be gone.
//!
//! On Kubernetes a task that asked for no network (`isolation: { network:
//! none }`) runs in a pod labelled for a NetworkPolicy that allows it
//! nothing. Whether that policy holds the pod is the cluster's CNI's doing,
//! and it is not every CNI's from a pod's first instant: one was seen to
//! leave a labelled pod its network for a second or two after it started.
//! A task that began then would reach what it was told it could not.
//!
//! So the task's pod is given an init container that runs this, last. It
//! asks for a connection at the addresses every pod is given: the cluster's
//! API server, and the pod's name servers. It ends once none of them has
//! answered [`UNANSWERED`] times running. The task's container starts after
//! it, in a pod that has been seen to reach none of them. A pod that still
//! gets an answer after `SECS` fails, and the task with it: nothing on its
//! cluster took its network.
//!
//! **What an answer is:** a connection, and nothing else. A refusal is not
//! one. These ports are open wherever their servers are reachable, so a
//! refusal comes from what stands between, and a CNI that rejects a packet
//! it will not carry, rather than dropping it, looks exactly so. An attempt
//! that could not be made at all (no descriptor to make it with, no memory)
//! is neither: it says nothing of the network, and the wait fails saying so
//! rather than count it as silence.
//!
//! **Why more than one address.** Silence at one address is also what that
//! address being down looks like, and the API server being down is when a
//! CNI is slowest to act on a new pod: it learns of the pod from it. A name
//! server is another process on other machines. With both asked, a pod is
//! let through on silence only if both are silent at once.
//!
//! **`wait-allowlist SECS PROBE`** is the same wait for a pod held to an
//! allowlist (`isolation: { network: allow:<name> }`): a policy of the
//! operator's that lets it reach some addresses and no others. An answer
//! from what the list allows says nothing, since that is what the list is
//! for, and a list may allow the API server and the name servers (an
//! action's pod must reach the API server). So it asks what the list does
//! NOT admit, `PROBE`, and the pod is held once that stops answering. The
//! engine names it: the namespace's network sentinel
//! (`dagron-task-network-sentinel`, a Service in front of `dagron-ci-exec
//! sentinel PORT`), which it read, as it dispatched the task, to be a
//! listener the kubelet saw ready, behind no policy of its own, and out of
//! the allowlist's reach. A refusal from a listener that is up is the
//! policy's. A refusal alone would prove nothing: k3s refuses at once both
//! what a policy denies and a port nothing listens on. The Service routes
//! only to a sentinel that is ready.
//!
//! `PROBE` is the Service's address and then, after commas, each address
//! of each sentinel pod that is up: all of them must go silent. A pod's own
//! address is reached by the CNI's routing alone, so a node that has yet to
//! route to the Service does not make an unheld pod look held. A refusal
//! and a timeout count alike (a CNI that drops what it will not carry times
//! out, one that rejects it refuses); what is said counts each.
//!
//! The engine reads the sentinel before the pod is made, and the gate asks
//! it once the pod has started, which may be minutes on (scheduling, image
//! pulls). A sentinel that went down in between would be silent, and its
//! silence taken for the policy's. So silence here is not the last word:
//! after this gate the pod has another init container, `wait-cleared SECS
//! FILE`, which waits for the engine's. The engine gives it once it has read
//! the sentinel again and found it as it was (the same Service, the same pods
//! ready all through and not restarted, the same policies); otherwise it
//! deletes the pod, its task unstarted.
//!
//! What is said ends with how often the sentinel answered first. A cluster
//! that takes hold of a pod a moment after it starts shows that it did; one
//! that holds a pod from its first instant (Calico, Cilium) shows nothing
//! either way, and zero is what it shows.
//!
//! `wait-allowlist SECS`, with no `PROBE`, is the wait an engine from before
//! the sentinel asks for: the API server alone, which such an allowlist then
//! must not allow. It is kept so that such an engine and this image work
//! together; an engine that names a probe never asks for it.
//!
//! **What this checks, and what it does not.** These addresses, as far as a
//! connection goes. A CNI applies a policy to a pod as a whole, so they
//! stand for the rest; that is not a proof of each of them, and a policy
//! that named these addresses alone would pass. The engine reads the
//! namespace's policies for that reason, as it starts and before each such
//! task. And silence is not told apart from an outage: a pod whose API
//! server and name servers were all down, on a cluster that had not yet
//! taken its network, would be let through.

use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, TcpStream};
use std::time::{Duration, Instant};

/// How long one connection is given to be made. One inside a cluster is
/// made in milliseconds, so a second with nothing is nothing.
pub const ATTEMPT: Duration = Duration::from_secs(1);

/// How many times in a row every address must go unanswered. More than one,
/// so that a packet lost on a working path is not taken for a path that is
/// gone.
pub const UNANSWERED: u32 = 3;

/// The wait between two rounds of asking.
pub const PAUSE: Duration = Duration::from_millis(200);

/// The port a name server answers on, by TCP as by UDP.
const NAME_SERVER_PORT: u16 = 53;

/// Where a pod's name servers are written.
pub const RESOLV_CONF: &str = "/etc/resolv.conf";

/// An address the gate asks, and what it is to the pod.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Place {
    pub addr: SocketAddr,
    pub what: &'static str,
}

impl std::fmt::Display for Place {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}, {}", self.addr, self.what)
    }
}

/// What asking came to, once: at one address, or at all of them together.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply {
    /// A connection was made. At all of them: at this one of them.
    Answered(String),
    /// None was made: refused, timed out, no way there, or turned back by a
    /// rule of the pod's own.
    Unanswered,
    /// The attempt could not be made, which says nothing of the network.
    NotAsked(String),
}

/// Why the wait ended without the network being gone.
#[derive(Debug, PartialEq, Eq)]
pub enum Stopped {
    /// Something answered, as late as this long after the wait began.
    Answered { who: String, after: Duration },
    /// It could not be asked.
    NotAsked(String),
}

/// Ask until nothing has answered [`UNANSWERED`] times running, or until
/// something still answers once `bound` has passed. `Ok` is how long it
/// took.
///
/// `ask` asks once, everywhere, and says what came of it; `elapsed` is the
/// time since the wait began; `pause` waits between two rounds. Given as
/// functions so that a test can be the network and the clock.
pub fn wait(
    mut ask: impl FnMut() -> Reply,
    mut elapsed: impl FnMut() -> Duration,
    mut pause: impl FnMut(Duration),
    bound: Duration,
) -> Result<Duration, Stopped> {
    let mut unanswered = 0;
    loop {
        match ask() {
            Reply::Answered(who) => {
                unanswered = 0;
                let after = elapsed();
                if after >= bound {
                    return Err(Stopped::Answered { who, after });
                }
            }
            Reply::Unanswered => {
                unanswered += 1;
                if unanswered >= UNANSWERED {
                    return Ok(elapsed());
                }
            }
            Reply::NotAsked(why) => return Err(Stopped::NotAsked(why)),
        }
        pause(PAUSE);
    }
}

/// What one attempt at a connection came to. A connection is an answer. The
/// errors a path gives are none: a refusal, a timeout, no route to the host
/// or its network, a reset, and the local refusal a pod's own rules give
/// (`EPERM` from a filter on its socket). Any other error is the attempt's
/// own, and is not taken for silence. `EADDRNOTAVAIL` is one of those: it
/// can be this pod with no port left to connect from, which says nothing of
/// where the connection was going.
pub fn reply(attempt: &io::Result<TcpStream>, place: &Place) -> Reply {
    use io::ErrorKind::*;
    match attempt {
        Ok(_) => Reply::Answered(place.to_string()),
        Err(e) => match e.kind() {
            ConnectionRefused | ConnectionReset | ConnectionAborted | TimedOut
            | HostUnreachable | NetworkUnreachable | NetworkDown | PermissionDenied => {
                Reply::Unanswered
            }
            _ => Reply::NotAsked(format!("{place}: {e}")),
        },
    }
}

/// Ask every one of `places` at once, each given [`ATTEMPT`]: an answer at
/// any is an answer, and with none, an attempt that could not be made is
/// what is said.
pub fn ask(places: &[Place]) -> Reply {
    ask_noting(places, &mut Silences::default())
}

/// How the attempts that went unanswered went: refused, or not (timed out,
/// no route, turned back by the pod's own rules). Said, not decided on: a
/// CNI that enforces a policy by dropping times out, and one that rejects
/// refuses, so neither is proof of a policy, nor of its absence.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Silences {
    pub refused: u32,
    pub otherwise: u32,
}

/// [`ask`], noting in `silences` how each unanswered attempt went.
pub fn ask_noting(places: &[Place], silences: &mut Silences) -> Reply {
    let attempts: Vec<(Reply, bool)> = std::thread::scope(|scope| {
        let asking: Vec<_> = places
            .iter()
            .map(|place| {
                scope.spawn(move || {
                    let attempt = TcpStream::connect_timeout(&place.addr, ATTEMPT);
                    let refused = matches!(
                        &attempt,
                        Err(e) if e.kind() == io::ErrorKind::ConnectionRefused
                    );
                    (reply(&attempt, place), refused)
                })
            })
            .collect();
        asking
            .into_iter()
            .map(|handle| {
                handle
                    .join()
                    .unwrap_or_else(|_| (Reply::NotAsked("an attempt did not end".into()), false))
            })
            .collect()
    });
    for (reply, refused) in &attempts {
        if *reply == Reply::Unanswered {
            if *refused {
                silences.refused += 1;
            } else {
                silences.otherwise += 1;
            }
        }
    }
    all_of(attempts.into_iter().map(|(reply, _)| reply).collect())
}

/// What several replies come to together: see [`ask`].
pub fn all_of(replies: Vec<Reply>) -> Reply {
    let mut not_asked = None;
    for reply in replies {
        match reply {
            Reply::Answered(_) => return reply,
            Reply::NotAsked(_) if not_asked.is_none() => not_asked = Some(reply),
            _ => {}
        }
    }
    not_asked.unwrap_or(Reply::Unanswered)
}

/// The API server's address, as a pod's environment gives it:
/// `KUBERNETES_SERVICE_HOST` and `KUBERNETES_SERVICE_PORT`.
pub fn api_server(host: Option<&str>, port: Option<&str>) -> Result<SocketAddr, String> {
    let (Some(host), Some(port)) = (host, port) else {
        return Err(
            "KUBERNETES_SERVICE_HOST and KUBERNETES_SERVICE_PORT are not both set: this is \
             not a pod's container"
                .into(),
        );
    };
    let ip: IpAddr = host
        .trim()
        .parse()
        .map_err(|_| format!("KUBERNETES_SERVICE_HOST is {host:?}, which is no address"))?;
    let port: u16 = port
        .trim()
        .parse()
        .map_err(|_| format!("KUBERNETES_SERVICE_PORT is {port:?}, which is no port"))?;
    Ok(SocketAddr::new(ip, port))
}

/// The name servers a `resolv.conf` names, as addresses to ask by TCP. One
/// on the pod's own loopback is left out: that is the pod, which a task with
/// no network still has. A line that names no address is left out too.
pub fn name_servers(resolv_conf: &str) -> Vec<SocketAddr> {
    resolv_conf
        .lines()
        .filter_map(|line| {
            let mut words = line.split_whitespace();
            (words.next()? == "nameserver").then_some(())?;
            // An IPv6 address may carry a zone (`fe80::1%eth0`).
            let ip: IpAddr = words.next()?.split('%').next()?.parse().ok()?;
            (!ip.is_loopback()).then(|| SocketAddr::new(ip, NAME_SERVER_PORT))
        })
        .collect()
}

/// A pod's `resolv.conf` as it was read, for [`run`]: its text, or none
/// where the pod has no such file, which is a pod with no name server to
/// ask. Any other failure to read it is `Err`: the file is there and names
/// what should be asked, and to go on without it would be to ask less than
/// a pod is held by, and say it was held.
pub fn resolv_conf(read: io::Result<String>) -> Result<Option<String>, String> {
    match read {
        Ok(text) => Ok(Some(text)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(format!(
            "whether this pod has a network could not be asked: {RESOLV_CONF}, which names \
             its name servers, could not be read: {e}"
        )),
    }
}

/// `SECS` as the command line gives it: a whole number of seconds, at
/// least one.
pub fn bound(secs: &str) -> Result<Duration, String> {
    match secs.trim().parse::<u64>() {
        Ok(secs) if secs > 0 => Ok(Duration::from_secs(secs)),
        _ => Err(format!(
            "SECS is {secs:?}: a whole number of seconds, at least 1"
        )),
    }
}

/// Where a pod is asked: the API server its environment names, and the name
/// servers `resolv_conf` names.
pub fn places(
    host: Option<&str>,
    port: Option<&str>,
    resolv_conf: Option<&str>,
) -> Result<Vec<Place>, String> {
    let mut places = vec![Place {
        addr: api_server(host, port)?,
        what: "the cluster's API server",
    }];
    places.extend(
        name_servers(resolv_conf.unwrap_or_default())
            .into_iter()
            .map(|addr| Place {
                addr,
                what: "its name server",
            }),
    );
    Ok(places)
}

/// What a pod is waited on to be held to, which is what is said of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Held {
    /// No network: nothing it is asked at may answer.
    NoNetwork,
    /// An allowlist, asked at its API server (`wait-allowlist SECS`, as an
    /// engine from before the sentinel runs it): the address it must not
    /// allow may not answer.
    Allowlist,
    /// An allowlist, asked at the sentinel the engine named
    /// (`wait-allowlist SECS PROBE`): the address it does not admit may not
    /// answer.
    Sentinel,
}

/// What the sentinel is to a pod, as the gate says it.
pub const SENTINEL: &str = "the namespace's network sentinel, which its allowlist does not admit";

/// What a pod of the sentinel, asked at its own address, is to a pod.
pub const SENTINEL_POD: &str = "a pod of the network sentinel, at its own address";

/// One address of `PROBE` as the command line gives it: an address and a
/// port, as `10.43.0.20:8080` or `[fd00::20]:8080`. A name is not taken: the
/// engine resolved the sentinel's Service, and a name would have the pod ask
/// a name server first.
pub fn probe(raw: &str) -> Result<SocketAddr, String> {
    match raw.trim().parse::<SocketAddr>() {
        Ok(addr) if addr.port() != 0 && !addr.ip().is_unspecified() => Ok(addr),
        _ => Err(format!(
            "PROBE is {raw:?}: an address and a port, as 10.43.0.20:8080 or [fd00::20]:8080"
        )),
    }
}

/// `PROBE` whole: the sentinel's Service, and then, after commas, the
/// addresses of its pods, each an address and a port as [`probe`] takes
/// one. The pods are asked at their own addresses too, so that a pod whose
/// node does not yet route to the Service is not taken for held by that.
pub fn probes(raw: &str) -> Result<Vec<Place>, String> {
    raw.split(',')
        .enumerate()
        .map(|(n, one)| {
            probe(one).map(|addr| Place {
                addr,
                what: if n == 0 { SENTINEL } else { SENTINEL_POD },
            })
        })
        .collect()
}

/// Run the wait for a pod held to an allowlist at the probes the engine
/// named, and nowhere else: see the module's account of why those
/// addresses, and what their silence proves.
pub fn run_sentinel(secs: &str, raw_probe: &str) -> Result<String, String> {
    let bound = bound(secs)?;
    hold(&probes(raw_probe)?, bound, Held::Sentinel)
}

/// What the file `wait-cleared` reads holds once the engine has cleared the
/// pod, where the engine names no word of its own (`WORD`); and what the
/// engine begins each pod's own word with.
pub const CLEARED: &str = "cleared";

/// `dagron-ci-exec wait-cleared SECS FILE [WORD]`: wait for the engine's
/// word that what the gate before it saw is to be believed. The engine reads
/// the network sentinel again once the gate has let the pod through, and
/// only where it stood unchanged all through sets the pod's annotation to
/// `word` (its own for each pod, [`CLEARED`] where none is named), which the
/// kubelet writes to `FILE` (a downward API volume). Nothing of the task
/// runs until then; and where the word does not come within `SECS`, the
/// pod fails, its task unstarted. Any other value is not the word, and an
/// empty `word` (or one of blanks) is refused before anything is read: the
/// file reads empty until the annotation is set, so it would pass at once.
/// So is one with blanks around it: the file is read trimmed, so it could
/// never match, and the pod would only fail at `SECS`.
pub fn run_cleared(secs: &str, file: &str, word: &str) -> Result<String, String> {
    if word.trim().is_empty() {
        return Err(format!(
            "WORD is {word:?}: the engine's word for this pod, not empty (an empty file would \
             pass for it)"
        ));
    }
    if word.trim() != word {
        return Err(format!(
            "WORD is {word:?}: the engine's word for this pod, without blanks around it"
        ));
    }
    let bound = bound(secs)?;
    let began = Instant::now();
    wait_cleared(
        || std::fs::read_to_string(file),
        word,
        || began.elapsed(),
        std::thread::sleep,
        bound,
    )
    .map(|took| {
        format!(
            "the engine cleared this pod {:.1} s after its gate let it through: it read the \
             network sentinel to have stood unchanged while the gate asked it",
            took.as_secs_f64()
        )
    })
    .map_err(|last| {
        format!(
            "the engine did not clear this pod within {} s of its gate letting it through \
             ({file} last read: {last}). It clears a pod once it has read the network \
             sentinel to have stood unchanged while the gate asked it, and deletes one where \
             it did not",
            bound.as_secs()
        )
    })
}

/// The wait of [`run_cleared`], with the file, the clock and the pause given
/// as functions so that a test can be them. `Ok` is how long it took; `Err`
/// what the file last read as. An empty `word` is never matched: the wait
/// runs to `bound` and fails.
pub fn wait_cleared(
    mut read: impl FnMut() -> io::Result<String>,
    word: &str,
    mut elapsed: impl FnMut() -> Duration,
    mut pause: impl FnMut(Duration),
    bound: Duration,
) -> Result<Duration, String> {
    loop {
        let last = match read() {
            Ok(text) if !word.trim().is_empty() && text.trim() == word => return Ok(elapsed()),
            Ok(text) if text.trim().is_empty() => "empty".to_string(),
            Ok(text) => format!("{:?}", text.trim()),
            Err(e) => e.to_string(),
        };
        if elapsed() >= bound {
            return Err(last);
        }
        pause(PAUSE);
    }
}

/// `PORT` of `dagron-ci-exec sentinel PORT`: 1 to 65535.
pub fn sentinel_port(port: &str) -> Result<u16, String> {
    match port.trim().parse::<u16>() {
        Ok(port) if port > 0 => Ok(port),
        _ => Err(format!("PORT is {port:?}: a port, 1 to 65535")),
    }
}

/// The sentinel's listener on `port` (0: one the system picks), on every
/// address of the pod, IPv4 above all: the kubelet's readiness probe and an
/// IPv4 cluster reach it by that.
///
/// Whether a socket bound to `[::]` takes IPv4 too is the system's
/// `net.ipv6.bindv6only` unless the socket says, so it says: `IPV6_V6ONLY`
/// off, set before it is bound, and one socket takes both. Where the pod
/// has no IPv6 (the socket cannot be made, or will not take IPv4 too),
/// IPv4 alone, which the kubelet's probe and an IPv4 cluster use.
pub fn sentinel_listener(port: u16) -> Result<TcpListener, String> {
    let both = match dual_stack(port) {
        Ok(both) => return Ok(both),
        Err(e) => e,
    };
    eprintln!(
        "the sentinel could not listen on [::]:{port} for IPv6 and IPv4 ({both}); it listens on \
         IPv4 alone"
    );
    TcpListener::bind((Ipv4Addr::UNSPECIFIED, port)).map_err(|v4| {
        format!(
            "the sentinel could not listen on port {port}: on [::] for IPv6 and IPv4 ({both}), \
             nor on 0.0.0.0 for IPv4 ({v4})"
        )
    })
}

/// One listener on `[::]:port` that takes IPv4 as well, whatever the
/// system's default.
fn dual_stack(port: u16) -> io::Result<TcpListener> {
    use socket2::{Domain, Protocol, Socket, Type};
    let socket = Socket::new(Domain::IPV6, Type::STREAM, Some(Protocol::TCP))?;
    socket.set_only_v6(false)?;
    // As the standard library's own bind does on Unix: a port in TIME_WAIT
    // after a restart is not a port in use.
    #[cfg(unix)]
    socket.set_reuse_address(true)?;
    socket.bind(&SocketAddr::from((Ipv6Addr::UNSPECIFIED, port)).into())?;
    socket.listen(128)?;
    Ok(socket.into())
}

/// How long the sentinel waits after a connection could not be taken, before
/// it takes the next: one that fails for want of a descriptor fails again at
/// once, and would spin.
pub const ACCEPT_PAUSE: Duration = Duration::from_millis(50);

/// `dagron-ci-exec sentinel PORT`: what the gate of an allowlist asks. Take
/// each connection `listener` is given and close it, for as long as the
/// process runs: a connection made is all an answer is. One that fails as
/// it is taken is let go, and the next is taken after [`ACCEPT_PAUSE`].
pub fn serve(listener: &TcpListener) -> ! {
    loop {
        if listener.accept().is_err() {
            std::thread::sleep(ACCEPT_PAUSE);
        }
    }
}

/// Run the wait against the API server this container was given and the
/// name servers `resolv_conf` names, and say how it went. `Err` is what to
/// say as it fails.
pub fn run(
    secs: &str,
    host: Option<&str>,
    port: Option<&str>,
    resolv_conf: Option<&str>,
) -> Result<String, String> {
    let bound = bound(secs)?;
    hold(&places(host, port, resolv_conf)?, bound, Held::NoNetwork)
}

/// Run the wait for a pod held to an allowlist as an engine from before the
/// sentinel asks for it (`wait-allowlist SECS`): against the API server
/// this container was given, and nowhere else. See the module's account of
/// why that is kept, and [`run_sentinel`] for the wait an engine that names
/// a probe asks for.
pub fn run_allowlist(secs: &str, host: Option<&str>, port: Option<&str>) -> Result<String, String> {
    let bound = bound(secs)?;
    hold(&places(host, port, None)?, bound, Held::Allowlist)
}

/// Wait at `places` for as long as `bound`, and say how it went.
pub fn hold(places: &[Place], bound: Duration, held: Held) -> Result<String, String> {
    let began = Instant::now();
    // How many rounds something answered in, for what is said of a pod held
    // at its sentinel.
    let mut answered = 0u32;
    let mut silences = Silences::default();
    let waited = wait(
        || {
            let reply = ask_noting(places, &mut silences);
            if matches!(reply, Reply::Answered(_)) {
                answered += 1;
            }
            reply
        },
        || began.elapsed(),
        std::thread::sleep,
        bound,
    );
    let asked = || {
        places
            .iter()
            .map(|place| format!("{} ({})", place.addr, place.what))
            .collect::<Vec<_>>()
            .join(" or ")
    };
    match (held, waited) {
        (Held::NoNetwork, Ok(took)) => Ok(format!(
            "this pod's network is gone: nothing answered at {}, {UNANSWERED} times running \
             ({:.1} s after the wait began)",
            asked(),
            took.as_secs_f64()
        )),
        (Held::Allowlist, Ok(took)) => Ok(format!(
            "this pod is held: nothing answered at {}, {UNANSWERED} times running ({:.1} s \
             after the wait began). What its allowlist lets it reach was not asked",
            asked(),
            took.as_secs_f64()
        )),
        (Held::Sentinel, Ok(took)) => Ok(format!(
            "this pod is held: nothing answered at {}, {UNANSWERED} times running ({:.1} s \
             after the wait began). What its allowlist lets it reach was not asked. Of the \
             attempts that went unanswered, {} were refused and {} went unanswered otherwise \
             (timed out, no route, reset, or turned back by this pod's own rules). {}",
            asked(),
            took.as_secs_f64(),
            silences.refused,
            silences.otherwise,
            match answered {
                0 => "The sentinel never answered first: the pod was held from the first attempt"
                    .to_string(),
                1 => "The sentinel answered once first: the pod was taken hold of after it \
                      started"
                    .to_string(),
                n => format!(
                    "The sentinel answered {n} times first: the pod was taken hold of after it \
                     started"
                ),
            }
        )),
        (Held::NoNetwork, Err(Stopped::Answered { who, after })) => Err(format!(
            "this pod still has a network: {who}, answered {:.0} s after the wait began",
            after.as_secs_f64()
        )),
        (Held::Allowlist | Held::Sentinel, Err(Stopped::Answered { who, after })) => Err(format!(
            "this pod still reaches {who}, which answered {:.0} s after the wait began",
            after.as_secs_f64()
        )),
        (Held::NoNetwork, Err(Stopped::NotAsked(why))) => Err(format!(
            "whether this pod has a network could not be asked: {why}"
        )),
        (Held::Allowlist | Held::Sentinel, Err(Stopped::NotAsked(why))) => Err(format!(
            "whether this pod is held could not be asked: {why}"
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::net::TcpListener;

    /// A port of this test's that refuses every connection, for as long as
    /// what is returned with it is kept: bound and not listening, so nothing
    /// answers there, and no other test (they run at once) can be given it.
    /// A listener dropped to close its port frees it, and another test's
    /// listener may be given it before the refusal is asked for. That such
    /// a port refuses at once is Linux's and macOS's way, not Windows', so
    /// the tests that ask one are theirs alone.
    #[cfg(unix)]
    fn refusing() -> (socket2::Socket, SocketAddr) {
        let socket = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None)
            .expect("a socket");
        socket
            .bind(&SocketAddr::from((Ipv4Addr::LOCALHOST, 0)).into())
            .expect("a port of this test's");
        let addr = socket
            .local_addr()
            .ok()
            .and_then(|a| a.as_socket())
            .expect("its address");
        (socket, addr)
    }

    fn somewhere() -> Place {
        Place {
            addr: "10.43.0.1:443".parse().unwrap(),
            what: "the cluster's API server",
        }
    }

    /// A network that answers as `answers` says, round by round, and then
    /// goes on as its last entry; and a clock that moves a second for each
    /// round asked.
    fn waited(answers: &[bool], bound_secs: u64) -> (Result<Duration, Stopped>, u32) {
        let rounds = Cell::new(0u32);
        let pauses = Cell::new(0u32);
        let got = wait(
            || {
                let n = rounds.get() as usize;
                rounds.set(rounds.get() + 1);
                if *answers.get(n).or(answers.last()).unwrap() {
                    Reply::Answered(somewhere().to_string())
                } else {
                    Reply::Unanswered
                }
            },
            || Duration::from_secs(u64::from(rounds.get())),
            |pause| {
                assert_eq!(pause, PAUSE);
                pauses.set(pauses.get() + 1);
            },
            Duration::from_secs(bound_secs),
        );
        (got, rounds.get())
    }

    /// A pod whose network is gone from the first is let go after the
    /// rounds it takes to be sure, and no more.
    #[test]
    fn a_network_that_is_gone_is_seen_gone_after_three_rounds() {
        let (got, rounds) = waited(&[false], 30);
        assert_eq!(rounds, UNANSWERED);
        assert_eq!(got, Ok(Duration::from_secs(3)));
    }

    /// One that still answers for a while is waited for: what a CNI that
    /// takes a pod's network a moment after it starts looks like.
    #[test]
    fn a_network_taken_late_is_waited_for() {
        let (got, rounds) = waited(&[true, true, true, true, false], 30);
        assert_eq!(rounds, 4 + UNANSWERED);
        assert_eq!(got, Ok(Duration::from_secs(7)));
    }

    /// An answer in the middle of a run of none starts the count again: a
    /// lost packet on a working path is not a path that is gone.
    #[test]
    fn an_answer_starts_the_count_again() {
        let (got, rounds) = waited(&[false, false, true, false, false, true, false], 30);
        assert_eq!(rounds, 6 + UNANSWERED);
        assert!(got.is_ok());
    }

    /// One that answers to the end of the bound fails, and says who last
    /// answered and when. It is asked once past the bound, not cut off
    /// before it.
    #[test]
    fn a_network_that_stays_fails_once_the_bound_has_passed() {
        let (got, rounds) = waited(&[true], 5);
        assert_eq!(rounds, 5);
        assert_eq!(
            got,
            Err(Stopped::Answered {
                who: somewhere().to_string(),
                after: Duration::from_secs(5)
            })
        );
    }

    /// A run of none that began before the bound is let finish: the network
    /// went in time.
    #[test]
    fn a_network_that_goes_as_the_bound_passes_is_gone() {
        let (got, _) = waited(&[true, true, true, true, false], 5);
        assert!(got.is_ok(), "{got:?}");
    }

    /// A round that could not be asked ends the wait at once, as itself: it
    /// is not silence, and is not counted towards any.
    #[test]
    fn a_round_that_could_not_be_asked_ends_the_wait() {
        let rounds = Cell::new(0);
        let got = wait(
            || {
                rounds.set(rounds.get() + 1);
                match rounds.get() {
                    1 | 2 => Reply::Unanswered,
                    _ => Reply::NotAsked("no descriptor".into()),
                }
            },
            || Duration::ZERO,
            |_| {},
            Duration::from_secs(30),
        );
        assert_eq!(got, Err(Stopped::NotAsked("no descriptor".into())));
        assert_eq!(rounds.get(), 3);
    }

    /// A connection is an answer. What a path says when it will not carry
    /// one is none. Anything else is the attempt's own failure, and is not
    /// taken for a path that is gone.
    #[test]
    fn a_connection_is_an_answer_a_path_s_refusal_is_none_and_the_rest_is_neither() {
        use io::ErrorKind::*;
        let place = somewhere();
        for none in [
            ConnectionRefused,
            ConnectionReset,
            ConnectionAborted,
            TimedOut,
            HostUnreachable,
            NetworkUnreachable,
            NetworkDown,
            PermissionDenied,
        ] {
            assert_eq!(
                reply(&Err(io::Error::from(none)), &place),
                Reply::Unanswered,
                "{none:?}"
            );
        }
        for own in [
            io::Error::other("Too many open files"),
            io::Error::from(OutOfMemory),
            // No port left to connect from: this pod's, and not the path's.
            io::Error::from(AddrNotAvailable),
            io::Error::from(InvalidInput),
            io::Error::from(Unsupported),
        ] {
            let said = format!("{place}: {own}");
            assert_eq!(reply(&Err(own), &place), Reply::NotAsked(said));
        }

        // And against real ports: one that is open, and one that is not.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let open = Place {
            addr: listener.local_addr().unwrap(),
            what: "a port of this test's",
        };
        assert_eq!(
            ask(std::slice::from_ref(&open)),
            Reply::Answered(open.to_string())
        );
        #[cfg(unix)]
        {
            let (_held, shut) = refusing();
            let shut = Place {
                addr: shut,
                what: "a port of this test's",
            };
            assert_eq!(ask(&[shut]), Reply::Unanswered);
        }
    }

    /// Asked together, an answer at any address is an answer, whatever the
    /// others said; with none, an attempt that could not be made is said
    /// before silence is.
    #[test]
    fn an_answer_anywhere_is_an_answer() {
        let answered = || Reply::Answered("there".into());
        let not_asked = || Reply::NotAsked("why".into());
        assert_eq!(all_of(vec![]), Reply::Unanswered);
        assert_eq!(
            all_of(vec![Reply::Unanswered, Reply::Unanswered]),
            Reply::Unanswered
        );
        assert_eq!(all_of(vec![Reply::Unanswered, answered()]), answered());
        assert_eq!(all_of(vec![not_asked(), answered()]), answered());
        assert_eq!(all_of(vec![Reply::Unanswered, not_asked()]), not_asked());
        assert_eq!(
            all_of(vec![not_asked(), Reply::NotAsked("another".into())]),
            not_asked(),
            "the first of them"
        );

        // One closed port and one open one: the open one answers for both.
        #[cfg(unix)]
        {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let open = listener.local_addr().unwrap();
            let (_held, shut) = refusing();
            let (_held_too, shut_too) = refusing();
            let place = |addr, what| Place { addr, what };
            let both = [
                place(shut, "the cluster's API server"),
                place(open, "its name server"),
            ];
            assert_eq!(
                ask(&both),
                Reply::Answered(format!("{open}, its name server"))
            );
            let neither = [
                place(shut, "the cluster's API server"),
                place(shut_too, "its name server"),
            ];
            assert_eq!(ask(&neither), Reply::Unanswered);
        }
    }

    #[test]
    fn the_api_server_is_where_a_pod_s_environment_says() {
        assert_eq!(
            api_server(Some("10.43.0.1"), Some("443")),
            Ok("10.43.0.1:443".parse().unwrap())
        );
        assert_eq!(
            api_server(Some("fd00::1"), Some("6443")),
            Ok("[fd00::1]:6443".parse().unwrap())
        );
        assert!(api_server(None, Some("443"))
            .unwrap_err()
            .contains("not a pod's container"));
        assert!(api_server(Some("10.43.0.1"), None)
            .unwrap_err()
            .contains("not a pod's container"));
        assert!(api_server(Some("kubernetes"), Some("443"))
            .unwrap_err()
            .contains("no address"));
        assert!(api_server(Some("10.43.0.1"), Some("https"))
            .unwrap_err()
            .contains("no port"));
    }

    /// A pod's name servers are read from its resolv.conf: each address
    /// named, of either family, and none of the rest of the file. One on the
    /// pod's own loopback is the pod, and is not asked.
    #[test]
    fn the_name_servers_are_the_ones_resolv_conf_names() {
        let conf = "search default.svc.cluster.local svc.cluster.local cluster.local\n\
                    nameserver 10.43.0.10\n\
                    # nameserver 192.0.2.1\n\
                    nameserver\tfd00::a\n\
                    nameserver fe80::1%eth0\n\
                    nameserver 127.0.0.53\n\
                    nameserver ::1\n\
                    nameserver not-an-address\n\
                    nameserver\n\
                    options ndots:5\n";
        let named: Vec<String> = name_servers(conf).iter().map(|a| a.to_string()).collect();
        assert_eq!(named, ["10.43.0.10:53", "[fd00::a]:53", "[fe80::1]:53"]);
        assert!(name_servers("").is_empty());
    }

    /// A pod with no resolv.conf has no name server to ask. One whose file is
    /// there and cannot be read is not taken for that: the wait fails.
    #[test]
    fn a_resolv_conf_that_cannot_be_read_is_not_a_pod_with_no_name_server() {
        assert_eq!(
            resolv_conf(Ok("nameserver 10.43.0.10\n".into())),
            Ok(Some("nameserver 10.43.0.10\n".into()))
        );
        assert_eq!(
            resolv_conf(Err(io::Error::from(io::ErrorKind::NotFound))),
            Ok(None)
        );
        for kind in [io::ErrorKind::PermissionDenied, io::ErrorKind::InvalidData] {
            let why = resolv_conf(Err(io::Error::from(kind))).unwrap_err();
            assert!(
                why.contains("could not be asked") && why.contains("/etc/resolv.conf"),
                "{kind:?}: {why}"
            );
        }
    }

    #[test]
    fn the_bound_is_a_whole_number_of_seconds() {
        assert_eq!(bound(" 30 "), Ok(Duration::from_secs(30)));
        for wrong in ["", "0", "-1", "1.5", "soon"] {
            assert!(bound(wrong).is_err(), "{wrong:?}");
        }
    }

    /// The whole of it, outside a pod: it says so, and waits for nothing.
    #[test]
    fn outside_a_pod_it_says_so() {
        let err = run("30", None, None, None).unwrap_err();
        assert!(err.contains("not a pod's container"), "{err}");
        assert!(run("0", Some("10.43.0.1"), Some("443"), None)
            .unwrap_err()
            .contains("SECS"));
    }

    /// And against real ports. An open API server is waited out, and so is
    /// an open name server beside an API server that does not answer: the
    /// pod has a network either way. With neither answering it is gone, and
    /// what is said names every address that was asked.
    #[test]
    #[cfg(unix)]
    fn against_real_ports_an_open_one_is_waited_out_and_closed_ones_are_gone() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (host, port) = (addr.ip().to_string(), addr.port().to_string());
        let err = run("1", Some(&host), Some(&port), None).unwrap_err();
        assert!(
            err.contains("still has a network")
                && err.contains(&format!("{addr}, the cluster's API server")),
            "{err}"
        );
        let (_held, gone) = refusing();
        let said = run("30", Some(&host), Some(&gone.port().to_string()), None).unwrap();
        assert!(
            said.contains("network is gone")
                && said.contains(&format!("{gone} (the cluster's API server)")),
            "{said}"
        );

        // A name server is asked on port 53, which a test cannot open. So
        // the wait is given places directly, as `run` makes them.
        let (_api, api) = refusing();
        let dns = TcpListener::bind("127.0.0.1:0").unwrap();
        let place = |addr, what| Place { addr, what };
        let places = [
            place(api, "the cluster's API server"),
            place(dns.local_addr().unwrap(), "its name server"),
        ];
        let err = hold(&places, Duration::from_secs(1), Held::NoNetwork).unwrap_err();
        assert!(
            err.contains("still has a network")
                && err.contains(&format!("{}, its name server", places[1].addr)),
            "an API server that is silent beside a name server that answers: {err}"
        );
        let (_dns, dns) = refusing();
        let places = [
            place(api, "the cluster's API server"),
            place(dns, "its name server"),
        ];
        let said = hold(&places, Duration::from_secs(30), Held::NoNetwork).unwrap();
        assert!(
            said.contains(&format!(
                "{} (the cluster's API server) or {} (its name server)",
                places[0].addr, places[1].addr
            )),
            "{said}"
        );
    }

    /// The wait for a pod held to an allowlist asks its API server and
    /// nowhere else, and says what it saw in its own words: an API server
    /// that still answers is what such a pod "still reaches", and one that
    /// does not leaves it "held", with what its allowlist allows not asked.
    #[test]
    #[cfg(unix)]
    fn a_pod_held_to_an_allowlist_is_asked_at_its_api_server_alone() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (host, port) = (addr.ip().to_string(), addr.port().to_string());
        let err = run_allowlist("1", Some(&host), Some(&port)).unwrap_err();
        assert!(
            err.contains(&format!(
                "this pod still reaches {addr}, the cluster's API server"
            )) && !err.contains("still has a network"),
            "{err}"
        );
        let (_held, gone) = refusing();
        let said = run_allowlist("30", Some(&host), Some(&gone.port().to_string())).unwrap();
        assert!(
            said.contains(&format!(
                "this pod is held: nothing answered at {gone} (the cluster's API server)"
            )) && said.contains("What its allowlist lets it reach was not asked")
                && !said.contains("name server"),
            "{said}"
        );
        assert!(run_allowlist("30", None, None)
            .unwrap_err()
            .contains("not a pod's container"));
        assert!(run_allowlist("soon", Some(&host), Some(&port))
            .unwrap_err()
            .contains("SECS"));
    }

    /// A pod held to an allowlist is asked at the probe its engine named,
    /// and nowhere else: not its API server, which its list may allow. A
    /// sentinel that answers to the end is a pod its list does not hold;
    /// one that stops answering is a held pod, and what is said names the
    /// sentinel and whether it answered first.
    #[test]
    #[cfg(unix)]
    fn a_pod_held_to_an_allowlist_is_asked_at_the_sentinel_its_engine_named() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        // Answering until the wait below has ended, however long that
        // takes, and then gone: no race between two clocks.
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stopping = std::sync::Arc::clone(&stop);
        let serving = std::thread::spawn(move || {
            listener.set_nonblocking(true).unwrap();
            while !stopping.load(std::sync::atomic::Ordering::SeqCst) {
                match listener.accept() {
                    Ok(_) => {}
                    Err(_) => std::thread::sleep(Duration::from_millis(10)),
                }
            }
        });
        let err = run_sentinel("1", &addr.to_string()).unwrap_err();
        stop.store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(
            err.contains(&format!("this pod still reaches {addr}, {SENTINEL}")),
            "{err}"
        );
        serving.join().unwrap();
        // And one that does not answer: a port held, and listened on by
        // nothing.
        let (_held, addr) = refusing();
        let said = run_sentinel("30", &addr.to_string()).unwrap();
        assert!(
            said.contains(&format!(
                "this pod is held: nothing answered at {addr} ({SENTINEL})"
            )) && said.ends_with(
                "The sentinel never answered first: the pod was held from the first attempt"
            ) && said.contains("What its allowlist lets it reach was not asked")
                // One address asked, refused (a closed port on loopback
                // refuses) each of the rounds it takes to be sure.
                && said.contains(&format!(
                    "{UNANSWERED} were refused and 0 went unanswered otherwise"
                ))
                && !said.contains("API server"),
            "{said}"
        );
        // The Service and its pods, all asked: one that answers is enough
        // to keep the pod back.
        let pod = TcpListener::bind("127.0.0.1:0").unwrap();
        let both = format!("{addr},{}", pod.local_addr().unwrap());
        let err = run_sentinel("1", &both).unwrap_err();
        assert!(
            err.contains(&format!(
                "this pod still reaches {}, {SENTINEL_POD}",
                pod.local_addr().unwrap()
            )),
            "{err}"
        );
        drop(pod);
        assert!(run_sentinel("soon", &addr.to_string())
            .unwrap_err()
            .contains("SECS"));
        assert!(run_sentinel("30", "sentinel:8080")
            .unwrap_err()
            .contains("PROBE"));
    }

    /// One that answered for a while and then stopped is held, and says it
    /// answered first: a cluster that takes hold of a pod a moment after it
    /// starts, which is what the gate is for.
    #[test]
    #[cfg(unix)]
    fn a_sentinel_that_answered_first_is_said_to_have() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let place = Place {
            addr,
            what: SENTINEL,
        };
        let serving = std::thread::spawn(move || {
            // Answer the first two rounds' attempts, then stop listening,
            // and hold the port, bound and listened on by nothing, so that
            // no other test is given it while the wait goes on.
            for _ in 0..2 {
                drop(listener.accept());
            }
            drop(listener);
            let held = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None)
                .expect("a socket");
            // As the listener's own bind did: the port's closed connections
            // in TIME_WAIT do not keep it from being taken again.
            held.set_reuse_address(true).expect("SO_REUSEADDR");
            held.bind(&addr.into()).expect("the port, held");
            held
        });
        let said = hold(&[place], Duration::from_secs(30), Held::Sentinel).unwrap();
        // The port is held until here.
        drop(serving.join().unwrap());
        // At least the two it took: a third attempt can land in the backlog
        // before the listener is closed, and is an answer too.
        let times = said
            .split("The sentinel answered ")
            .nth(1)
            .and_then(|rest| rest.split(' ').next())
            .and_then(|n| n.parse::<u32>().ok());
        assert!(
            times.is_some_and(|n| n >= 2)
                && said.ends_with("times first: the pod was taken hold of after it started"),
            "{said}"
        );
    }

    /// The probe is an address and a port: no name, no port 0, and no
    /// address that is every address.
    #[test]
    fn the_probe_is_an_address_and_a_port() {
        assert_eq!(
            probe(" 10.43.0.20:8080 "),
            Ok("10.43.0.20:8080".parse().unwrap())
        );
        assert_eq!(
            probe("[fd00::20]:8080"),
            Ok("[fd00::20]:8080".parse().unwrap())
        );
        for wrong in [
            "",
            "10.43.0.20",
            "10.43.0.20:0",
            "0.0.0.0:8080",
            "[::]:8080",
            "dagron-task-network-sentinel:8080",
            "fd00::20:8080",
        ] {
            assert!(probe(wrong).unwrap_err().contains("PROBE"), "{wrong:?}");
        }
    }

    /// The sentinel takes every connection, one after another, on a port
    /// from 1 to 65535.
    #[test]
    fn the_sentinel_takes_every_connection() {
        assert_eq!(sentinel_port("8080"), Ok(8080));
        for wrong in ["", "0", "65536", "http"] {
            assert!(
                sentinel_port(wrong).unwrap_err().contains("PORT"),
                "{wrong:?}"
            );
        }
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let place = Place {
            addr: listener.local_addr().unwrap(),
            what: SENTINEL,
        };
        std::thread::spawn(move || serve(&listener));
        for _ in 0..5 {
            assert_eq!(
                ask(std::slice::from_ref(&place)),
                Reply::Answered(place.to_string())
            );
        }
    }

    /// The sentinel's own listener answers on IPv4 whatever the system's
    /// bindv6only says: the kubelet's readiness probe asks by it. And on
    /// IPv6 where this machine has it, with the same one socket.
    #[test]
    fn the_sentinel_listens_on_ipv4_and_on_ipv6_where_there_is_one() {
        let listener = sentinel_listener(0).expect("a port of this test's");
        let port = listener.local_addr().unwrap().port();
        let v6 = listener.local_addr().unwrap().is_ipv6();
        std::thread::spawn(move || serve(&listener));
        let v4 = Place {
            addr: SocketAddr::from((Ipv4Addr::LOCALHOST, port)),
            what: SENTINEL,
        };
        for _ in 0..3 {
            assert_eq!(
                ask(std::slice::from_ref(&v4)),
                Reply::Answered(v4.to_string())
            );
        }
        if v6 && TcpListener::bind((Ipv6Addr::LOCALHOST, 0)).is_ok() {
            let v6 = Place {
                addr: SocketAddr::from((Ipv6Addr::LOCALHOST, port)),
                what: SENTINEL,
            };
            assert_eq!(
                ask(std::slice::from_ref(&v6)),
                Reply::Answered(v6.to_string())
            );
        }
    }

    /// PROBE is the Service, then each pod's address, after commas.
    #[test]
    fn probe_is_the_service_and_then_its_pods() {
        let got = probes("10.43.0.20:8080,10.42.0.7:8080,[fd00:42::7]:8080").unwrap();
        assert_eq!(
            got.iter().map(Place::to_string).collect::<Vec<_>>(),
            [
                format!("10.43.0.20:8080, {SENTINEL}"),
                format!("10.42.0.7:8080, {SENTINEL_POD}"),
                format!("[fd00:42::7]:8080, {SENTINEL_POD}"),
            ]
        );
        assert_eq!(probes("10.43.0.20:8080").unwrap().len(), 1);
        for wrong in ["", "10.43.0.20:8080,", "10.43.0.20:8080,pod:8080"] {
            assert!(probes(wrong).unwrap_err().contains("PROBE"), "{wrong:?}");
        }
    }

    /// `wait-cleared` waits for the engine's word in its file, and no
    /// longer than its bound: an empty file, one that says something else
    /// (`cleared` where the word is the pod's own, another pod's), or none,
    /// is no word.
    #[test]
    fn a_pod_waits_for_the_engine_to_clear_it() {
        let word = "cleared-0123456789abcdef";
        let rounds = Cell::new(0u32);
        let got = wait_cleared(
            || {
                rounds.set(rounds.get() + 1);
                Ok(match rounds.get() {
                    1 => String::new(),
                    2 => "refused".into(),
                    3 => CLEARED.into(),
                    4 => "cleared-fedcba9876543210".into(),
                    _ => format!("{word}\n"),
                })
            },
            word,
            || Duration::from_secs(u64::from(rounds.get())),
            |_| {},
            Duration::from_secs(30),
        );
        assert_eq!(got, Ok(Duration::from_secs(5)));
        let rounds = Cell::new(0u32);
        let got = wait_cleared(
            || {
                rounds.set(rounds.get() + 1);
                Ok(String::new())
            },
            word,
            || Duration::from_secs(u64::from(rounds.get())),
            |_| {},
            Duration::from_secs(5),
        );
        assert_eq!(got, Err("empty".into()));
        assert_eq!(rounds.get(), 5);
        let got = wait_cleared(
            || Err(io::Error::from(io::ErrorKind::NotFound)),
            word,
            || Duration::from_secs(9),
            |_| {},
            Duration::from_secs(5),
        );
        assert!(got.is_err());

        // And the whole of it, against a file.
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("cleared");
        std::fs::write(&file, "").unwrap();
        let err = run_cleared("1", file.to_str().unwrap(), word).unwrap_err();
        assert!(
            err.contains("did not clear this pod within 1 s") && err.contains("last read: empty"),
            "{err}"
        );
        // Another word than the pod's is not it: the mock clock above shows
        // that, without a second real wait here.
        std::fs::write(&file, CLEARED).unwrap();
        let said = run_cleared("1", file.to_str().unwrap(), CLEARED).unwrap();
        assert!(said.contains("the engine cleared this pod"), "{said}");
        std::fs::write(&file, word).unwrap();
        assert!(run_cleared("1", file.to_str().unwrap(), word).is_ok());
        assert!(run_cleared("0", "x", word).unwrap_err().contains("SECS"));
    }

    /// An empty word, one of blanks, or one with blanks around it is refused
    /// before the file is read, and the wait never takes an empty file for
    /// it: the file reads empty until the annotation is set.
    #[test]
    fn an_empty_word_clears_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("cleared");
        std::fs::write(&file, "").unwrap();
        for word in ["", " ", "\t\n", " cleared-x", "cleared-x\n"] {
            let err = run_cleared("5", file.to_str().unwrap(), word).unwrap_err();
            assert!(err.starts_with("WORD is"), "{word:?}: {err}");
        }
        // Refused before SECS is even looked at.
        let err = run_cleared("0", "x", "").unwrap_err();
        assert!(err.starts_with("WORD is"), "{err}");
        let rounds = std::cell::Cell::new(0u32);
        let got = wait_cleared(
            || {
                rounds.set(rounds.get() + 1);
                Ok("\n".to_string())
            },
            "",
            || Duration::from_secs(u64::from(rounds.get())),
            |_| {},
            Duration::from_secs(3),
        );
        assert_eq!(got, Err("empty".into()));
    }

    /// A pod is asked at its API server and at each name server its
    /// resolv.conf names, on the port a name server answers by TCP.
    #[test]
    fn a_pod_is_asked_at_its_api_server_and_its_name_servers() {
        let asked = |conf: Option<&str>| -> Vec<String> {
            places(Some("10.43.0.1"), Some("443"), conf)
                .unwrap()
                .iter()
                .map(Place::to_string)
                .collect()
        };
        assert_eq!(asked(None), ["10.43.0.1:443, the cluster's API server"]);
        assert_eq!(
            asked(Some("nameserver 10.43.0.10\nnameserver 127.0.0.1\n")),
            [
                "10.43.0.1:443, the cluster's API server",
                "10.43.0.10:53, its name server"
            ]
        );
        assert!(places(None, None, Some("nameserver 10.43.0.10\n")).is_err());
    }
}
