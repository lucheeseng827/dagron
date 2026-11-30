//! Centralized, tunable logging/observability bootstrap for dagron.
//!
//! This is the **single source of truth** for how every internal dagron process
//! turns `tracing` events into output: the workflow controller / reconcile loop
//! and its worker pool (`dagron`) and the management API (`dagron-api`) all call
//! [`init`], and the workflow steps (`dagron-step-*`) call [`init_step`]. Configuring
//! verbosity and format in one place keeps logs consistent — important down the
//! line when shipping them to a central aggregator (Loki,
//! CloudWatch, Datadog, …) that needs them machine-parseable and per-service
//! attributable.
//!
//! Configuration is entirely environment-driven so it can be tuned per-deployment
//! without a rebuild:
//!
//! | Env var            | Values                                              | Default | Purpose |
//! |--------------------|-----------------------------------------------------|---------|---------|
//! | `RUST_LOG`         | full [`EnvFilter`] directive                         | —       | Precise per-target verbosity, e.g. `info,dagron::worker=debug,sqlx=warn`. Wins over `LOG_LEVEL`. |
//! | `LOG_LEVEL`        | `trace`/`debug`/`info`/`warn`/`error`               | `info`  | Simple global verbosity knob when you don't need per-target control. A step's default is `warn` ([`init_step`]). |
//! | `LOG_FORMAT`       | `full`/`compact`/`pretty`/`json`                     | `full`  | `json` for centralized log ingestion; `pretty` for local dev readability. |
//! | `LOG_TARGET`       | `1`/`0`                                              | `1`     | Include the emitting module path on each line. |
//! | `LOG_THREAD_IDS`   | `1`/`0`                                              | `0`     | Include the OS thread id (useful when debugging the worker pool). |
//! | `LOG_THREAD_NAMES` | `1`/`0`                                              | `0`     | Include the thread name. |
//! | `LOG_LINE`         | `1`/`0`                                              | `0`     | Include source file + line number. |
//! | `LOG_SPAN_EVENTS`  | `none`/`new`/`enter`/`exit`/`close`/`active`/`full` | `none`  | Emit span lifecycle events (e.g. `close` to time spans). |
//! | `LOG_ANSI`         | `1`/`0`                                              | auto    | Force ANSI colors on/off. Unset, lines are coloured only when the stream they go to (stdout; a step's stderr) is a terminal and `NO_COLOR` is not set. Never for `json`. |
//! | `NO_COLOR`         | any value but empty                                 | —       | No colour, as <https://no-color.org> has it: set and not empty. `LOG_ANSI` wins over it. |
//!
//! Verbosity precedence: `RUST_LOG` (if set and parseable) → `LOG_LEVEL` → `info`
//! (`warn` for a step).
//!
//! ## A step's logs
//!
//! A workflow step is a binary the engine runs as a task, and its stdout is
//! the task's output: what `{{ tasks.X.output }}`, `when:` and `repeat.until`
//! read. [`init_step`] writes its lines to stderr instead, and by default only
//! warnings and errors: the local executor keeps a successful task's stderr
//! out of its output, but the Docker and Kubernetes executors keep it in, so a
//! step that logged its progress at `info` would put those lines beside its
//! value there, as a warning still does. `LOG_LEVEL=info` has the progress
//! back, where nothing reads the output; `LOG_LEVEL=error` keeps a warning out
//! of a value that a `when:` reads on those executors. A `RUST_LOG` or
//! `LOG_LEVEL` that cannot be read is passed over by both; a step says so on
//! stderr only where that is a terminal, and otherwise at `info`, where a
//! level it can read asks for that.
//!
//! ## What release a binary is
//!
//! [`VERSION`] is the release a binary was built for, and
//! [`version_requested`] answers `--version` with it: every dagron binary
//! calls it first, before it reads a setting or starts anything.
//!
//! ## Reading logs back
//!
//! Everything above is the **emit** side. The [`logfilter`] module (feature
//! `logfilter`) is the **read** side: the filter grammar applied when a human
//! opens a workflow's stored task output. It is the single parser for that
//! grammar, and feature-gated so the engine binary — which only ever writes
//! logs — doesn't link a regex engine.

#[cfg(feature = "logfilter")]
pub mod logfilter;
#[cfg(feature = "otel")]
pub mod otlp_metrics;

use std::ffi::OsStr;
use std::io::IsTerminal;

use tracing_subscriber::fmt::format::FmtSpan;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Layer};

/// The release this binary was built for: `APP_VERSION` as it was set when the
/// binary was compiled, which a release's build sets (each image's build
/// argument, each published binary's environment). Any other build is `dev`.
///
/// Not the crate's version. The crates of a release are not numbered with it,
/// and the open and the commercial releases are numbered apart, so a number
/// read from a manifest would be the same for every release and right for
/// none.
pub const VERSION: &str = match option_env!("APP_VERSION") {
    Some(version) if !version.is_empty() => version,
    _ => "dev",
};

/// What `--version` prints for `binary`: its name and [`VERSION`], on one
/// line. The name is the build's own, not the one it was run by: an image may
/// install a binary under another name.
pub fn version_line(binary: &str) -> String {
    format!("{binary} {VERSION}")
}

/// Whether a process's arguments (without its own name) ask for its version
/// and for nothing else: `--version` or `-V`, alone.
pub fn asks_version<I, S>(args: I) -> bool
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    let mut args = args.into_iter();
    let first = args.next();
    let asked = first
        .as_ref()
        .is_some_and(|arg| arg.as_ref() == "--version" || arg.as_ref() == "-V");
    asked && args.next().is_none()
}

/// Answer `--version`: print [`version_line`] and return `true`, where that
/// is what this process was asked. The caller then returns, having started
/// nothing. Call it first in `main`, before [`init`]: logging writes a line
/// of its own to the same stream (or before [`init_step`], all the same).
pub fn version_requested(binary: &str) -> bool {
    if !asks_version(std::env::args_os().skip(1)) {
        return false;
    }
    println!("{}", version_line(binary));
    true
}

/// Whether log lines carry ANSI colour. `LOG_ANSI` decides where it is set.
/// Otherwise colour is for a person at a terminal: on when the stream the
/// lines go to is one and `NO_COLOR` is not set, and off into a file, a pipe or a container's log,
/// where the escape codes are noise to whatever reads them.
fn ansi(log_ansi: Option<bool>, no_color: bool, terminal: bool) -> bool {
    log_ansi.unwrap_or(terminal && !no_color)
}

/// Where a process's log lines go, and how many of them unless it is told.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Output {
    /// A service's or a command's: stdout, from `info`.
    Process,
    /// A workflow step's, whose stdout is its task's output: stderr, from
    /// `warn`.
    Step,
}

impl Output {
    /// The verbosity when neither `RUST_LOG` nor `LOG_LEVEL` is set.
    fn default_level(self) -> &'static str {
        match self {
            Output::Process => "info",
            Output::Step => "warn",
        }
    }

    fn writer(self) -> tracing_subscriber::fmt::writer::BoxMakeWriter {
        use tracing_subscriber::fmt::writer::BoxMakeWriter;
        match self {
            Output::Process => BoxMakeWriter::new(std::io::stdout),
            Output::Step => BoxMakeWriter::new(std::io::stderr),
        }
    }

    fn is_terminal(self) -> bool {
        match self {
            Output::Process => std::io::stdout().is_terminal(),
            Output::Step => std::io::stderr().is_terminal(),
        }
    }
}

/// Read a boolean-ish env var (`1`/`true`/`yes`/`on` → true, anything else →
/// false), falling back to `default` when unset.
fn env_bool(key: &str, default: bool) -> bool {
    match std::env::var(key) {
        Ok(v) => matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        ),
        Err(_) => default,
    }
}

/// A verbosity setting that cannot be read: `RUST_LOG` or `LOG_LEVEL`, as it
/// was set, and why. It is passed over for the next setting, or the default.
#[derive(Debug, Clone, PartialEq, Eq)]
struct BadSetting {
    /// `RUST_LOG` or `LOG_LEVEL`.
    var: &'static str,
    /// What it was set to.
    value: String,
    /// Why it cannot be read.
    why: String,
}

impl std::fmt::Display for BadSetting {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "invalid {} ({:?}): {}", self.var, self.value, self.why)
    }
}

/// `RUST_LOG` (full `target=level` syntax), where it is set. Set but empty, as
/// a compose file's `${RUST_LOG:-}` sets it, is unset: EnvFilter would read it
/// as no directive at all, and let no line through.
fn rust_log() -> Option<Result<EnvFilter, BadSetting>> {
    let raw = std::env::var("RUST_LOG").ok().filter(|r| !r.trim().is_empty())?;
    Some(EnvFilter::try_new(&raw).map_err(|e| BadSetting {
        var: "RUST_LOG",
        value: raw.clone(),
        why: e.to_string(),
    }))
}

/// `LOG_LEVEL`, or `default` (`info`, or a step's `warn`) where it is not set.
fn log_level(default: &str) -> Result<EnvFilter, BadSetting> {
    // Set but empty, as a compose file's `${LOG_LEVEL:-}` sets it, is unset.
    let Some(level) = std::env::var("LOG_LEVEL").ok().filter(|l| !l.trim().is_empty()) else {
        return Ok(EnvFilter::new(default));
    };
    // One word is a level or nothing. EnvFilter reads a word that is no level
    // (`WARNING`, `verbose`) as a target's name, and lets that target's lines
    // through alone, which is none of them: every line, errors too, would be
    // lost and nothing would say why. A directive (`info,sqlx=warn`) is
    // EnvFilter's to read.
    let word = !level.contains(['=', ',', '[']);
    let why = match level.trim().parse::<tracing_subscriber::filter::LevelFilter>() {
        Err(_) if word => "not a level: trace, debug, info, warn, error or off".to_string(),
        _ => match EnvFilter::try_new(level.trim()) {
            Ok(filter) => return Ok(filter),
            Err(e) => e.to_string(),
        },
    };
    Err(BadSetting { var: "LOG_LEVEL", value: level, why })
}

/// The verbosity filter. `RUST_LOG` wins; else `LOG_LEVEL`; else `default`.
/// A setting that cannot be read is passed over, rather than silently
/// swallowing all logs or stopping the process over its logs, and returned
/// for the caller to say.
fn build_filter(default: &str) -> (EnvFilter, Vec<BadSetting>) {
    let mut bad = Vec::new();
    if let Some(rust_log) = rust_log() {
        match rust_log {
            Ok(filter) => return (filter, bad),
            Err(b) => bad.push(b),
        }
    }
    match log_level(default) {
        Ok(filter) => (filter, bad),
        Err(b) => {
            bad.push(b);
            (EnvFilter::new(default), bad)
        }
    }
}

/// Translate `LOG_SPAN_EVENTS` into the corresponding [`FmtSpan`] mask.
fn span_events() -> FmtSpan {
    match std::env::var("LOG_SPAN_EVENTS")
        .unwrap_or_default()
        .to_ascii_lowercase()
        .as_str()
    {
        "new" => FmtSpan::NEW,
        "enter" => FmtSpan::ENTER,
        "exit" => FmtSpan::EXIT,
        "close" => FmtSpan::CLOSE,
        "active" => FmtSpan::ACTIVE,
        "full" => FmtSpan::FULL,
        _ => FmtSpan::NONE,
    }
}

/// Build the fmt output as a boxed [`Layer`] so it can be composed in a
/// `registry()` alongside other layers (the OTLP layer, when `otel` is on). The
/// format-specific transforms (`.json()`/`.pretty()`/`.compact()`) each return a
/// distinct type, so each arm boxes its own. Behavior matches the previous
/// `fmt()`-builder path exactly; the verbosity [`EnvFilter`] is applied once at
/// the registry level so every layer (fmt and OTLP) honors `RUST_LOG`/`LOG_LEVEL`.
/// The lines go where `output` says.
fn fmt_layer<S>(output: Output) -> Box<dyn Layer<S> + Send + Sync>
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a> + Send + Sync,
{
    let format = std::env::var("LOG_FORMAT")
        .unwrap_or_else(|_| "full".to_string())
        .to_ascii_lowercase();
    let json = format == "json";

    let base = tracing_subscriber::fmt::layer()
        .with_writer(output.writer())
        .with_target(env_bool("LOG_TARGET", true))
        .with_thread_ids(env_bool("LOG_THREAD_IDS", false))
        .with_thread_names(env_bool("LOG_THREAD_NAMES", false))
        .with_line_number(env_bool("LOG_LINE", false))
        .with_span_events(span_events())
        // JSON output never carries ANSI escapes. Otherwise LOG_ANSI decides,
        // and unset, a terminal does: the one the lines are written to. The
        // fmt layer does not look for one itself, and an explicit `with_ansi`
        // overrides its reading of NO_COLOR, so both are read here.
        .with_ansi(
            !json
                && ansi(
                    std::env::var_os("LOG_ANSI").map(|_| env_bool("LOG_ANSI", true)),
                    std::env::var_os("NO_COLOR").is_some_and(|v| !v.is_empty()),
                    output.is_terminal(),
                ),
        );

    match format.as_str() {
        "json" => base
            .json()
            .flatten_event(true)
            .with_current_span(true)
            .with_span_list(true)
            .boxed(),
        "pretty" => base.pretty().boxed(),
        "compact" => base.compact().boxed(),
        // "full" (default) and any unrecognized value.
        _ => base.boxed(),
    }
}

#[cfg(feature = "otel")]
static TRACER_PROVIDER: std::sync::OnceLock<opentelemetry_sdk::trace::SdkTracerProvider> =
    std::sync::OnceLock::new();
#[cfg(feature = "otel")]
static LOGGER_PROVIDER: std::sync::OnceLock<opentelemetry_sdk::logs::SdkLoggerProvider> =
    std::sync::OnceLock::new();

/// Flush and stop the OTLP span and log exporters, if they were installed.
///
/// Call once on a clean shutdown path, after the last work you want traced. The
/// batch exporters hold spans and records between export intervals, so without
/// this the final window is lost — precisely what explains a shutdown. A no-op
/// when the `otel` feature is off or no exporter was configured.
pub fn shutdown() {
    #[cfg(feature = "otel")]
    if let Some(provider) = TRACER_PROVIDER.get() {
        if let Err(e) = provider.shutdown() {
            eprintln!("dagron: OTLP span exporter shutdown failed: {e}");
        }
    }
    #[cfg(feature = "otel")]
    if let Some(provider) = LOGGER_PROVIDER.get() {
        if let Err(e) = provider.shutdown() {
            eprintln!("dagron: OTLP log exporter shutdown failed: {e}");
        }
    }
}

/// The resource every signal a process sends carries: `service.name` is
/// `dagron-<service>`, over what the SDK finds itself (`OTEL_RESOURCE_ATTRIBUTES`
/// among it), so spans, logs and metrics of one process name it alike.
#[cfg(feature = "otel")]
pub(crate) fn otel_resource(service: &str) -> opentelemetry_sdk::Resource {
    opentelemetry_sdk::Resource::builder()
        .with_service_name(service_name(service))
        .build()
}

/// `dagron-<service>`, or `service` itself where it is a binary's whole name
/// already (`dagron-ci`, `dagron-step-sql`): never `dagron-dagron-…`.
pub fn service_name(service: &str) -> String {
    match service.starts_with("dagron-") {
        true => service.to_string(),
        false => format!("dagron-{service}"),
    }
}

/// The service this process named as it began logging ([`init`]), for
/// what it sends outside the logging layers (its metrics), so that every
/// signal of one process has one name.
pub fn service() -> Option<&'static str> {
    SERVICE.get().map(String::as_str)
}

static SERVICE: std::sync::OnceLock<String> = std::sync::OnceLock::new();

/// The endpoint a signal (`TRACES`, `LOGS`, `METRICS`) goes to, when it goes:
/// its own `OTEL_EXPORTER_OTLP_<SIGNAL>_ENDPOINT` or the base
/// `OTEL_EXPORTER_OTLP_ENDPOINT`, and `OTEL_<SIGNAL>_EXPORTER` not `none`. The
/// exporters read the rest of the standard variables themselves.
#[cfg(feature = "otel")]
fn otlp_signal(signal: &str) -> Option<String> {
    let var = |k: String| {
        std::env::var(k).ok().map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
    };
    if var(format!("OTEL_{signal}_EXPORTER")).is_some_and(|v| v.eq_ignore_ascii_case("none")) {
        return None;
    }
    var(format!("OTEL_EXPORTER_OTLP_{signal}_ENDPOINT"))
        .or_else(|| var("OTEL_EXPORTER_OTLP_ENDPOINT".to_string()))
}

/// Initialize the global tracing subscriber for `service` (e.g. `"controller"`,
/// `"api"`, `"operator"`). Call exactly once, as early in `main` as possible. The
/// `service` name is emitted as a field on the startup "logging initialized" line
/// so each process is identifiable in a shared log stream. (Per-*event* service
/// attribution would need a custom layer across the multi-threaded runtime; in
/// practice each dagron process runs as its own container/pod, so the
/// orchestrator's metadata already tags its downstream events.)
///
/// With the `otel` feature built in **and** an OTLP endpoint set
/// (`OTEL_EXPORTER_OTLP_ENDPOINT`, or a signal's own), OTLP (HTTP/protobuf)
/// exporters are also installed: spans (#28 follow-on), and each log event as
/// an OTLP log record, each unless its `OTEL_<SIGNAL>_EXPORTER` is
/// `none`; otherwise logging is unchanged. Metrics go by
/// [`otlp_metrics::MetricsExport`], which a process with metrics starts
/// itself.
///
/// Idempotent-ish: uses `try_init` so a double-call (e.g. in tests) is a no-op
/// rather than a panic.
pub fn init(service: &str) {
    start(service, Output::Process);
}

/// [`init`] for a workflow step: a binary the engine runs as a task, whose
/// stdout is the task's output (`{{ tasks.X.output }}`, `when:`,
/// `repeat.until`), and so is the step's to print and nothing else's.
///
/// Its lines go to stderr, and only warnings and errors unless `RUST_LOG` or
/// `LOG_LEVEL` asks for more. Stderr alone would not keep them out of the
/// output everywhere: the local executor keeps a successful task's output to
/// its stdout, but the Docker executor and the Kubernetes one keep both
/// streams in it, so a step that logged at `info` would still put its
/// progress beside its value there, and a `when:` comparing that value would
/// read the lines too. Everything else is as [`init`] has it.
///
/// A `RUST_LOG` or `LOG_LEVEL` it cannot read is passed over, as a service
/// passes over one (a bad `RUST_LOG` for `LOG_LEVEL`, a bad `LOG_LEVEL` for
/// the default, which is what a `LOG_LEVEL=WARNING` meant), but said on
/// stderr only where that is a terminal: a line on a task's stderr would sit
/// beside its value. Otherwise it is said at `info`, which a level the step
/// can read has to ask for, so in a task a bad `LOG_LEVEL` goes unsaid.
/// Failing the step would fail every step a local engine runs over a setting
/// the engine passed over, as those inherit the engine's environment.
pub fn init_step(service: &str) {
    start(service, Output::Step);
}

fn start(service: &str, output: Output) {
    let _ = SERVICE.set(service.to_string());
    let format = std::env::var("LOG_FORMAT").unwrap_or_else(|_| "full".to_string());

    // A service says what it passed over before the subscriber exists, and a
    // step only to a terminal; [`init_step`] says why.
    let (filter, bad) = build_filter(output.default_level());
    let said = output == Output::Process || output.is_terminal();
    if said {
        for b in &bad {
            eprintln!("dagron: ignoring {b}");
        }
    }

    let subscriber = tracing_subscriber::registry()
        .with(filter)
        .with(fmt_layer(output));

    #[cfg(feature = "otel")]
    subscriber
        .with(otel_layer(service))
        .with(otel_logs_layer(service))
        .try_init()
        .ok();
    #[cfg(not(feature = "otel"))]
    subscriber.try_init().ok();

    tracing::info!(service, format = %format.to_ascii_lowercase(), "logging initialized");
    if !said {
        for b in &bad {
            tracing::info!(setting = %b, "ignoring a logging setting that cannot be read");
        }
    }
}

/// Build the OpenTelemetry OTLP span-export layer (#28 follow-on), or `None` when
/// `OTEL_EXPORTER_OTLP_ENDPOINT` is unset (the exporter stays off) or the exporter
/// can't be built. The exporter reads the standard `OTEL_EXPORTER_OTLP_*` env vars
/// for its endpoint/headers/protocol, so operators tune delivery without a
/// rebuild. A W3C `TraceContext` propagator is installed globally so a
/// `traceparent` injected into a downstream task stitches into the same trace.
///
/// The `SdkTracerProvider` is handed to the global provider registry to keep it
/// (and its background batch exporter) alive for the process lifetime.
#[cfg(feature = "otel")]
fn otel_layer<S>(service: &str) -> Option<Box<dyn Layer<S> + Send + Sync>>
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a> + Send + Sync,
{
    use opentelemetry::trace::TracerProvider as _;

    // Propagation is independent of export: it decides how a span context is
    // *encoded* on the wire, not where spans are sent. Installing it before the
    // endpoint gate means an `otel` build that extracts an inbound `traceparent`
    // behaves the same whether or not a collector is configured — otherwise the
    // global propagator stays the no-op default and silently drops the context.
    opentelemetry::global::set_text_map_propagator(
        opentelemetry_sdk::propagation::TraceContextPropagator::new(),
    );

    // Gate on the standard endpoint env vars: unset ⇒ exporter stays off.
    let endpoint = otlp_signal("TRACES")?;

    // A second call (a double `init` in tests, or an embedder) must not build a
    // *second* provider: only the one in the OnceLock is reachable from
    // `shutdown`, so a second provider's batch queue would never be flushed and
    // its final spans would die with the process. Reuse the stored one instead —
    // the layer it backs is equivalent, and there stays exactly one exporter.
    if let Some(existing) = TRACER_PROVIDER.get() {
        let tracer = existing.tracer("dagron");
        return Some(tracing_opentelemetry::layer().with_tracer(tracer).boxed());
    }

    // Endpoint/headers/protocol come from the standard OTEL env vars; we only
    // need the presence check above to decide whether to enable at all.
    let exporter = match opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .build()
    {
        Ok(e) => e,
        Err(e) => {
            eprintln!("dagron: OTLP span export disabled (exporter build failed): {e}");
            return None;
        }
    };

    let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
        .with_batch_exporter(exporter)
        .with_resource(otel_resource(service))
        .build();

    let tracer = provider.tracer("dagron");

    // Keep a handle so `shutdown` can flush the batch exporter's queue on a
    // clean exit — otherwise every span buffered since the last export interval
    // dies with the process, which is exactly the tail you most want after a
    // failure. The early return above guarantees this `set` is the first one, so
    // the provider installed globally below is always the one `shutdown` holds.
    let _ = TRACER_PROVIDER.set(provider.clone());

    // Keep the provider alive process-wide.
    opentelemetry::global::set_tracer_provider(provider);

    eprintln!("dagron: OTLP span export enabled → {endpoint}");
    Some(tracing_opentelemetry::layer().with_tracer(tracer).boxed())
}

/// Targets whose events never become OTLP log records: the exporter's own
/// HTTP stack logs as it sends, and a record of sending a record would be
/// sent in turn, without end. They still reach the fmt layer's stream.
#[cfg(feature = "otel")]
fn exporter_internal(target: &str) -> bool {
    ["opentelemetry", "hyper", "h2", "reqwest", "tower", "rustls", "tonic"]
        .iter()
        .any(|t| target == *t || target.starts_with(&format!("{t}::")) || target.starts_with(&format!("{t}_")))
}

/// Build the OTLP log layer: every event the subscriber lets through
/// also goes to the collector as a log record, with its level, its fields and
/// the span it was in, under the same resource as the spans. `None` when no
/// endpoint is set, `OTEL_LOGS_EXPORTER=none`, or the exporter can't be built.
#[cfg(feature = "otel")]
fn otel_logs_layer<S>(service: &str) -> Option<Box<dyn Layer<S> + Send + Sync>>
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a> + Send + Sync,
{
    use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
    use tracing_subscriber::filter::filter_fn;

    let endpoint = otlp_signal("LOGS")?;
    let not_internal = filter_fn(|meta| !exporter_internal(meta.target()));
    // One provider per process, as for spans: only the stored one is flushed.
    if let Some(existing) = LOGGER_PROVIDER.get() {
        return Some(OpenTelemetryTracingBridge::new(existing).with_filter(not_internal).boxed());
    }
    let exporter = match opentelemetry_otlp::LogExporter::builder().with_http().build() {
        Ok(e) => e,
        Err(e) => {
            eprintln!("dagron: OTLP log export disabled (exporter build failed): {e}");
            return None;
        }
    };
    let provider = opentelemetry_sdk::logs::SdkLoggerProvider::builder()
        .with_batch_exporter(exporter)
        .with_resource(otel_resource(service))
        .build();
    let _ = LOGGER_PROVIDER.set(provider.clone());
    eprintln!("dagron: OTLP log export enabled → {endpoint}");
    Some(OpenTelemetryTracingBridge::new(&provider).with_filter(not_internal).boxed())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Mutex, OnceLock};

    /// Tests here mutate process-global env vars; the default test harness runs
    /// them in parallel, so serialize env access to keep them deterministic.
    pub(crate) fn env_lock() -> &'static Mutex<()> {
        static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| Mutex::new(()))
    }

    #[test]
    fn env_bool_parses_truthy_and_defaults() {
        let _guard = env_lock().lock().expect("env lock poisoned");
        std::env::set_var("DAGRON_TEST_BOOL", "yes");
        assert!(env_bool("DAGRON_TEST_BOOL", false));
        std::env::set_var("DAGRON_TEST_BOOL", "0");
        assert!(!env_bool("DAGRON_TEST_BOOL", true));
        std::env::remove_var("DAGRON_TEST_BOOL");
        assert!(env_bool("DAGRON_TEST_BOOL", true));
        assert!(!env_bool("DAGRON_TEST_BOOL", false));
    }

    /// Colour is for a person at a terminal. `LOG_ANSI` decides where it is
    /// set. Unset, a file, a pipe or a container's log gets none, and neither
    /// does a terminal under `NO_COLOR`.
    #[test]
    fn lines_are_coloured_for_a_terminal_only_unless_told() {
        // LOG_ANSI, NO_COLOR, a terminal: coloured
        let cases = [
            (None, false, true, true),
            (None, false, false, false),
            (None, true, true, false),
            (None, true, false, false),
            (Some(true), true, false, true),
            (Some(false), false, true, false),
        ];
        for (log_ansi, no_color, terminal, coloured) in cases {
            assert_eq!(
                ansi(log_ansi, no_color, terminal),
                coloured,
                "LOG_ANSI={log_ansi:?} NO_COLOR={no_color} terminal={terminal}"
            );
        }
    }

    /// `--version` or `-V`, alone, asks for the version. With anything beside
    /// it, or anywhere but first, it is the program's own to read.
    #[test]
    fn a_version_is_asked_for_by_the_flag_alone() {
        assert!(asks_version(["--version"]));
        assert!(asks_version(["-V"]));
        let others: [&[&str]; 5] = [
            &[],
            &["version"],
            &["--version", "x"],
            &["run", "--version"],
            &["-v"],
        ];
        for args in others {
            assert!(!asks_version(args), "{args:?}");
        }
    }

    /// The line is the build's name and the release, and a build no release
    /// made says so rather than give a number.
    #[test]
    fn the_version_line_is_the_name_and_the_release() {
        assert_eq!(version_line("dagron-api"), format!("dagron-api {VERSION}"));
        match option_env!("APP_VERSION") {
            Some(version) if !version.is_empty() => assert_eq!(VERSION, version),
            _ => assert_eq!(VERSION, "dev"),
        }
    }

    #[test]
    fn span_events_maps_known_values() {
        let _guard = env_lock().lock().expect("env lock poisoned");
        std::env::set_var("LOG_SPAN_EVENTS", "close");
        assert_eq!(format!("{:?}", span_events()), format!("{:?}", FmtSpan::CLOSE));
        std::env::set_var("LOG_SPAN_EVENTS", "nonsense");
        assert_eq!(format!("{:?}", span_events()), format!("{:?}", FmtSpan::NONE));
        std::env::remove_var("LOG_SPAN_EVENTS");
    }

    /// The filter `default` has, as read, and what was passed over.
    fn read(default: &str) -> (String, Vec<&'static str>) {
        let (filter, bad) = build_filter(default);
        (filter.to_string(), bad.iter().map(|b| b.var).collect())
    }

    #[test]
    fn build_filter_falls_back_to_info() {
        let _guard = env_lock().lock().expect("env lock poisoned");
        std::env::remove_var("RUST_LOG");
        std::env::remove_var("LOG_LEVEL");
        assert_eq!(read(Output::Process.default_level()), ("info".to_string(), vec![]));
    }

    /// A step is quiet unless told: its default is `warn`, and `LOG_LEVEL` or
    /// `RUST_LOG`, where set, decide for it as for any process. Empty or blank
    /// is unset, for either.
    #[test]
    fn a_step_logs_warnings_unless_told_otherwise() {
        let _guard = env_lock().lock().expect("env lock poisoned");
        let step = || read(Output::Step.default_level());
        std::env::remove_var("RUST_LOG");
        std::env::remove_var("LOG_LEVEL");
        assert_eq!(step(), ("warn".to_string(), vec![]));
        for (level, read) in [("info", "info"), ("ERROR", "error"), ("", "warn"), (" ", "warn")] {
            std::env::set_var("LOG_LEVEL", level);
            assert_eq!(step(), (read.to_string(), vec![]), "{level:?}");
        }
        // A directive is still read as one.
        std::env::set_var("LOG_LEVEL", "info,sqlx=warn");
        assert_eq!(step(), ("sqlx=warn,info".to_string(), vec![]));
        std::env::set_var("RUST_LOG", "debug");
        assert_eq!(step(), ("debug".to_string(), vec![]));
        for blank in ["", " "] {
            std::env::set_var("RUST_LOG", blank);
            assert_eq!(step(), ("sqlx=warn,info".to_string(), vec![]), "RUST_LOG={blank:?}");
        }
        std::env::remove_var("RUST_LOG");
        std::env::remove_var("LOG_LEVEL");
    }

    /// A setting that cannot be read is passed over, for the next one or the
    /// default, and returned to be said. A word that is no level is one
    /// (EnvFilter would read it as a target's name, and let no line through),
    /// as is a directive EnvFilter refuses. A step falls to its own default:
    /// `LOG_LEVEL=WARNING` is a step at `warn`.
    #[test]
    fn a_setting_that_cannot_be_read_is_passed_over() {
        let _guard = env_lock().lock().expect("env lock poisoned");
        std::env::remove_var("RUST_LOG");
        for level in ["WARNING", "verbose", "dagron=loud"] {
            std::env::set_var("LOG_LEVEL", level);
            assert_eq!(read(Output::Step.default_level()), ("warn".to_string(), vec!["LOG_LEVEL"]), "{level:?}");
            assert_eq!(read(Output::Process.default_level()), ("info".to_string(), vec!["LOG_LEVEL"]), "{level:?}");
            let (_, bad) = build_filter("warn");
            assert_eq!(bad[0].to_string(), format!("invalid LOG_LEVEL ({level:?}): {}", bad[0].why));
        }
        // A RUST_LOG that cannot be read is passed over for LOG_LEVEL.
        std::env::set_var("RUST_LOG", "x=loud");
        std::env::set_var("LOG_LEVEL", "debug");
        assert_eq!(read(Output::Step.default_level()), ("debug".to_string(), vec!["RUST_LOG"]));
        std::env::set_var("LOG_LEVEL", "WARNING");
        assert_eq!(read(Output::Step.default_level()), ("warn".to_string(), vec!["RUST_LOG", "LOG_LEVEL"]));
        std::env::remove_var("RUST_LOG");
        std::env::remove_var("LOG_LEVEL");
    }

    #[test]
    fn a_service_is_named_dagron_once() {
        assert_eq!(service_name("controller"), "dagron-controller");
        assert_eq!(service_name("dagron-ci"), "dagron-ci");
        assert_eq!(service_name("dagron-step-sql"), "dagron-step-sql");
    }

    /// The OTLP exporter must stay OFF unless `OTEL_EXPORTER_OTLP_ENDPOINT` is set,
    /// even when the `otel` feature is compiled in (#28 follow-on): no endpoint ⇒
    /// no exporter layer, no background exporter thread.
    #[cfg(feature = "otel")]
    #[test]
    fn otel_layer_off_without_endpoint() {
        let _guard = env_lock().lock().expect("env lock poisoned");
        std::env::remove_var("OTEL_EXPORTER_OTLP_ENDPOINT");
        assert!(super::otel_layer::<tracing_subscriber::Registry>("test").is_none());
        // A blank/whitespace endpoint is treated as unset, too.
        std::env::set_var("OTEL_EXPORTER_OTLP_ENDPOINT", "   ");
        assert!(super::otel_layer::<tracing_subscriber::Registry>("test").is_none());
        std::env::remove_var("OTEL_EXPORTER_OTLP_ENDPOINT");
    }

    /// Each signal goes where its own endpoint or the base one says, and not at
    /// all when its exporter is `none`.
    #[cfg(feature = "otel")]
    #[test]
    fn each_signal_is_gated_on_an_endpoint_and_its_exporter() {
        let _guard = env_lock().lock().expect("env lock poisoned");
        for k in [
            "OTEL_EXPORTER_OTLP_ENDPOINT",
            "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT",
            "OTEL_LOGS_EXPORTER",
        ] {
            std::env::remove_var(k);
        }
        assert!(super::otlp_signal("LOGS").is_none());
        assert!(super::otel_logs_layer::<tracing_subscriber::Registry>("test").is_none());
        std::env::set_var("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", "http://logs:4318/v1/logs");
        assert_eq!(super::otlp_signal("LOGS").as_deref(), Some("http://logs:4318/v1/logs"));
        assert!(super::otlp_signal("TRACES").is_none(), "one signal's endpoint is not another's");
        std::env::set_var("OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector:4318");
        assert_eq!(super::otlp_signal("TRACES").as_deref(), Some("http://collector:4318"));
        std::env::set_var("OTEL_LOGS_EXPORTER", "none");
        assert!(super::otlp_signal("LOGS").is_none());
        for k in [
            "OTEL_EXPORTER_OTLP_ENDPOINT",
            "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT",
            "OTEL_LOGS_EXPORTER",
        ] {
            std::env::remove_var(k);
        }
    }

    /// The exporter's own HTTP stack is kept out of the log records it sends.
    #[cfg(feature = "otel")]
    #[test]
    fn the_exporters_own_events_are_not_exported() {
        for t in ["hyper", "hyper_util::client", "reqwest::connect", "opentelemetry_sdk", "h2::codec"] {
            assert!(super::exporter_internal(t), "{t}");
        }
        for t in ["dagron", "dagron_engine::worker", "hyperloop", "towers"] {
            assert!(!super::exporter_internal(t), "{t}");
        }
    }

    /// The OTLP HTTP/protobuf exporter builds successfully with the selected
    /// feature set (#28 follow-on) — a runtime guard that the `http-proto` +
    /// blocking-reqwest transport is wired, not just that it compiles. Builds the
    /// exporter in isolation (no global provider, no background thread) so it has
    /// no side effects on the rest of the suite.
    #[cfg(feature = "otel")]
    #[test]
    fn otlp_http_exporter_builds() {
        // Shares OTEL_EXPORTER_OTLP_ENDPOINT with the gating test above.
        let _guard = env_lock().lock().expect("env lock poisoned");
        let exporter = opentelemetry_otlp::SpanExporter::builder().with_http().build();
        assert!(exporter.is_ok(), "OTLP HTTP exporter must build: {:?}", exporter.err());
    }
}
