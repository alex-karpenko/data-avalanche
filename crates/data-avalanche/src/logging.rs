//! Logs: `globals.log` (level, format), each overridden by the command line, and changed by a
//! config generation (config §1.2: R). Traces: `globals.tracing`, changed the same way
//! (D-M10.6). The log level filters the log alone: the traces' layer has a filter of its own,
//! which passes the pipeline's spans while an endpoint is set and nothing otherwise.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use data_avalanche_config::{Log, LogFormat, Tracing};
use data_avalanche_telemetry::{Traces, shown, trace_ids};
use serde_json::Value;
use tracing::dispatcher::WeakDispatch;
use tracing::field::{Field, Visit};
use tracing::subscriber::Interest;
use tracing::{Dispatch, Event, Level, Metadata, Subscriber};
use tracing_subscriber::filter::{FilterExt as _, LevelFilter, Targets, filter_fn};
use tracing_subscriber::fmt::format::{Format as EventFormat, Json, Writer};
use tracing_subscriber::fmt::{FmtContext, FormatEvent, FormatFields, MakeWriter};
use tracing_subscriber::layer::{Context, Filter, SubscriberExt};
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::{EnvFilter, Layer, Registry, reload};

use crate::{LogFormatArg, RunArgs};

/// The filter and the format in force: the command line's, else the config's.
pub(crate) fn settings(log: &Log, args: &RunArgs) -> (String, LogFormat) {
    let level = args
        .log_level
        .clone()
        .unwrap_or_else(|| log.level.0.clone());
    let format = match args.log_format {
        Some(LogFormatArg::Json) => LogFormat::Json,
        Some(LogFormatArg::Compact) => LogFormat::Compact,
        Some(LogFormatArg::Pretty) => LogFormat::Pretty,
        None => log.format,
    };
    (level, format)
}

/// The Delta libraries' targets, and the most each logs under a level of `info` or quieter:
/// their INFO traces every snapshot build, MERGE and commit, and the MERGE warns "Missing target
/// skipped-file metric" on every run (config §6.4).
const QUIET: &[(&str, LevelFilter)] = &[
    ("buoyant_kernel", LevelFilter::WARN),
    ("deltalake_core", LevelFilter::WARN),
    ("deltalake_core::operations::merge", LevelFilter::ERROR),
];

/// `filter` with [`QUIET`]'s caps added when its bare level is `info` or quieter and it names
/// neither library: a filter that names one, or a `debug` or `trace` level, is the operator's.
pub(crate) fn quieted(filter: &str) -> String {
    let directives: Vec<&str> = filter.split(',').map(str::trim).collect();
    if directives
        .iter()
        .any(|d| d.starts_with("buoyant_kernel") || d.starts_with("deltalake"))
    {
        return filter.to_owned();
    }
    let Some(level) = directives
        .iter()
        .rev()
        .find_map(|d| d.parse::<LevelFilter>().ok())
    else {
        return filter.to_owned();
    };
    let mut out = filter.to_owned();
    if level <= LevelFilter::INFO {
        for (target, most) in QUIET {
            if level > *most {
                out.push_str(&format!(",{target}={most}"));
            }
        }
    }
    out
}

type Format = Box<dyn Layer<Registry> + Send + Sync>;

/// The spans the traces take while an endpoint is set: the pipeline's flushes, commits, chunk
/// reads and schema changes, whatever the log level.
fn traced() -> Targets {
    Targets::new().with_target("data_avalanche", Level::INFO)
}

/// The installed logger: its filter and its format change with each config generation's
/// `globals.log`, except where the command line set them; its traces follow
/// `globals.tracing`.
pub(crate) struct Logger {
    filter: reload::Handle<EnvFilter, Registry>,
    format: reload::Handle<Format, Registry>,
    layer: Box<dyn Fn(LogFormat) -> Format + Send + Sync>,
    args: RunArgs,
    /// The level and the format in force.
    current: Mutex<(String, LogFormat)>,
    traces: Arc<Traces>,
    /// The traces' filter: [`traced`] with an endpoint, nothing without.
    spans: reload::Handle<Targets, Registry>,
    /// `globals.tracing` in force.
    tracing: Mutex<Tracing>,
}

impl std::fmt::Debug for Logger {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Logger")
            .field("current", &self.current)
            .finish_non_exhaustive()
    }
}

fn filter(level: &str) -> Result<EnvFilter, String> {
    EnvFilter::builder()
        .parse(quieted(level))
        .map_err(|e| format!("{level:?} isn't a log filter: {e}"))
}

/// Passes the pipeline's spans (INFO and above) whatever the log level: a log line is correlated
/// through the spans the format layer sees, and a `warn` level would hide `pipeline.flush` from
/// it. Events follow the level alone, and this layer writes no span lines of its own.
fn spans_kept<S>() -> impl tracing_subscriber::layer::Filter<S> {
    filter_fn(|m| {
        m.is_span() && m.target().starts_with("data_avalanche") && *m.level() <= Level::INFO
    })
}

/// deltalake-core 1.1's warning that it raised its upload budget: it comes on every commit when
/// a quarter of the memory limit is under four of its 100 MiB files (about 1.6Gi), and the log
/// keeps the first of them (D-M17e.8). Its target and the start of its message.
const ONCE: (&str, &str) = (
    "deltalake_core::datafile::writer",
    "target file size is large for the memory available",
);

/// [`ONCE`]'s warning written once a process, every other event as the level says.
#[derive(Debug, Default)]
struct OnceAProcess(AtomicBool);

impl<S> Filter<S> for OnceAProcess {
    fn enabled(&self, _: &Metadata<'_>, _: &Context<'_, S>) -> bool {
        true
    }

    /// Every callsite passes: the decision is per event, in `event_enabled`. `always` keeps
    /// tracing's callsite caching for the layer this filters.
    fn callsite_enabled(&self, _: &'static Metadata<'static>) -> Interest {
        Interest::always()
    }

    fn event_enabled(&self, event: &Event<'_>, _: &Context<'_, S>) -> bool {
        if event.metadata().target() != ONCE.0 {
            return true;
        }
        let mut message = Message::default();
        event.record(&mut message);
        !message.0.starts_with(ONCE.1) || !self.0.swap(true, Ordering::Relaxed)
    }
}

/// An event's `message`, as text.
#[derive(Default)]
struct Message(String);

impl Visit for Message {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            value.clone_into(&mut self.0);
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }
}

/// The process's dispatch, once built: the JSON format reads a span's trace ids through it.
/// Inside an event a scoped dispatch isn't the current one any more, so it is held, weakly.
type Process = Arc<OnceLock<WeakDispatch>>;

fn layer<W>(format: LogFormat, writer: W, ansi: bool, process: &Process) -> Format
where
    W: for<'w> MakeWriter<'w> + Send + Sync + 'static,
{
    let builder = tracing_subscriber::fmt::layer()
        .with_writer(writer)
        .with_ansi(ansi);
    match format {
        LogFormat::Json => builder
            .json()
            .event_format(Correlated {
                json: tracing_subscriber::fmt::format().json(),
                process: Arc::clone(process),
            })
            .boxed(),
        LogFormat::Compact => builder.compact().boxed(),
        LogFormat::Pretty => builder.pretty().boxed(),
    }
}

/// The process's dispatch, writing to `writer` (in colour when `ansi`), and its [`Logger`]; the
/// traces carry `node` (`service.instance.id`) and export nothing until [`Logger::trace`].
///
/// # Errors
/// A `--log-level` that isn't a filter (the config's was checked by V-017).
pub(crate) fn build<W>(
    log: &Log,
    node: &str,
    args: &RunArgs,
    writer: W,
    ansi: bool,
) -> Result<(Dispatch, Logger), String>
where
    W: for<'w> MakeWriter<'w> + Clone + Send + Sync + 'static,
{
    let (level, format) = settings(log, args);
    let process = Process::default();
    let (filter_layer, filter) =
        reload::Layer::new(filter(&level).map_err(|e| format!("--log-level {e}"))?);
    let (format_layer, format_handle) =
        reload::Layer::new(layer(format, writer.clone(), ansi, &process));
    let traces = Arc::new(Traces::new(node));
    let (spans_filter, spans) = reload::Layer::new(Targets::new());
    let layers: Vec<Format> = vec![
        Box::new(
            format_layer.with_filter(spans_kept().or(filter_layer).and(OnceAProcess::default())),
        ),
        Box::new(traces.layer().with_filter(spans_filter)),
    ];
    let dispatch = Dispatch::new(tracing_subscriber::registry().with(layers));
    let _ = process.set(dispatch.downgrade());
    let logger = Logger {
        filter,
        format: format_handle,
        layer: Box::new(move |f| layer(f, writer.clone(), ansi, &process)),
        args: args.clone(),
        current: Mutex::new((level, format)),
        traces,
        spans,
        tracing: Mutex::new(Tracing {
            otlp_endpoint: None,
            sample_ratio: 0.0,
            headers: Default::default(),
        }),
    };
    Ok((dispatch, logger))
}

/// Whether the text logs are in colour: only on a terminal, and not under `NO_COLOR` set to
/// anything but empty (DA-OBS-6).
fn coloured(terminal: bool, no_color: Option<&std::ffi::OsStr>) -> bool {
    terminal && no_color.is_none_or(std::ffi::OsStr::is_empty)
}

/// The JSON format, correlated (config §6.6, Observability research §4): a line logged in a
/// sampled span carries the span's `trace_id` and `span_id`, and one logged in a span with a
/// `pipeline` field carries it as `pipeline` unless it names its own; in the order
/// [`correlated`] writes.
struct Correlated {
    json: EventFormat<Json>,
    process: Process,
}

impl<S, N> FormatEvent<S, N> for Correlated
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'w> FormatFields<'w> + 'static,
{
    fn format_event(
        &self,
        ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> std::fmt::Result {
        let mut line = String::new();
        self.json.format_event(ctx, Writer::new(&mut line), event)?;
        let ids = ctx.parent_span().map(|s| s.id()).and_then(|id| {
            let process = self.process.get()?.upgrade()?;
            trace_ids(&id, &process)
        });
        match correlated(&line, ids) {
            Some(out) => writeln!(writer, "{out}"),
            None => writer.write_str(&line),
        }
    }
}

/// A JSON line's own keys, in its order: `timestamp` and `level` before the event's fields, the
/// rest after them. An event's field of one of these names is written `field.<name>`.
const LINE_KEYS: [&str; 7] = [
    "timestamp",
    "level",
    "target",
    "span",
    "spans",
    "trace_id",
    "span_id",
];

/// `line`, a JSON log line as the format writes it, written again: `timestamp`, `level` in lower
/// case, `message`, the event's other fields by name (the spans' `pipeline` among them), then
/// `target`, `span`, `spans`, and the ids; `None` when it isn't an object.
fn correlated(line: &str, ids: Option<(String, String)>) -> Option<String> {
    let Ok(Value::Object(mut map)) = serde_json::from_str::<Value>(line) else {
        return None;
    };
    let mut fields = match map.remove("fields") {
        Some(Value::Object(fields)) => fields,
        _ => serde_json::Map::new(),
    };
    let pipeline = map
        .get("spans")
        .and_then(Value::as_array)
        .and_then(|spans| spans.iter().rev().find_map(|s| s.get("pipeline")).cloned());
    if let Some(pipeline) = pipeline {
        fields.entry("pipeline").or_insert(pipeline);
    }
    if let Some((trace, span)) = ids {
        map.insert("trace_id".to_owned(), trace.into());
        map.insert("span_id".to_owned(), span.into());
    }
    if let Some(Value::String(level)) = map.get_mut("level") {
        level.make_ascii_lowercase();
    }
    let mut out: Vec<(String, Value)> = Vec::new();
    for key in &LINE_KEYS[..2] {
        out.extend(map.remove(*key).map(|v| ((*key).to_owned(), v)));
    }
    out.extend(fields.remove("message").map(|v| ("message".to_owned(), v)));
    for (name, value) in fields {
        let key = if LINE_KEYS.contains(&name.as_str()) {
            format!("field.{name}")
        } else {
            name
        };
        out.push((key, value));
    }
    for key in &LINE_KEYS[2..] {
        out.extend(map.remove(*key).map(|v| ((*key).to_owned(), v)));
    }
    out.extend(map);
    let entries: Vec<String> = out
        .into_iter()
        .map(|(key, value)| format!("{}:{value}", Value::String(key)))
        .collect();
    Some(format!("{{{}}}", entries.join(",")))
}

/// Installs the process's dispatch; logs go to stderr, in colour on a terminal.
///
/// # Errors
/// A `--log-level` that isn't a filter, or a subscriber is installed already.
pub(crate) fn init(log: &Log, node: &str, args: &RunArgs) -> Result<Logger, String> {
    use std::io::IsTerminal as _;
    let ansi = coloured(
        std::io::stderr().is_terminal(),
        std::env::var_os("NO_COLOR").as_deref(),
    );
    let (dispatch, logger) = build(log, node, args, std::io::stderr, ansi)?;
    tracing::dispatcher::set_global_default(dispatch)
        .map_err(|e| format!("cannot install the logger: {e}"))?;
    Ok(logger)
}

impl Logger {
    /// Takes `log`, a config generation's, where the command line didn't set the level or the
    /// format.
    pub fn apply(&self, log: &Log) {
        let (level, format) = settings(log, &self.args);
        let mut current = self.current.lock().unwrap_or_else(PoisonError::into_inner);
        if level != current.0 {
            match filter(&level).and_then(|f| self.filter.reload(f).map_err(|e| e.to_string())) {
                Ok(()) => {
                    tracing::info!("the log level is {level} now");
                    current.0 = level;
                }
                Err(e) => tracing::warn!("the log level stays {}: {e}", current.0),
            }
        }
        if format != current.1 {
            match self.format.reload((self.layer)(format)) {
                Ok(()) => {
                    tracing::info!("the log format is {format} now");
                    current.1 = format;
                }
                Err(e) => tracing::warn!("the log format stays {}: {e}", current.1),
            }
        }
    }

    /// Takes `tracing`, a config generation's (config §6.6: R). An endpoint that can't be
    /// exported to keeps what was in force, with a warning.
    pub fn trace(&self, tracing: &Tracing) {
        let mut current = self.tracing.lock().unwrap_or_else(PoisonError::into_inner);
        if *current == *tracing {
            return;
        }
        let endpoint = tracing.otlp_endpoint.as_deref();
        let headers = tracing
            .headers
            .iter()
            .map(|(name, value)| (name.clone(), value.expose().to_owned()))
            .collect();
        match self.traces.set(endpoint, &headers, tracing.sample_ratio) {
            Ok(on) => {
                let spans = if on { traced() } else { Targets::new() };
                if let Err(e) = self.spans.reload(spans) {
                    tracing::warn!("the traces' filter stays as it was: {e}");
                }
                match endpoint {
                    Some(e) => tracing::info!(
                        "traces go to {} (OTLP/HTTP), {} of them sampled",
                        shown(e),
                        tracing.sample_ratio
                    ),
                    None if current.otlp_endpoint.is_some() => tracing::info!("traces are off"),
                    None => {}
                }
                *current = tracing.clone();
            }
            Err(e) => tracing::warn!("the traces stay as they were: {e}"),
        }
    }

    /// Exports the traces still queued; at the process's end.
    pub async fn finish(&self) {
        let traces = Arc::clone(&self.traces);
        let _ = tokio::task::spawn_blocking(move || traces.shutdown()).await;
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::time::Duration;

    use data_avalanche_config::LogFilter;

    use super::*;

    fn args(level: Option<&str>, format: Option<LogFormatArg>) -> RunArgs {
        RunArgs {
            config: PathBuf::from("c.yaml"),
            log_level: level.map(str::to_owned),
            log_format: format,
        }
    }

    #[test]
    fn a_bare_level_quiets_the_delta_libraries() {
        assert_eq!(
            quieted("info"),
            "info,buoyant_kernel=warn,deltalake_core=warn,deltalake_core::operations::merge=error"
        );
        assert_eq!(
            quieted("info,data_avalanche=debug"),
            "info,data_avalanche=debug,buoyant_kernel=warn,deltalake_core=warn,deltalake_core::operations::merge=error"
        );
        assert_eq!(
            quieted("warn"),
            "warn,deltalake_core::operations::merge=error",
            "never louder than the level"
        );
        assert_eq!(quieted("error"), "error");
    }

    #[test]
    fn a_filter_that_names_a_library_or_asks_for_more_is_kept() {
        for f in [
            "debug",
            "trace",
            "info,deltalake_core=info",
            "info,buoyant_kernel=debug",
            "data_avalanche=debug",
        ] {
            assert_eq!(quieted(f), f);
        }
    }

    #[test]
    fn the_quieted_filter_parses() {
        for f in ["info", "warn", "info,data_avalanche_cluster=debug"] {
            EnvFilter::builder().parse(quieted(f)).unwrap();
        }
    }

    #[test]
    fn the_command_line_overrides_the_config() {
        let log = Log {
            level: LogFilter("info".into()),
            format: LogFormat::Json,
        };
        assert_eq!(
            settings(&log, &args(None, None)),
            ("info".to_owned(), LogFormat::Json)
        );
        assert_eq!(
            settings(&log, &args(Some("debug"), Some(LogFormatArg::Compact))),
            ("debug".to_owned(), LogFormat::Compact)
        );
    }

    /// A writer into a shared buffer.
    #[derive(Debug, Clone, Default)]
    struct Buf(std::sync::Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Buf {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'w> MakeWriter<'w> for Buf {
        type Writer = Buf;
        fn make_writer(&'w self) -> Buf {
            self.clone()
        }
    }

    impl Buf {
        /// The lines that contain `what`.
        fn lines(&self, what: &str) -> Vec<String> {
            String::from_utf8(self.0.lock().unwrap().clone())
                .unwrap()
                .lines()
                .filter(|l| l.contains(what))
                .map(str::to_owned)
                .collect()
        }
    }

    fn log(level: &str, format: LogFormat) -> Log {
        Log {
            level: LogFilter(level.into()),
            format,
        }
    }

    #[test]
    fn a_generation_changes_the_level_and_the_format() {
        let buf = Buf::default();
        let (dispatch, logger) = build(
            &log("info", LogFormat::Compact),
            "n1",
            &args(None, None),
            buf.clone(),
            false,
        )
        .unwrap();
        tracing::dispatcher::with_default(&dispatch, || {
            tracing::debug!("before");
            logger.apply(&log("debug", LogFormat::Json));
            tracing::debug!("after");
        });
        assert!(buf.lines("before").is_empty());
        let after = buf.lines("after");
        assert_eq!(after.len(), 1, "{after:?}");
        let line: serde_json::Value = serde_json::from_str(&after[0]).unwrap();
        assert_eq!(line["message"], "after");
    }

    #[test]
    fn the_command_line_wins_over_a_generation() {
        let buf = Buf::default();
        let cli = args(Some("info"), Some(LogFormatArg::Compact));
        let (dispatch, logger) = build(
            &log("info", LogFormat::Compact),
            "n1",
            &cli,
            buf.clone(),
            false,
        )
        .unwrap();
        tracing::dispatcher::with_default(&dispatch, || {
            logger.apply(&log("debug", LogFormat::Json));
            tracing::debug!("quiet");
            tracing::info!("loud");
        });
        assert!(buf.lines("quiet").is_empty());
        let loud = buf.lines("loud");
        assert_eq!(loud.len(), 1, "{loud:?}");
        assert!(
            serde_json::from_str::<serde_json::Value>(&loud[0]).is_err(),
            "{loud:?}"
        );
    }

    /// deltalake-core 1.1 warns that it raised its upload budget on every commit under a ~1.6Gi
    /// memory limit (D-M17e.8): the log keeps the first, through a generation's change too, and
    /// the module's other warnings every time.
    #[test]
    fn delta_rs_s_upload_budget_warning_is_logged_once() {
        let buf = Buf::default();
        let (dispatch, logger) = build(
            &log("info", LogFormat::Json),
            "n1",
            &args(None, None),
            buf.clone(),
            false,
        )
        .unwrap();
        let budget = || {
            tracing::warn!(
                target: "deltalake_core::datafile::writer",
                "target file size is large for the memory available; raising the upload budget \
                 to {} bytes so more than one upload can be in flight",
                419_430_400
            );
        };
        let abort = || {
            tracing::warn!(
                target: "deltalake_core::datafile::writer",
                "failed to abort an in-progress multipart upload: gone"
            );
        };
        tracing::dispatcher::with_default(&dispatch, || {
            budget();
            budget();
            abort();
            logger.apply(&log("info", LogFormat::Compact));
            budget();
            abort();
        });
        assert_eq!(buf.lines("raising the upload budget").len(), 1);
        assert_eq!(buf.lines("multipart upload").len(), 2);
    }

    /// A level that hides the budget warning drops it without spending the one line: the next
    /// one after the level shows it is written once, and a further one isn't.
    #[test]
    fn a_level_that_hides_the_budget_warning_doesn_t_spend_its_one_line() {
        let buf = Buf::default();
        let (dispatch, logger) = build(
            &log("error", LogFormat::Json),
            "n1",
            &args(None, None),
            buf.clone(),
            false,
        )
        .unwrap();
        let budget = || {
            tracing::warn!(
                target: "deltalake_core::datafile::writer",
                "target file size is large for the memory available; raising the upload budget \
                 to {} bytes so more than one upload can be in flight",
                419_430_400
            );
        };
        tracing::dispatcher::with_default(&dispatch, || {
            budget();
            assert!(buf.lines("raising the upload budget").is_empty());
            logger.apply(&log("info", LogFormat::Json));
            budget();
            budget();
        });
        assert_eq!(buf.lines("raising the upload budget").len(), 1);
    }

    /// The traces take the pipeline's spans once an endpoint is set, whatever the log level:
    /// none before it, and none of the libraries'.
    #[test]
    fn the_pipeline_s_spans_are_exported_once_an_endpoint_is_set() {
        let (url, requests) = data_avalanche_testkit::otlp_collector();
        let (dispatch, logger) = build(
            &log("warn", LogFormat::Compact),
            "n1",
            &args(None, None),
            Buf::default(),
            false,
        )
        .unwrap();
        tracing::dispatcher::with_default(&dispatch, || {
            tracing::info_span!("before.endpoint").in_scope(|| {});
            logger.trace(&Tracing {
                otlp_endpoint: Some(url.clone()),
                sample_ratio: 1.0,
                headers: Default::default(),
            });
            tracing::info_span!(target: "deltalake_core", "a.library.span").in_scope(|| {});
            tracing::info_span!("after.endpoint").in_scope(|| {});
        });
        logger.traces.shutdown();
        let request = requests.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(request.path, "/v1/traces");
        assert!(request.has("after.endpoint"));
        assert!(request.has("n1"), "service.instance.id");
        assert!(!request.has("before.endpoint"));
        assert!(!request.has("a.library.span"));
    }

    /// The JSON lines a sampled `pipeline.flush` logs in, and one logged outside any span.
    fn correlated_lines(endpoint: Option<String>) -> (Buf, Logger) {
        let buf = Buf::default();
        let (dispatch, logger) = build(
            &log("info", LogFormat::Json),
            "n1",
            &args(None, None),
            buf.clone(),
            false,
        )
        .unwrap();
        tracing::dispatcher::with_default(&dispatch, || {
            logger.trace(&Tracing {
                otlp_endpoint: endpoint,
                sample_ratio: 1.0,
                headers: Default::default(),
            });
            tracing::info_span!("pipeline.flush", pipeline = "orders").in_scope(|| {
                tracing::info_span!("sink.commit", table = "public.a").in_scope(|| {
                    tracing::warn!("in the commit");
                });
                tracing::warn!(pipeline = "named", "naming its own");
            });
            tracing::warn!("outside");
        });
        (buf, logger)
    }

    /// Above INFO the format layer's own level hides the pipeline's INFO spans, but the lines
    /// still carry their ids and `pipeline`, and no INFO event is written.
    #[test]
    fn a_warn_level_line_keeps_its_ids_and_its_pipeline() {
        let (url, _requests) = data_avalanche_testkit::otlp_collector();
        let buf = Buf::default();
        let (dispatch, logger) = build(
            &log("warn", LogFormat::Json),
            "n1",
            &args(None, None),
            buf.clone(),
            false,
        )
        .unwrap();
        tracing::dispatcher::with_default(&dispatch, || {
            logger.trace(&Tracing {
                otlp_endpoint: Some(url),
                sample_ratio: 1.0,
                headers: Default::default(),
            });
            tracing::info_span!("pipeline.flush", pipeline = "orders").in_scope(|| {
                tracing::info_span!("sink.commit", table = "public.a").in_scope(|| {
                    tracing::warn!("warned in the commit");
                    tracing::info!("informed in the commit");
                });
            });
        });
        logger.traces.shutdown();
        let inside = line(&buf, "warned in the commit");
        assert_eq!(
            inside["trace_id"].as_str().map(str::len),
            Some(32),
            "{inside}"
        );
        assert_eq!(
            inside["span_id"].as_str().map(str::len),
            Some(16),
            "{inside}"
        );
        assert_eq!(inside["pipeline"], "orders");
        assert!(buf.lines("informed in the commit").is_empty());
        assert_eq!(inside["level"], "warn");
    }

    fn line(buf: &Buf, what: &str) -> serde_json::Value {
        let lines = buf.lines(what);
        assert_eq!(lines.len(), 1, "{lines:?}");
        serde_json::from_str(&lines[0]).unwrap()
    }

    /// Config §6.6 and Observability research §4: a JSON line logged in a sampled span carries
    /// the span's `trace_id` and `span_id`, and the `pipeline` of the spans it is in unless it
    /// names its own; a line outside every span carries neither.
    #[test]
    fn a_json_line_in_a_sampled_span_carries_its_ids_and_its_pipeline() {
        let (url, _requests) = data_avalanche_testkit::otlp_collector();
        let (buf, logger) = correlated_lines(Some(url));
        logger.traces.shutdown();
        let inside = line(&buf, "in the commit");
        let (trace, span) = (inside["trace_id"].as_str(), inside["span_id"].as_str());
        assert_eq!(trace.map(str::len), Some(32), "{inside}");
        assert_eq!(span.map(str::len), Some(16), "{inside}");
        assert_eq!(inside["pipeline"], "orders");
        let named = line(&buf, "naming its own");
        assert_eq!(named["pipeline"], "named");
        assert_eq!(named["trace_id"].as_str(), trace, "the same trace");
        assert_ne!(named["span_id"].as_str(), span, "the flush, not the commit");
        let outside = line(&buf, "outside");
        assert!(outside.get("trace_id").is_none(), "{outside}");
        assert!(outside.get("pipeline").is_none(), "{outside}");
    }

    /// Without an endpoint nothing is sampled: no ids, but the `pipeline` still.
    #[test]
    fn without_traces_a_json_line_carries_its_pipeline_but_no_ids() {
        let (buf, _logger) = correlated_lines(None);
        let inside = line(&buf, "in the commit");
        assert!(inside.get("trace_id").is_none(), "{inside}");
        assert!(inside.get("span_id").is_none(), "{inside}");
        assert_eq!(inside["pipeline"], "orders");
    }

    /// DA-OBS-6: the text logs carry no escape sequences unless they are in colour.
    #[test]
    fn a_text_log_is_in_colour_only_when_asked() {
        for (ansi, format) in [
            (false, LogFormat::Compact),
            (false, LogFormat::Pretty),
            (true, LogFormat::Compact),
        ] {
            let buf = Buf::default();
            let (dispatch, _logger) = build(
                &log("info", format),
                "n1",
                &args(None, None),
                buf.clone(),
                ansi,
            )
            .unwrap();
            tracing::dispatcher::with_default(&dispatch, || {
                tracing::warn!(code = "X", "coloured?")
            });
            let text = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
            assert_eq!(text.contains("\x1b["), ansi, "{format}: {text:?}");
        }
    }

    /// Observability research §4: a JSON line reads `timestamp`, `level` (in lower case),
    /// `message`, the event's own fields by name (the spans' `pipeline` among them, a field named
    /// like a key of the line's own as `field.<name>`), then `target`, `span`, `spans` and the
    /// ids; values as the format wrote them.
    #[test]
    fn a_json_line_reads_timestamp_level_message_then_its_fields() {
        let line = r#"{"timestamp":"2026-12-08T10:00:00.000000Z","level":"WARN","fields":{"message":"a \"quoted\"\nline ü","zeta":1,"alpha":"a","target":"t","span":"x","big":18446744073709551615,"ratio":0.1},"target":"data_avalanche_sink_delta::sink","span":{"table":"public.a","name":"sink.commit"},"spans":[{"pipeline":"orders","name":"pipeline.flush"},{"table":"public.a","name":"sink.commit"}]}"#;
        let ids = (
            "0af7651916cd43dd8448eb211c80319c".to_owned(),
            "b7ad6b7169203331".to_owned(),
        );
        assert_eq!(
            correlated(line, Some(ids)).unwrap(),
            r#"{"timestamp":"2026-12-08T10:00:00.000000Z","level":"warn","message":"a \"quoted\"\nline ü","alpha":"a","big":18446744073709551615,"pipeline":"orders","ratio":0.1,"field.span":"x","field.target":"t","zeta":1,"target":"data_avalanche_sink_delta::sink","span":{"name":"sink.commit","table":"public.a"},"spans":[{"name":"pipeline.flush","pipeline":"orders"},{"name":"sink.commit","table":"public.a"}],"trace_id":"0af7651916cd43dd8448eb211c80319c","span_id":"b7ad6b7169203331"}"#
        );
    }

    /// An event without a message, outside every span, untraced: no `message`, no `pipeline`,
    /// no ids; and a line that isn't an object is left to the caller.
    #[test]
    fn a_json_line_without_a_message_or_spans_has_neither() {
        let line = r#"{"timestamp":"t","level":"INFO","fields":{"rows":3},"target":"x"}"#;
        assert_eq!(
            correlated(line, None).unwrap(),
            r#"{"timestamp":"t","level":"info","rows":3,"target":"x"}"#
        );
        assert_eq!(correlated("[1]", None), None);
    }

    #[test]
    fn colour_needs_a_terminal_and_no_no_color() {
        use std::ffi::OsStr;
        assert!(coloured(true, None));
        assert!(
            coloured(true, Some(OsStr::new(""))),
            "an empty NO_COLOR is unset"
        );
        assert!(!coloured(true, Some(OsStr::new("1"))));
        assert!(!coloured(false, None));
    }
}
