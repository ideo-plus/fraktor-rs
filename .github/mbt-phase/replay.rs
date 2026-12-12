// SPDX-License-Identifier: Apache-2.0
use std::{
    cell::RefCell,
    ffi::OsStr,
    hash::{DefaultHasher, Hash, Hasher},
    fs::OpenOptions,
    io::Write,
    sync::atomic::{AtomicU64, Ordering},
    time::{Instant, SystemTime, UNIX_EPOCH},
};

#[repr(C)]
struct Timespec {
    seconds: std::ffi::c_long,
    nanos: std::ffi::c_long,
}

unsafe extern "C" {
    fn clock_gettime(clock: std::ffi::c_int, value: *mut Timespec) -> std::ffi::c_int;
}

#[cfg(target_os = "macos")]
const THREAD_CLOCK: std::ffi::c_int = 16;
#[cfg(target_os = "linux")]
const THREAD_CLOCK: std::ffi::c_int = 3;

fn thread_cpu_ns() -> u64 {
    let mut value = Timespec { seconds: 0, nanos: 0 };
    assert_eq!(unsafe { clock_gettime(THREAD_CLOCK, &mut value) }, 0);
    value.seconds as u64 * 1_000_000_000 + value.nanos as u64
}

pub(crate) fn next_case() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

#[derive(Default)]
pub(crate) struct Work {
    pub traces: usize,
    pub states: usize,
}

#[derive(Default)]
struct TraceOrder {
    checksum: DefaultHasher,
    count: usize,
    last: String,
}

std::thread_local! {
    static TRACE_ORDER: RefCell<Option<TraceOrder>> = const { RefCell::new(None) };
}

pub(crate) fn note_trace(file: &OsStr) {
    TRACE_ORDER.with_borrow_mut(|order| {
        if let Some(order) = order {
            let name = file.to_string_lossy();
            name.hash(&mut order.checksum);
            order.count += 1;
            order.last = name.into_owned();
        }
    });
}

pub(crate) struct Span<'a> {
    case: u64,
    name: &'a str,
    kind: &'a str,
    start_ns: u64,
    start: Instant,
    cpu_ns: u64,
}

impl<'a> Span<'a> {
    pub(crate) fn start(case: u64, name: &'a str, kind: &'a str) -> Self {
        let start_ns = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos() as u64;
        let start = Instant::now();
        let cpu_ns = thread_cpu_ns();
        emit(serde_json::json!({
            "event": "begin", "kind": kind, "case": case, "name": name, "start_ns": start_ns,
        }));
        Self { case, name, kind, start_ns, start, cpu_ns }
    }

    pub(crate) fn end(self, work: Work, ok: bool) {
        let cpu_ns = thread_cpu_ns() - self.cpu_ns;
        let wall_ns = self.start.elapsed().as_nanos() as u64;
        let order = (self.kind == "replay").then(|| TRACE_ORDER.take()).flatten();
        emit(serde_json::json!({
            "event": "end", "kind": self.kind, "case": self.case, "name": self.name,
            "start_ns": self.start_ns, "wall_ns": wall_ns, "cpu_ns": cpu_ns,
            "ok": ok, "traces": work.traces, "states": work.states,
            "visited_order": order.as_ref().map(|o| format!("{:016x}", o.checksum.finish())),
            "visited_last": order.as_ref().map(|o| o.last.as_str()),
            "files_opened": order.as_ref().map(|o| o.count),
        }));
    }
}

fn emit(value: serde_json::Value) {
    let mut log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(std::path::Path::new(&std::env::var_os("FRAKTOR_PHASE_LOG").unwrap()).join("rust.jsonl"))
        .unwrap();
    let line = format!("{value}\n");
    log.write_all(line.as_bytes()).unwrap();
}

pub(crate) fn replay(
    case: u64,
    name: &str,
    run: impl FnOnce(&mut Work) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    TRACE_ORDER.set(Some(TraceOrder::default()));
    let span = Span::start(case, name, "replay");
    let mut work = Work::default();
    let result = run(&mut work);
    span.end(work, result.is_ok());
    result
}
