//! Opens stores whose stored bytes carry a valid checksum but damaged counts
//! or page numbers. Its own test binary, because it installs an allocator.
//!
//! A damaged derived object is skipped and rebuilt from the log, a damaged
//! manifest is an error, and neither reserves memory the bytes cannot fill.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use mikura::{
    EvaluateRequest, Hop, LocalCompute, LocalObjectServer, ObjectBackend, ObjectRecord, ObjectSet,
    PropertyAcl, ServingBudget, Store,
};

/// Far above what these stores need and far below what a damaged count asks.
const ALLOCATION_LIMIT: usize = 16 << 20;

/// Records each thread's largest request. The system may grant an oversized
/// reservation nobody touches, so success alone proves nothing.
struct Recording;

thread_local!(static LARGEST: Cell<usize> = const { Cell::new(0) });

fn record(size: usize) {
    LARGEST.with(|largest| largest.set(largest.get().max(size)));
}

// SAFETY: every call is forwarded to `System` unchanged.
unsafe impl GlobalAlloc for Recording {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record(layout.size());
        System.alloc(layout)
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record(layout.size());
        System.alloc_zeroed(layout)
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        record(size);
        System.realloc(ptr, layout, size)
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        System.dealloc(ptr, layout);
    }
}

#[global_allocator]
static ALLOCATOR: Recording = Recording;

/// Runs `body` and returns its result with the largest single allocation.
fn measured<T>(body: impl FnOnce() -> T) -> (T, usize) {
    LARGEST.set(0);
    let out = body();
    (out, LARGEST.get())
}

const NS: &str = "ns";
const PAGE: usize = 4096;
/// A count no input here can hold.
const MANY: u32 = u32::MAX;

struct Dir(PathBuf);

impl Dir {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "mikura-damaged-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn log(&self) -> PathBuf {
        self.0.join("objects.mikura")
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn beside(log: &Path, suffix: &str) -> PathBuf {
    PathBuf::from(format!("{}{suffix}", log.display()))
}

fn item(kind: &str, key: &str, props: &[(&str, &str)]) -> ObjectRecord {
    ObjectRecord {
        gen: 0,
        namespace: NS.into(),
        kind: kind.into(),
        key: key.into(),
        hidden: false,
        action_id: None,
        props: props
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect(),
        schema_version: 1,
        source_version: 0,
    }
}

fn number(store: &Store, key: &str) -> Option<String> {
    let loaded = store.load(NS, "Item", key, &PropertyAcl::allow_all());
    loaded.unwrap().props.get("n").cloned()
}

/// An object namespace holding a checkpointed store, and the two local files
/// a machine without any local projection needs to open it.
struct Remote {
    server: LocalObjectServer,
    origin: Dir,
}

impl Remote {
    fn new() -> Self {
        let server = LocalObjectServer::start().unwrap();
        let origin = Dir::new();
        let backend = ObjectBackend::http(server.endpoint(), None).unwrap();
        let mut store = Store::create_with(&origin.log(), backend).unwrap();
        store.append(item("Item", "a", &[("n", "1")])).unwrap();
        store.append(item("Item", "b", &[("n", "2")])).unwrap();
        store.checkpoint().unwrap();
        Self { server, origin }
    }

    fn call(&self, method: &str, path: &str, body: &[u8]) -> Vec<u8> {
        let host = self.server.endpoint().replace("http://", "");
        let mut stream = TcpStream::connect(&host).unwrap();
        write!(
            stream,
            "{method} /{path} HTTP/1.1\r\nHost: {host}\r\nContent-Length: {}\r\n\r\n",
            body.len()
        )
        .unwrap();
        stream.write_all(body).unwrap();
        let mut reply = Vec::new();
        stream.read_to_end(&mut reply).unwrap();
        assert!(reply.starts_with(b"HTTP/1.1 20"), "{method} {path}");
        let head = reply.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
        reply.split_off(head + 4)
    }

    /// Replaces every object whose key starts with `kind`.
    fn damage(&self, kind: &str, bytes: &[u8]) {
        let names = String::from_utf8(self.call("GET", "?list=1", b"")).unwrap();
        let named: Vec<_> = names.lines().filter(|key| key.starts_with(kind)).collect();
        assert!(!named.is_empty(), "no {kind} object in {names}");
        for key in named {
            self.call("DELETE", key, b"");
            self.call("PUT", key, bytes);
        }
    }

    fn open_elsewhere(&self) -> (Result<Store, String>, usize, Dir) {
        let dir = Dir::new();
        for suffix in ["", ".obj"] {
            std::fs::copy(
                beside(&self.origin.log(), suffix),
                beside(&dir.log(), suffix),
            )
            .unwrap();
        }
        let (store, largest) = measured(|| Store::open(&dir.log()));
        (store, largest, dir)
    }
}

/// Little-endian fields, as every format here stores them.
#[derive(Clone)]
struct Bytes(Vec<u8>);

impl Bytes {
    fn new(magic: &[u8]) -> Self {
        Self(magic.to_vec())
    }

    fn u32s(mut self, values: &[u32]) -> Self {
        for value in values {
            self.0.extend_from_slice(&value.to_le_bytes());
        }
        self
    }

    fn raw(mut self, bytes: &[u8]) -> Self {
        self.0.extend_from_slice(bytes);
        self
    }

    fn str(self, value: &str) -> Self {
        let len = u16::try_from(value.len()).unwrap();
        self.raw(&len.to_le_bytes()).raw(value.as_bytes())
    }

    fn crc_last(self) -> Vec<u8> {
        let crc = crc32fast::hash(&self.0);
        self.u32s(&[crc]).0
    }

    fn crc_first(self) -> Vec<u8> {
        Self::new(&crc32fast::hash(&self.0).to_le_bytes())
            .raw(&self.0)
            .0
    }
}

fn joins(body: impl Fn(Bytes) -> Bytes) -> Vec<u8> {
    body(Bytes::new(mikura::JOIN_FORMAT).u32s(&[1])).crc_last()
}

/// A checkpoint of no namespaces, so `body` starts at its action commits.
fn checkpoint(body: impl Fn(Bytes) -> Bytes) -> Vec<u8> {
    body(Bytes::new(mikura::CHECKPOINT_FORMAT).u32s(&[1, 0])).crc_last()
}

/// Two pages: a superblock naming `identity_hash`, and `directory`.
fn paged(identity_hash: [u32; 2], directory: Bytes) -> Vec<u8> {
    let len = u32::try_from(directory.0.len()).unwrap();
    let superblock = Bytes::new(mikura::JOIN_FORMAT_PAGED)
        .u32s(&[1, 2])
        .u32s(&identity_hash)
        .u32s(&[1, len]);
    [superblock, directory]
        .into_iter()
        .flat_map(|page| seal_page(page.0))
        .collect()
}

fn seal_page(mut page: Vec<u8>) -> Vec<u8> {
    page.resize(PAGE - 4, 0);
    Bytes(page).crc_last()
}

/// A directory of one unnamed namespace, up to its list of kinds.
fn namespace(id: u32, interned: u32) -> Bytes {
    Bytes::new(&[])
        .u32s(&[1])
        .str("")
        .u32s(&[id, interned, 0, 0, 0])
}

fn damaged_projections() -> Vec<(&'static str, Vec<u8>)> {
    let no_hash = [0, 0];
    vec![
        ("namespaces", joins(|b| b.u32s(&[MANY]))),
        ("strings", joins(|b| b.u32s(&[1]).str("n").u32s(&[MANY]))),
        (
            "pairs",
            joins(|b| {
                b.u32s(&[1])
                    .str("n")
                    .u32s(&[0, 1, 0, 0, 1, 0])
                    .raw(&[0])
                    .u32s(&[MANY])
            }),
        ),
        (
            "measure parents",
            joins(|b| {
                b.u32s(&[1])
                    .str("n")
                    .u32s(&[1])
                    .str("")
                    .u32s(&[0, 1, 0, 0, 0, MANY])
            }),
        ),
        ("schema versions", joins(|b| b.u32s(&[0, MANY]))),
        (
            "paged namespace id",
            paged(no_hash, namespace(MANY, 0).u32s(&[0; 5])),
        ),
        (
            "paged strings",
            paged(no_hash, namespace(0, MANY).u32s(&[0; 5])),
        ),
        ("paged kinds", paged(no_hash, namespace(0, 0).u32s(&[MANY]))),
        (
            "paged properties",
            paged(no_hash, namespace(0, 0).u32s(&[0, MANY])),
        ),
        (
            "paged amounts",
            paged(no_hash, namespace(0, 0).u32s(&[0, 0, MANY])),
        ),
        (
            "paged rollups",
            paged(no_hash, namespace(0, 0).u32s(&[0, 0, 0, MANY])),
        ),
        (
            "paged declared sums",
            paged(no_hash, namespace(0, 0).u32s(&[0, 0, 0, 0, MANY])),
        ),
        (
            "paged keys",
            paged(
                no_hash,
                namespace(0, 0).u32s(&[1, 0, 0, 0, MANY, 0, 0, 0, 0]),
            ),
        ),
        (
            "paged identity page",
            paged(
                [MANY, MANY],
                namespace(0, 0).u32s(&[1, 0, 1, 1, 1, 0, 0, 0, 0]),
            ),
        ),
    ]
}

fn damaged_checkpoints() -> Vec<(&'static str, Vec<u8>)> {
    let action = |b: Bytes| {
        b.u32s(&[1])
            .str("")
            .str("")
            .str("")
            .str("")
            .raw(&[0; 8])
            .raw(&[0, 0])
    };
    vec![
        ("actions", checkpoint(|b| b.u32s(&[MANY]))),
        ("action properties", checkpoint(|b| action(b).u32s(&[MANY]))),
        ("action members", checkpoint(|b| action(b).u32s(&[0, MANY]))),
        ("schema kinds", checkpoint(|b| b.u32s(&[0, MANY]))),
        (
            "schema rows",
            checkpoint(|b| b.u32s(&[0, 1]).str("").str("").u32s(&[MANY])),
        ),
    ]
}

/// The failing case names of `cases`, so one run reports all of them.
fn failures(
    cases: Vec<(&'static str, Vec<u8>)>,
    check: impl Fn(&[u8]) -> Result<(), String> + std::panic::RefUnwindSafe,
) -> Vec<String> {
    let run = |bytes: &[u8]| {
        std::panic::catch_unwind(|| check(bytes)).unwrap_or_else(|_| Err("panicked".into()))
    };
    cases
        .iter()
        .filter_map(|(name, bytes)| run(bytes).err().map(|error| format!("{name}: {error}")))
        .collect()
}

fn within_limit(largest: usize) -> Result<(), String> {
    if largest < ALLOCATION_LIMIT {
        Ok(())
    } else {
        Err(format!("asked for {largest} bytes at once"))
    }
}

/// Leaves only `damaged` to open from; the other derived object is unusable.
fn rebuilds_from_the_log(kind: &str, other: &str, damaged: &[u8]) -> Result<(), String> {
    let remote = Remote::new();
    remote.damage(kind, damaged);
    remote.damage(other, b"unusable");
    let (store, largest, _dir) = remote.open_elsewhere();
    let store = store?;
    assert_eq!(number(&store, "a").as_deref(), Some("1"));
    assert_eq!(number(&store, "b").as_deref(), Some("2"));
    within_limit(largest)
}

#[test]
fn a_damaged_projection_object_is_rebuilt_from_the_log() {
    let failed = failures(damaged_projections(), |bytes| {
        rebuilds_from_the_log("proj", "ckpt", bytes)
    });
    assert!(failed.is_empty(), "{failed:#?}");
}

#[test]
fn a_damaged_checkpoint_object_is_rebuilt_from_the_log() {
    let failed = failures(damaged_checkpoints(), |bytes| {
        rebuilds_from_the_log("ckpt", "proj", bytes)
    });
    assert!(failed.is_empty(), "{failed:#?}");
}

#[test]
fn a_damaged_manifest_object_is_an_error() {
    let damaged = Bytes::new(mikura::MANIFEST_FORMAT)
        .raw(&[0; 8])
        .u32s(&[2])
        .raw(&[2])
        .u32s(&[MANY])
        .crc_first();
    let remote = Remote::new();
    remote.damage("manifest.", &damaged);
    let (store, largest, _dir) = remote.open_elsewhere();
    assert!(store.is_err());
    assert_eq!(within_limit(largest), Ok(()));
}

/// The first request opening makes is a listing; its reply announces 128 GiB
/// and carries five bytes.
#[test]
fn an_object_reply_reserves_only_what_arrives() {
    let remote = Remote::new();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let locator = beside(&remote.origin.log(), ".obj");
    let text = std::fs::read_to_string(&locator).unwrap();
    let moved = text.replace(&remote.server.endpoint(), &endpoint);
    assert_ne!(moved, text, "the locator must name the endpoint");
    std::fs::write(&locator, moved).unwrap();
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let _ = stream.read(&mut [0; 1024]);
        let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 137438953472\r\n\r\nhello");
    });

    let (opened, largest, _dir) = remote.open_elsewhere();
    server.join().unwrap();
    let error = opened.err().expect("a cut-off listing must not open");
    assert!(error.contains("unavailable"), "{error}");
    within_limit(largest).unwrap();
}

/// Serving reads pages on demand, so damage surfaces in a query, not at open.
#[test]
fn a_damaged_paged_sidecar_never_panics_while_serving() {
    let dir = Dir::new();
    let log = dir.log();
    let budget = || ServingBudget::from_bytes(64 * PAGE).unwrap();
    let mut store = Store::create(&log).unwrap();
    store.append(item("Order", "o1", &[("n", "1")])).unwrap();
    for (key, amount) in [("l1", "3"), ("l2", "4")] {
        let props = [("order", "o1"), ("amount", amount)];
        store.append(item("Line", key, &props)).unwrap();
    }
    store.checkpoint().unwrap();
    drop(store);
    drop(Store::open_with_serving_budget(&log, budget()).unwrap());

    let sidecar = beside(&log, ".joins");
    let valid = std::fs::read(&sidecar).unwrap();
    assert!(valid.starts_with(mikura::JOIN_FORMAT_PAGED));
    let word = |at: usize| u32::from_le_bytes(valid[at..at + 4].try_into().unwrap()) as usize;
    let directory = word(24) * PAGE;

    // Every (start page, length) pair of the file: the identity hash, the
    // intern hash, then the page and count of each list and lookup table.
    let mut runs = vec![(16, 20)];
    let name = usize::from(u16::from_le_bytes(
        valid[directory + 4..directory + 6].try_into().unwrap(),
    ));
    let ids = directory + 6 + name;
    runs.push((ids + 12, ids + 16));
    let mut at = ids + 20;
    for key_words in [1, 2, 2, 3] {
        let entries = word(at);
        at += 4;
        for _ in 0..entries {
            let page = at + key_words * 4;
            runs.push((page, page + 8));
            at = page + 12;
        }
    }
    assert!(
        runs.len() > 4,
        "the store must have kinds and hops to serve"
    );

    let request = EvaluateRequest {
        namespace: NS.into(),
        root_kind: "Order".into(),
        hops: vec![Hop {
            far_kind: "Line".into(),
            join_property: "order".into(),
            ..Default::default()
        }],
        sum_kind: "Line".into(),
        sum_property: "amount".into(),
        ..Default::default()
    };
    let query = |store: &Store| {
        let acl = PropertyAcl::allow_all();
        let loaded = store.load(NS, "Line", "l1", &acl).is_ok();
        let sum = ObjectSet::new(LocalCompute)
            .evaluate(store, &request)
            .map(|response| response.sum_amount);
        (loaded, sum.ok())
    };
    let intact = Store::open_with_serving_budget(&log, budget()).unwrap();
    assert_eq!(query(&intact), (true, Some(7)));
    drop(intact);

    let mut failed = Vec::new();
    for (page, count) in runs {
        let mut damaged = valid.clone();
        for field in [page, count] {
            damaged[field..field + 4].copy_from_slice(&MANY.to_le_bytes());
        }
        let sealed: Vec<u8> = damaged
            .chunks(PAGE)
            .flat_map(|page| seal_page(page[..PAGE - 4].to_vec()))
            .collect();
        std::fs::write(&sidecar, sealed).unwrap();
        // A long file must not excuse a long reservation for a missing run.
        let file = std::fs::File::options().write(true).open(&sidecar);
        file.unwrap().set_len(4 * ALLOCATION_LIMIT as u64).unwrap();
        let outcome = std::panic::catch_unwind(|| {
            measured(|| Store::open_with_serving_budget(&log, budget()).map(|store| query(&store)))
        });
        match outcome {
            Err(_) => failed.push(format!("field {page}: panicked")),
            Ok((_, largest)) => {
                if let Err(error) = within_limit(largest) {
                    failed.push(format!("field {page}: {error}"));
                }
            }
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
}
