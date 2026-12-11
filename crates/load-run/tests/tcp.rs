//! The egress's connects (ADR-0047 decision 19): each failure classed as the
//! stand's or the harness's, only the egress knowing which step failed; and
//! every socket reset when dropped, at zero linger.

#[path = "../../command-log/tests/fixture/mod.rs"]
#[allow(unused_imports, clippy::disallowed_methods, clippy::disallowed_types)]
mod fixture;

use ascetic_ddd_load_run::sink::Journal;
use std::collections::BTreeMap;
use std::io::{self, Read};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener};

use ascetic_ddd_load_run::stand::{Connect, Egress, Route, StandConnect};
use ascetic_ddd_load_run::tcp::TcpEgress;

fn route() -> Route {
    Route {
        authority: "stand.test".to_owned(),
        endpoint: "gateway".to_owned(),
    }
}

fn connect(egress: &TcpEgress) -> Result<tokio::net::TcpStream, Connect> {
    tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()
        .unwrap()
        .block_on(egress.connect(0, &route()))
}

fn harness(c: Result<tokio::net::TcpStream, Connect>) -> &'static str {
    match c {
        Err(Connect::Harness { cannot, .. }) => cannot,
        Err(Connect::Stand(s)) => panic!("the stand's: {s:?}"),
        Ok(_) => panic!("connected"),
    }
}

/// A connect's own error, classed: the peer's refusals and the network's
/// losses the stand's; exhausted ports and anything unknown the harness's.
#[test]
fn a_connect_s_error_is_classed() {
    use io::ErrorKind::*;
    for (kind, stand) in [
        (ConnectionRefused, StandConnect::Refused),
        (ConnectionReset, StandConnect::Reset),
        (ConnectionAborted, StandConnect::Aborted),
        (TimedOut, StandConnect::TimedOut),
        (HostUnreachable, StandConnect::Unreachable),
        (NetworkUnreachable, StandConnect::Unreachable),
    ] {
        match Connect::of_connect(io::Error::from(kind)) {
            Connect::Stand(s) => assert_eq!(s, stand, "{kind:?}"),
            other => panic!("{kind:?}: {other:?}"),
        }
    }
    for (kind, cannot) in [
        (AddrNotAvailable, "egress.ports"),
        (PermissionDenied, "egress.connect"),
        (Other, "egress.connect"),
    ] {
        match Connect::of_connect(io::Error::from(kind)) {
            Connect::Harness { cannot: c, .. } => assert_eq!(c, cannot, "{kind:?}"),
            other => panic!("{kind:?}: {other:?}"),
        }
    }
}

/// An endpoint it has no address for, and a source address not this host's:
/// the harness's, nothing sent.
#[test]
fn an_unknown_endpoint_and_a_foreign_source_are_the_harness_s() {
    let none = TcpEgress::new(BTreeMap::new(), vec![None]);
    assert_eq!(harness(connect(&none)), "egress.endpoint");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    // TEST-NET-1: no host's own.
    let foreign = TcpEgress::new(
        BTreeMap::from([("gateway".to_owned(), addr)]),
        vec![Some(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1)))],
    );
    assert_eq!(harness(connect(&foreign)), "egress.local");
}

/// A port no one listens on: refused, the stand's.
#[test]
fn a_closed_port_is_refused_by_the_stand() {
    let addr = {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap()
    };
    let egress = TcpEgress::new(BTreeMap::from([("gateway".to_owned(), addr)]), vec![None]);
    match connect(&egress) {
        Err(Connect::Stand(StandConnect::Refused)) => {}
        other => panic!("{:?}", other.map(|_| ())),
    }
}

/// A connection dropped resets (decision 19): its peer reads a reset, not an
/// end — no FIN, no TIME_WAIT on the source's port.
#[test]
fn a_dropped_connection_resets() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    let egress = TcpEgress::new(BTreeMap::from([("gateway".to_owned(), addr)]), vec![None]);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()
        .unwrap();
    let stream = rt.block_on(egress.connect(0, &route())).unwrap();
    let (mut peer, _) = listener.accept().unwrap();
    drop(stream);
    let mut buf = [0u8; 16];
    let read = peer.read(&mut buf);
    assert_eq!(
        read.as_ref().map_err(io::Error::kind).err(),
        Some(io::ErrorKind::ConnectionReset),
        "{read:?}"
    );
}

/// A bound source's ports are its own; the sources the system binds share
/// the rest.
#[test]
fn a_source_s_ports() {
    let ip = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));
    let egress = TcpEgress::new(BTreeMap::new(), vec![ip, None, None]).with_ports(100);
    assert_eq!(
        (egress.ports(0), egress.ports(1), egress.ports(2)),
        (100, 50, 50)
    );
    assert_eq!(
        TcpEgress::new(BTreeMap::new(), vec![None]).ports(0),
        ascetic_ddd_load_run::tcp::PORTS
    );
    let ports = ascetic_ddd_load_run::tcp::local_ports().unwrap();
    assert!((1..=65_536).contains(&ports), "{ports}");
}

fn unfit<T: std::fmt::Debug>(r: Result<T, ascetic_ddd_load_run::stand::Unfit>) -> &'static str {
    match r {
        Err(u) => u.cannot,
        Ok(v) => panic!("fit: {v:?}"),
    }
}

/// Decision 20: an egress admits its sources and reaches each endpoint with
/// no packet sent — every source listed, the bound on addresses of their
/// own and the host's, an endpoint known and of the source's family, an
/// unbound source not routed from a bound one's address.
#[test]
fn an_egress_admits_its_sources_and_reaches_its_endpoints_with_no_packet() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let addr = listener.local_addr().unwrap();
    let at = |e: &str, a: SocketAddr| BTreeMap::from([(e.to_owned(), a)]);
    let local = |last: u8| Some(IpAddr::V4(Ipv4Addr::new(127, 0, 0, last)));
    // Fit: a bound source of its own, reaching its endpoint.
    let own = TcpEgress::new(at("gateway", addr), vec![local(2)]);
    own.admits(1).unwrap();
    own.reaches(0, "gateway").unwrap();
    // More sources than listed; one past the list.
    assert_eq!(unfit(own.admits(2)), "egress.source");
    assert_eq!(unfit(own.reaches(1, "gateway")), "egress.source");
    // Two bound to one address: one port space.
    let twice = TcpEgress::new(at("gateway", addr), vec![local(1), local(1)]);
    assert_eq!(unfit(twice.admits(2)), "egress.distinct");
    // Not the host's.
    let foreign = TcpEgress::new(
        at("gateway", addr),
        vec![Some(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1)))],
    );
    assert_eq!(unfit(foreign.admits(1)), "egress.local");
    // No address for it.
    assert_eq!(unfit(own.reaches(0, "nowhere")), "egress.endpoint");
    // A v4 source, a v6 endpoint.
    let v6 = TcpEgress::new(at("gateway", "[::1]:9".parse().unwrap()), vec![local(2)]);
    assert_eq!(unfit(v6.reaches(0, "gateway")), "egress.family");
    // An unbound source routed from the bound one's address.
    let shared = TcpEgress::new(at("gateway", addr), vec![local(1), None]);
    shared.admits(2).unwrap();
    assert_eq!(unfit(shared.reaches(1, "gateway")), "egress.shared");
    // Nothing reached the stand.
    assert_eq!(
        listener.accept().map(|_| ()).map_err(|e| e.kind()),
        Err(io::ErrorKind::WouldBlock)
    );
}

struct Declaring(&'static str);

impl ascetic_ddd_load_run::stand::Stand for Declaring {
    fn gate_bytes(&self) -> ascetic_ddd_load_run::stand::GateBytes {
        ascetic_ddd_load_run::stand::GateBytes::NONE
    }
    fn route(
        &self,
        _: &ascetic_ddd_command_log::record::Record,
        _: &ascetic_ddd_command_log::record::Rest,
    ) -> Result<Route, String> {
        Ok(route())
    }

    fn endpoints(&self, _: &ascetic_ddd_command_log::record::Header, _: u32) -> Vec<String> {
        vec![self.0.to_owned()]
    }

    fn gate(
        &self,
        _: usize,
        _: ascetic_ddd_load_run::stand::Opening<'_>,
    ) -> impl std::future::Future<
        Output = Option<Result<String, ascetic_ddd_load_run::stand::Refused>>,
    > + Send {
        std::future::ready(None)
    }
}

/// Decision 20: admission refuses an endpoint the stand declares and the
/// egress does not reach — before T0, nothing sent.
#[test]
fn admission_refuses_an_endpoint_unreached() {
    use ascetic_ddd_load_run::clock::VirtualClock;
    use ascetic_ddd_load_run::rest::{Config, RestCarrier};
    use ascetic_ddd_load_run::run::{Inadmissible, RunError, Runtimes, admitted as admit_test};
    use ascetic_ddd_load_run::source::Plan;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let runtimes = Runtimes::assumed(vec![rt.handle().clone()], 1_024);
    let mut h = fixture::header();
    h.channels.clear();
    h.calls.clear();
    let h = std::sync::Arc::new(h);
    let admitted = |declared, source: Option<IpAddr>| {
        let carrier = RestCarrier::new(
            h.clone(),
            Declaring(declared),
            TcpEgress::new(BTreeMap::from([("gateway".to_owned(), addr)]), vec![source])
                .with_ports(100),
            Config::new(ascetic_ddd_command_log::render::RunSecret::new([7; 32])),
        );
        admit_test::<VirtualClock, _>(
            Plan::assumed(h.clone(), Default::default()),
            fixture::W,
            std::sync::Arc::new(carrier),
            &runtimes,
            Journal::new(64, 0),
        )
        .map(|_| ())
    };
    admitted("gateway", None).unwrap();
    let refused = |declared, source| match admitted(declared, source) {
        Err(RunError::Inadmissible(Inadmissible::Carrier(why))) => why,
        other => panic!("{other:?}"),
    };
    let why = refused("elsewhere", None);
    assert!(why.starts_with("egress.endpoint"), "{why}");
    // A source the egress does not admit: not the host's.
    let why = refused("gateway", Some(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1))));
    assert!(why.starts_with("egress.local"), "{why}");
}

/// A stand's endpoint that never answers a connect, or fails it as given;
/// each connect future's drop counted.
struct Fake {
    fails: Option<fn() -> Connect>,
    dropped: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

struct Dropped(std::sync::Arc<std::sync::atomic::AtomicUsize>);

impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

impl Egress for Fake {
    type Io = tokio::net::TcpStream;

    fn io_bytes(&self) -> u64 {
        0
    }

    fn caps(&self, ports: usize, sources: u32) -> Vec<usize> {
        vec![ports; sources as usize]
    }

    fn total(&self) -> usize {
        self.ports(0)
    }

    fn ports(&self, _: u32) -> usize {
        100
    }

    fn admits(&self, _: u32) -> Result<(), ascetic_ddd_load_run::stand::Unfit> {
        Ok(())
    }

    fn reaches(&self, _: u32, _: &str) -> Result<(), ascetic_ddd_load_run::stand::Unfit> {
        Ok(())
    }

    fn connect(
        &self,
        _: u32,
        _: &Route,
    ) -> impl std::future::Future<Output = Result<tokio::net::TcpStream, Connect>> + Send {
        let (fails, guard) = (self.fails, Dropped(self.dropped.clone()));
        async move {
            let _guard = guard;
            match fails {
                Some(f) => Err(f()),
                None => std::future::pending().await,
            }
        }
    }
}

/// Admitted over `egress` for `sources` sources each declaring `gateway`,
/// on `live`; the probe's outcome, the root's runtime without I/O.
fn probed<E: Egress>(
    egress: E,
    sources: u32,
    live: &ascetic_ddd_load_run::live::Live,
    bound: u64,
) -> Result<ascetic_ddd_scheduler::journal::Gate, ascetic_ddd_load_run::stand::Refused> {
    use ascetic_ddd_load_run::clock::RealClock;
    use ascetic_ddd_load_run::rest::{Config, RestCarrier};
    use ascetic_ddd_load_run::run::admitted as admit_test;
    use ascetic_ddd_load_run::source::Plan;
    let mut h = fixture::header();
    h.channels.clear();
    h.calls.clear();
    h.profile.sources = sources;
    let h = std::sync::Arc::new(h);
    let carrier = RestCarrier::new(
        h.clone(),
        Declaring("gateway"),
        egress,
        Config::new(ascetic_ddd_command_log::render::RunSecret::new([7; 32])),
    );
    let admitted = admit_test::<RealClock, _>(
        Plan::assumed(h, Default::default()),
        fixture::W,
        std::sync::Arc::new(carrier),
        live.runtimes(),
        Journal::new(64, 0),
    )
    .unwrap();
    let root = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let clock = std::sync::Arc::new(RealClock::start(2_000).unwrap());
    root.block_on(ascetic_ddd_load_run::stages::probe(&admitted, clock, bound))
}

/// Decision 20: the probe connects once from each source to each endpoint it
/// declares, on the source's runtime — the root's has no I/O driver — and
/// sends nothing, each connection reset; a closed port refused by name; a
/// connect that never answers bounded, its future dropped; the harness's
/// failure named by its own.
#[test]
fn the_probe_connects_once_to_each_declared_pair_and_sends_nothing() {
    use ascetic_ddd_load_run::live::Live;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    // Each connection: what it read before its end, and how it ended.
    let stand = std::thread::spawn(move || {
        (0..2)
            .map(|_| {
                let (mut s, _) = listener.accept().unwrap();
                // A connection kept open fails the twin, never hangs it.
                s.set_read_timeout(Some(std::time::Duration::from_secs(5)))
                    .unwrap();
                let mut buf = [0u8; 64];
                match s.read(&mut buf) {
                    Ok(n) => (n, None),
                    Err(e) => (0, Some(e.kind())),
                }
            })
            .collect::<Vec<_>>()
    });
    let local = |last: u8| Some(IpAddr::V4(Ipv4Addr::new(127, 0, 0, last)));
    let live = Live::for_caps(&[100, 100]).unwrap();
    let egress = TcpEgress::new(
        BTreeMap::from([("gateway".to_owned(), addr)]),
        vec![local(2), local(3)],
    )
    .with_ports(100);
    let gate = probed(egress, 2, &live, 1_000_000).unwrap();
    assert_eq!(
        gate.name,
        ascetic_ddd_scheduler::journal::Code::Named("egress.probe".to_owned())
    );
    let seen = stand.join().unwrap();
    assert_eq!(
        seen,
        vec![(0, Some(io::ErrorKind::ConnectionReset)); 2],
        "each reset, nothing sent"
    );
    // A closed port: refused, named.
    let closed = {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap()
    };
    let one = Live::for_caps(&[100]).unwrap();
    let refused = probed(
        TcpEgress::new(BTreeMap::from([("gateway".to_owned(), closed)]), vec![None])
            .with_ports(100),
        1,
        &one,
        1_000_000,
    )
    .unwrap_err();
    assert_eq!(refused.gate, "egress.probe.s0.e0.refused");
    // Never answered: bounded, its connect dropped.
    let dropped = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let refused = probed(
        Fake {
            fails: None,
            dropped: dropped.clone(),
        },
        1,
        &one,
        50_000,
    )
    .unwrap_err();
    assert_eq!(refused.gate, "egress.probe.s0.e0.unanswered");
    assert_eq!(dropped.load(std::sync::atomic::Ordering::SeqCst), 1);
    // The harness's: named by its own.
    let refused = probed(
        Fake {
            fails: Some(|| Connect::Harness {
                cannot: "egress.ports",
                detail: "none".to_owned(),
            }),
            dropped,
        },
        1,
        &one,
        50_000,
    )
    .unwrap_err();
    assert_eq!(refused.gate, "egress.probe.s0.e0.egress_ports");
}

/// A loopback stand answering every request `200 {}`, the correlation ids it
/// read kept.
fn answering(seen: std::sync::Arc<std::sync::Mutex<Vec<String>>>) -> SocketAddr {
    answering_gated(seen, None)
}

/// The same, a run's request (one carrying a correlation id) answered only
/// once `gate` is open, or 1.5 s on: a step held in flight until a twin has
/// seen it there.
fn answering_gated(
    seen: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    gate: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
) -> SocketAddr {
    use std::io::Write;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for s in listener.incoming() {
            let Ok(mut s) = s else { return };
            let seen = seen.clone();
            let gate = gate.clone();
            std::thread::spawn(move || {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                loop {
                    let Some(end) = buf.windows(4).position(|x| x == b"\r\n\r\n") else {
                        match s.read(&mut chunk) {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                        continue;
                    };
                    let head = String::from_utf8_lossy(&buf[..end]).to_lowercase();
                    if let Some(id) = head
                        .lines()
                        .find_map(|l| l.strip_prefix("x-correlation-id:"))
                    {
                        seen.lock().unwrap().push(id.trim().to_owned());
                        if let Some(gate) = &gate {
                            use ascetic_ddd_load_run::clock::Clock as _;
                            let clock = ascetic_ddd_load_run::clock::RealClock::start(0).unwrap();
                            while !gate.load(std::sync::atomic::Ordering::Acquire)
                                && clock.now() < 1_500_000
                            {
                                std::thread::yield_now();
                            }
                        }
                    }
                    buf.drain(..end + 4);
                    if s.write_all(b"HTTP/1.1 200 X\r\ncontent-length: 2\r\n\r\n{}")
                        .is_err()
                    {
                        return;
                    }
                }
            });
        }
    });
    addr
}

/// Admitted, for the chain's twins: one source declaring `gateway` at
/// `addr`, on `live`.
fn chained(
    addr: SocketAddr,
    live: &ascetic_ddd_load_run::live::Live,
) -> (
    ascetic_ddd_load_run::run::Admitted<
        ascetic_ddd_load_run::clock::RealClock,
        ascetic_ddd_load_run::rest::RestCarrier<Declaring, TcpEgress>,
    >,
    Vec<ascetic_ddd_command_log::record::Record>,
) {
    chained_with(
        addr,
        live,
        Journal::new(37, 0).probing(std::sync::Arc::new(Probed)),
    )
}

/// The same, its journal `journal`.
fn chained_with(
    addr: SocketAddr,
    live: &ascetic_ddd_load_run::live::Live,
    journal: Journal,
) -> (
    ascetic_ddd_load_run::run::Admitted<
        ascetic_ddd_load_run::clock::RealClock,
        ascetic_ddd_load_run::rest::RestCarrier<Declaring, TcpEgress>,
    >,
    Vec<ascetic_ddd_command_log::record::Record>,
) {
    use ascetic_ddd_load_run::clock::RealClock;
    use ascetic_ddd_load_run::rest::{Config, RestCarrier};
    use ascetic_ddd_load_run::run::admitted as admit_test;
    use ascetic_ddd_load_run::source::Plan;
    let mut h = fixture::header();
    h.channels.clear();
    h.calls.clear();
    h.operations.iter_mut().for_each(|o| o.timeout = 2_000_000);
    // The judging measured at a small cap: the stage, not its length.
    h.profile.answer_cap = 4_096;
    let h = std::sync::Arc::new(h);
    let carrier = RestCarrier::new(
        h.clone(),
        Declaring("gateway"),
        TcpEgress::new(BTreeMap::from([("gateway".to_owned(), addr)]), vec![None]).with_ports(100),
        Config::new(ascetic_ddd_command_log::render::RunSecret::new([7; 32])),
    );
    let sources = usize::try_from(h.profile.sources.max(1)).unwrap_or(1);
    let admitted = admit_test::<RealClock, _>(
        Plan::assumed(
            h,
            ascetic_ddd_command_log::validate::Peaks {
                pending: 1,
                sockets: vec![1; sources],
                ..Default::default()
            },
        ),
        fixture::W,
        std::sync::Arc::new(carrier),
        live.runtimes(),
        journal,
    )
    .unwrap();
    (admitted, vec![fixture::call("read", 1, 0, 0, 0)])
}

/// A host's allocator probe whose figures are a test's.
struct Probed;

impl ascetic_ddd_load_run::sample::Probe for Probed {
    fn allocator(&self) -> &str {
        "test.probe"
    }

    fn bytes(&self) -> u64 {
        4_096
    }

    fn read(&self) -> Option<ascetic_ddd_load_run::sample::Heap> {
        Some(ascetic_ddd_load_run::sample::Heap {
            in_use: 1,
            free: 2,
            mapped: 3,
            chunks: None,
        })
    }
}

/// The wall clock now, in microseconds since the epoch.
#[expect(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "a twin's own reading of the wall"
)]
fn wall_now() -> i64 {
    let since = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    i64::try_from(since.as_micros()).unwrap()
}

/// Decision 20: the stages are a chain whose evidence is the library's — the
/// journal's header holding the gates that ran (the probe, the descriptors),
/// the judging, the namespace the gates certified, T0 no earlier than the
/// third stage's end; the stand reading the run's frames under that
/// namespace.
#[test]
fn the_stages_are_a_chain_its_evidence_the_library_s() {
    use ascetic_ddd_command_log::fills::Namespace;
    use ascetic_ddd_load_run::clock::RealClock;
    use ascetic_ddd_load_run::live::Live;
    use ascetic_ddd_load_run::run::run;
    use ascetic_ddd_load_run::source::Records;
    use ascetic_ddd_scheduler::journal::{Code, Reader};
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    // The stand holds the step's answer until the watcher below has seen the
    // step in flight: on the real clock, under load, a window of a
    // millisecond is not seen otherwise.
    let gate = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let addr = answering_gated(seen.clone(), Some(gate.clone()));
    let live = Live::for_caps(&[100]).unwrap();
    let (admitted, records) = chained(addr, &live);
    let jitter = admitted.header().profile.jitter;
    let step = records[0].step.clone();
    let root = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let stopwatch = std::sync::Arc::new(RealClock::start(2_000).unwrap());
    let (ready, gated_at) = root.block_on(async {
        let measured = admitted.measure(stopwatch.clone()).await.unwrap();
        let Ok(gated) = measured
            .gates(Namespace(7), stopwatch.clone(), 1_000_000)
            .await
        else {
            panic!("the stages refused");
        };
        let at = wall_now();
        let ready = gated.start("twin".to_owned(), || Ok(Vec::new())).unwrap();
        // The journal's channel is the one admission holds (ADR-0047
        // decision 22, K2b-7e-2b-2b): `chained` admits 37 lines behind.
        assert_eq!(ready.sink().behind(), 37);
        (ready, at)
    });
    // The loop's counts watched while it runs (K2b-7e-2b-3e-2b): a step read
    // and not ended, its attempt alive, the instant the loop sleeps until —
    // seen at one instant, which opens the stand's gate.
    let gauges = ready.gauges().clone();
    let running = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let watcher = {
        let running = running.clone();
        std::thread::spawn(move || {
            let (mut pending, mut alive, mut slept) = (0, 0, false);
            while running.load(std::sync::atomic::Ordering::Relaxed) {
                if let Some(l) = gauges.try_load() {
                    pending = pending.max(l.pending);
                    alive = alive.max(l.alive);
                    slept |= l.wakes.is_some();
                    if l.pending >= 1 && l.alive >= 1 && l.wakes.is_some() {
                        gate.store(true, std::sync::atomic::Ordering::Release);
                    }
                }
                std::thread::yield_now();
            }
            (pending, alive, slept)
        })
    };
    let ran = root
        .block_on(run(ready, Records::new(records.into_iter())))
        .unwrap();
    running.store(false, std::sync::atomic::Ordering::Relaxed);
    let (pending, alive, slept) = watcher.join().unwrap();
    assert!(
        pending >= 1 && alive >= 1,
        "the loop's counts never showed its step: {pending}, {alive}"
    );
    assert!(slept, "the loop never showed the instant it sleeps until");
    let (bytes, _) = ran.journal;
    // The run's memory sampled by its writer (version 11, K2b-7e-2b-3e): a
    // baseline first, a finish last, the loop's counts in them — the
    // carrier's sockets its own word, the run's lines all ended at its end.
    let samples: Vec<_> = Reader::new(std::io::Cursor::new(bytes.clone()))
        .unwrap()
        .map(Result::unwrap)
        .filter_map(|l| match l {
            ascetic_ddd_scheduler::journal::Line::Sample(s) => Some(*s),
            _ => None,
        })
        .collect();
    use ascetic_ddd_scheduler::journal::SampleWhy;
    assert_eq!(samples.first().map(|s| s.why), Some(SampleWhy::Baseline));
    // The baseline the real stages' start waited for, its probe read there.
    assert_eq!(
        samples.first().map(|s| s.allocator.state),
        Some(ascetic_ddd_scheduler::journal::AllocatorState::Read)
    );
    let last = samples.last().expect("the finish's sample");
    assert_eq!(last.why, SampleWhy::Finish);
    assert!(last.live.turn > 0, "{:?}", last.live);
    // The loop's last turn sleeps not: the finish carries that turn's store.
    assert_eq!(
        (
            last.live.pending,
            last.live.alive,
            last.live.past_deadline,
            last.live.wakes
        ),
        (0, 0, 0, None),
        "{:?}",
        last.live
    );
    assert!(last.live.sockets.is_some(), "{:?}", last.live);
    // The host's probe the stages gave the sampler, read at the finish.
    assert_eq!(
        (last.allocator.state, last.allocator.in_use),
        (
            ascetic_ddd_scheduler::journal::AllocatorState::Read,
            Some(1)
        ),
        "{:?}",
        last.allocator
    );
    assert!(
        matches!(
            last.process,
            ascetic_ddd_scheduler::journal::Reading::Read(_)
        ),
        "{:?}",
        last.process
    );
    let reader = Reader::new(std::io::Cursor::new(bytes)).unwrap();
    let h = reader.header().clone();
    assert_eq!(h.namespace, 7);
    let names: Vec<Code> = h.gates.iter().map(|g| g.name.clone()).collect();
    assert_eq!(
        names,
        vec![
            Code::Named("egress.probe".to_owned()),
            Code::Named("egress.descriptors".to_owned()),
        ]
    );
    assert!(h.judging.is_some());
    // Admission's evidence (version 8): the source's need, cap and events;
    // the descriptors read once the runtimes existed; the plan a test's.
    let admission = h.admission.as_ref().expect("admission's evidence");
    assert_eq!(
        admission.sources,
        vec![ascetic_ddd_scheduler::journal::SourceFit {
            source: 0,
            needed: 1,
            cap: 100,
            events: 102,
        }]
    );
    let read = admission
        .descriptors
        .as_ref()
        .expect("the descriptors read");
    assert!(read.open > 0 && read.open < read.soft, "{read:?}");
    // The plan a test's, the runtimes built for its cap (version 10).
    assert_eq!(
        admission.assumed,
        ascetic_ddd_scheduler::journal::Assumed {
            plan: true,
            ..Default::default()
        }
    );
    let t0 = h.t0.expect("T0's wall instant");
    assert!(
        t0 + i64::try_from(jitter).unwrap() >= gated_at,
        "T0 {t0} before the third stage's end {gated_at}"
    );
    assert_eq!(
        *seen.lock().unwrap(),
        vec![ascetic_ddd_command_log::render::correlation(
            Namespace(7),
            &step,
            1
        )]
    );
}

/// Decision 20: a refusal at the third stage journaled by the library — the
/// header with no T0, the gates passed before it, its fault the only line.
#[test]
fn a_barred_run_is_journaled_by_the_library() {
    use ascetic_ddd_command_log::fills::Namespace;
    use ascetic_ddd_load_run::clock::RealClock;
    use ascetic_ddd_load_run::live::Live;
    use ascetic_ddd_scheduler::journal::{Code, FaultClass, Line, Reader};
    let closed = {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap()
    };
    let live = Live::for_caps(&[100]).unwrap();
    let (admitted, _) = chained(closed, &live);
    let root = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let stopwatch = std::sync::Arc::new(RealClock::start(2_000).unwrap());
    let barred = root.block_on(async {
        let measured = admitted.measure(stopwatch.clone()).await.unwrap();
        match measured.gates(Namespace(7), stopwatch, 1_000_000).await {
            Err(barred) => barred,
            Ok(_) => panic!("a closed port passed"),
        }
    });
    assert_eq!(barred.refused().gate, "egress.probe.s0.e0.refused");
    let (bytes, _) = barred
        .journal("twin".to_owned(), || Ok(Vec::new()))
        .unwrap();
    let reader = Reader::new(std::io::Cursor::new(bytes)).unwrap();
    let h = reader.header().clone();
    assert_eq!((h.t0, h.namespace, h.gates.len()), (None, 7, 0));
    assert!(h.judging.is_some());
    assert!(h.admission.is_some_and(|a| a.sources.len() == 1));
    let lines: Vec<Line> = reader.collect::<Result<_, _>>().unwrap();
    assert_eq!(lines.len(), 1);
    assert!(
        matches!(&lines[0], Line::Fault(f) if f.class == FaultClass::Gate { name: Code::Named("egress.probe.s0.e0.refused".to_owned()) }),
        "{lines:?}"
    );
}

/// The sockets in `/proc/net/tcp` on `ip` (IPv4) in TIME_WAIT.
fn time_waits(ip: Ipv4Addr) -> usize {
    let local = format!("{:08X}", u32::from_le_bytes(ip.octets()));
    std::fs::read_to_string("/proc/net/tcp")
        .unwrap()
        .lines()
        .skip(1)
        .filter(|l| {
            let f: Vec<&str> = l.split_whitespace().collect();
            f.len() > 3 && f[1].starts_with(&local) && f[3] == "06"
        })
        .count()
}

/// Decision 19: no socket the shell closes waits in TIME_WAIT on its
/// source's address — a connection closed by its stand's `connection:
/// close`, one pooled and closed at the run's end, one censored and reset at
/// its last look: each closed at zero linger, a reset.
#[test]
fn no_socket_the_shell_closes_waits_in_time_wait() {
    use ascetic_ddd_command_log::fills::Namespace;
    use ascetic_ddd_load_run::clock::{Clock, RealClock};
    use ascetic_ddd_load_run::live::Live;
    use ascetic_ddd_load_run::rest::{Config, RestCarrier};
    use ascetic_ddd_load_run::run::{Ready, admitted as admit_test, run};
    use ascetic_ddd_load_run::sink::Lines;
    use ascetic_ddd_load_run::source::{Plan, Records};
    use std::io::Write;
    let ip = Ipv4Addr::new(127, 0, 0, 9);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let records: Vec<_> = (1..=3).map(|g| fixture::call("read", g, 0, 0, 0)).collect();
    let id =
        |i: usize| ascetic_ddd_command_log::render::correlation(Namespace(1), &records[i].step, 1);
    let (close, keep) = (id(0), id(1));
    let stand = std::thread::spawn(move || {
        let mut served = Vec::new();
        for _ in 0..3 {
            let (mut s, _) = listener.accept().unwrap();
            let (close, keep) = (close.clone(), keep.clone());
            served.push(std::thread::spawn(move || {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                while !buf.windows(4).any(|x| x == b"\r\n\r\n") {
                    match s.read(&mut chunk) {
                        Ok(0) | Err(_) => return,
                        Ok(n) => buf.extend_from_slice(&chunk[..n]),
                    }
                }
                let head = String::from_utf8_lossy(&buf).to_lowercase();
                if head.contains(&close) {
                    let _ = s.write_all(
                        b"HTTP/1.1 200 X\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}",
                    );
                } else if head.contains(&keep) {
                    let _ = s.write_all(b"HTTP/1.1 200 X\r\ncontent-length: 2\r\n\r\n{}");
                }
                // The third left unanswered. Each closed once the shell's
                // end of it went.
                let _ = s.set_read_timeout(Some(std::time::Duration::from_secs(5)));
                let _ = s.read(&mut chunk);
            }));
        }
        for t in served {
            let _ = t.join();
        }
    });
    let live = Live::for_caps(&[100]).unwrap();
    let mut h = fixture::header();
    h.channels.clear();
    h.calls.clear();
    h.operations.iter_mut().for_each(|o| o.timeout = 200_000);
    let h = std::sync::Arc::new(h);
    let carrier = RestCarrier::new(
        h.clone(),
        Declaring("gateway"),
        TcpEgress::new(
            BTreeMap::from([("gateway".to_owned(), addr)]),
            vec![Some(IpAddr::V4(ip))],
        )
        .with_ports(100),
        Config::new(ascetic_ddd_command_log::render::RunSecret::new([7; 32])),
    );
    let before = time_waits(ip);
    let sources = usize::try_from(h.profile.sources.max(1)).unwrap_or(1);
    let admitted = admit_test::<RealClock, _>(
        Plan::assumed(
            h,
            ascetic_ddd_command_log::validate::Peaks {
                pending: 3,
                sockets: vec![3; sources],
                ..Default::default()
            },
        ),
        fixture::W,
        std::sync::Arc::new(carrier),
        live.runtimes(),
        Journal::new(64, 0),
    )
    .unwrap();
    let root = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let clock = std::sync::Arc::new(RealClock::start(2_000).unwrap());
    root.block_on(run(
        Ready::assumed(admitted, clock, Lines::new(), Namespace(1)),
        Records::new(records.into_iter()),
    ))
    .unwrap();
    drop(live);
    stand.join().unwrap();
    // The closes settled in the kernel.
    let settle = RealClock::start(2_000).unwrap();
    while settle.now() < 100_000 {
        std::thread::yield_now();
    }
    assert_eq!(
        time_waits(ip),
        before,
        "a socket of the shell's in TIME_WAIT"
    );
}

/// An output of `N` bytes inline.
struct Wide<const N: usize>([u8; N]);

impl<const N: usize> std::io::Write for Wide<N> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// K2b-7e-2b-2b-2: a journal's output is held inline by its thread, which
/// states `OUT` bytes of it: an output of `OUT` bytes starts a run, opened
/// before T0; one of `OUT + 1` is refused before it is opened.
#[test]
fn an_output_wider_than_its_thread_states_is_refused() {
    use ascetic_ddd_command_log::fills::Namespace;
    use ascetic_ddd_load_run::clock::RealClock;
    use ascetic_ddd_load_run::live::Live;
    use ascetic_ddd_load_run::run::{Inadmissible, RunError};
    use ascetic_ddd_load_run::sink::OUT;
    const WIDER: usize = OUT + 1;
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let addr = answering(seen);
    let live = Live::for_caps(&[100]).unwrap();
    let root = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let gated = || {
        let (admitted, _) = chained(addr, &live);
        let stopwatch = std::sync::Arc::new(RealClock::start(2_000).unwrap());
        root.block_on(async {
            let measured = admitted.measure(stopwatch.clone()).await.unwrap();
            match measured.gates(Namespace(7), stopwatch, 1_000_000).await {
                Ok(gated) => gated,
                Err(_) => panic!("the stages refused"),
            }
        })
    };
    assert_eq!(size_of::<Wide<OUT>>(), OUT);
    // Opened before T0: a slow open is never the run's.
    let opened_at = std::cell::Cell::new(0);
    let ready = gated()
        .start("twin".to_owned(), || {
            opened_at.set(wall_now());
            // Slow, as a remote file system's open may be.
            #[expect(
                clippy::disallowed_methods,
                reason = "an open's own time, before the run's clock exists"
            )]
            std::thread::sleep(std::time::Duration::from_millis(2));
            Ok(Wide([0; OUT]))
        })
        .unwrap();
    assert!(
        opened_at.get() < ready.t0(),
        "opened at {}, T0 at {}",
        opened_at.get(),
        ready.t0()
    );
    drop(ready);
    let opened = std::cell::Cell::new(false);
    let refused = gated().start("twin".to_owned(), || {
        opened.set(true);
        Ok(Wide([0; WIDER]))
    });
    assert!(
        matches!(
            refused,
            Err(RunError::Inadmissible(Inadmissible::Output {
                size: WIDER,
                most: OUT
            }))
        ),
        "{:?}",
        refused.err()
    );
    assert!(!opened.get(), "refused before it was opened");
}

/// The kill row's period: a quarter second, so that a run killed a few
/// seconds in has samples on both sides of a kill.
const KILL_PERIOD: u64 = 250_000;

/// The kill row's child (K2b-7e-2b-3e-3b): a real run of the stages — a stand
/// answering, a step every fifth of a second for twenty seconds, its journal
/// a file sampled every [`KILL_PERIOD`] — run until its parent kills it.
/// Nothing without its parent's journal path.
#[test]
#[ignore = "the kill row's child: run by its parent alone"]
fn a_run_until_it_is_killed() {
    use ascetic_ddd_command_log::fills::Namespace;
    use ascetic_ddd_load_run::clock::RealClock;
    use ascetic_ddd_load_run::live::Live;
    use ascetic_ddd_load_run::run::run;
    use ascetic_ddd_load_run::source::Records;
    let Some(path) = std::env::var_os("KILL_ROW_JOURNAL") else {
        return;
    };
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let addr = answering(seen);
    let live = Live::for_caps(&[100]).unwrap();
    let (admitted, _) = chained_with(addr, &live, Journal::new(37, 0).sampling(KILL_PERIOD));
    let records: Vec<_> = (0..100u32)
        .map(|i| fixture::call("read", u64::from(i) + 1, 0, u64::from(i) * 200_000, 0))
        .collect();
    let root = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let stopwatch = std::sync::Arc::new(RealClock::start(2_000).unwrap());
    let ready = root.block_on(async {
        let measured = admitted.measure(stopwatch.clone()).await.unwrap();
        let Ok(gated) = measured
            .gates(Namespace(7), stopwatch.clone(), 1_000_000)
            .await
        else {
            panic!("the stages refused");
        };
        gated
            .start("kill-row".to_owned(), || std::fs::File::create(&path))
            .unwrap()
    });
    let _ = root.block_on(run(ready, Records::new(records.into_iter())));
}

/// K2b-7e-2b-3e-3b, the kill row: a real run killed at once — `SIGKILL`, at
/// three instants apart from its periods — leaves a journal whose trace has
/// its baseline first, a due sample last no older than two periods before
/// the kill, its machine lines up to the kill, no trailer; folded, it is
/// void and unreadable.
#[test]
fn a_killed_run_s_journal_holds_its_samples_up_to_the_kill() {
    use ascetic_ddd_load_run::clock::{Clock as _, RealClock};
    use ascetic_ddd_scheduler::journal::memory::{Ended, trace};
    use ascetic_ddd_scheduler::journal::{Reader, SampleWhy};
    use ascetic_ddd_scheduler::verdict::{Log, Verdict, Void, fold};
    let dir = tempfile::tempdir().unwrap();
    let clock = RealClock::start(0).unwrap();
    for (i, after) in [1_610_000u64, 2_130_000, 2_710_000].into_iter().enumerate() {
        let path = dir.path().join(format!("killed-{i}.jsonl"));
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "a_run_until_it_is_killed",
                "--ignored",
                "--test-threads=1",
            ])
            .env("KILL_ROW_JOURNAL", &path)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        // The baseline written: the run's clock started, its stages passed.
        let started = clock.now();
        while std::fs::metadata(&path).map_or(true, |m| m.len() == 0)
            || !std::fs::read(&path)
                .unwrap()
                .windows(9)
                .any(|w| w == b"{\"sample\"")
        {
            assert!(
                clock.now() - started < 60_000_000,
                "no baseline in a minute"
            );
            assert!(child.try_wait().unwrap().is_none(), "the child ended first");
            std::thread::yield_now();
        }
        let baseline = clock.now();
        while clock.now() - baseline < after {
            std::thread::yield_now();
        }
        let killed = wall_now();
        child.kill().unwrap();
        child.wait().unwrap();
        let bytes = std::fs::read(&path).unwrap();
        let t = trace(std::io::Cursor::new(&bytes)).unwrap();
        assert!(
            matches!(t.ended, Ended::Open | Ended::Cut { .. }),
            "{i}: {:?}",
            t.ended
        );
        assert_eq!(
            t.samples.first().map(|s| s.why),
            Some(SampleWhy::Baseline),
            "{i}"
        );
        let last = t.samples.last().unwrap();
        assert_eq!(last.why, SampleWhy::Due, "{i}");
        let old = killed - t.last_wall().unwrap();
        assert!(
            (0..=2 * i64::try_from(KILL_PERIOD).unwrap()).contains(&old),
            "{i}: the last sample {old} µs before the kill"
        );
        assert!(t.last_at.is_some(), "{i}: no machine line");
        let header = Reader::new(std::io::Cursor::new(&bytes))
            .unwrap()
            .header()
            .clone();
        let log = Log {
            sha256: header.log.clone(),
            records: 100,
        };
        let lines = || Reader::new(std::io::Cursor::new(&bytes)).unwrap();
        let folded = fold(&header, &log, lines(), lines());
        assert!(
            matches!(folded.verdict, Verdict::Void(Void::Unreadable(_))),
            "{i}: {:?}",
            folded.verdict
        );
    }
}
