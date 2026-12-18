//! Boots an epics-rs example IOC for the `#[ignore]`d tests that run against
//! one. `BSRS_EPICS_RS` names an epics-rs checkout with the examples built:
//!
//! ```text
//! cargo build --release -p ophyd-test-ioc -p mini-beamline -p sim-detector -p qsrv-ioc \
//!     --features ophyd-test-ioc/ioc,mini-beamline/ioc,sim-detector/ioc,qsrv-ioc/ioc
//! BSRS_EPICS_RS=<checkout> cargo nextest run -p bsrs --run-ignored only
//! ```
//!
//! The CA and PVA clients read their environment once per process, so a
//! process boots one IOC, on the first [`boot`], and points both clients at
//! it. Under `cargo test` that IOC is shared by every test in the binary.
//! The IOC exits with this process: its iocsh ends on stdin EOF.
//! `outage.rs` stops it and starts it again on the same ports.

use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, UdpSocket};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::{mpsc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

pub struct Booted {
    bin: String,
    example: String,
    ca: u16,
    pva: u16,
    /// Holds the IOC's stdin open; the IOC ends when it closes. `None`
    /// while stopped.
    ioc: Mutex<Option<Child>>,
}

pub static BOOTED: OnceLock<Booted> = OnceLock::new();

const READY: &str = "BSRS_EXAMPLE_IOC_READY";
const BOOT_TIMEOUT: Duration = Duration::from_secs(120);
const ATTEMPTS: usize = 16;
// Above the EPICS defaults (5064, 5075) and other well-known services.
const PORT_FLOOR: u16 = 10000;
// Room for a full detector frame over CA; the C default is 16 kB.
const MAX_ARRAY_BYTES: &str = "16000000";

/// Boot `bin` from `examples/<example>` once per process and point the CA
/// and PVA clients at it, or start it again if a test stopped it. Call it
/// before any client exists. An absolute `example` is a directory of this
/// crate's own, holding its `ioc/st.cmd`.
pub fn boot(bin: &str, example: &str) {
    let booted = BOOTED.get_or_init(|| start(bin, example));
    assert_eq!(
        booted.bin, bin,
        "one example IOC per test binary: the clients read their environment once"
    );
    let mut ioc = booted.lock();
    if ioc.is_none() {
        *ioc = Some(booted.start_again());
    }
}

impl Booted {
    pub fn lock(&self) -> MutexGuard<'_, Option<Child>> {
        self.ioc.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The IOC on the ports the clients were pointed at, which the one
    /// stopped may hold for a moment yet.
    pub fn start_again(&self) -> Child {
        for _ in 0..ATTEMPTS {
            if let Some(ioc) = try_start(&self.bin, &self.example, self.ca, self.pva) {
                return ioc;
            }
            std::thread::sleep(Duration::from_millis(250));
        }
        panic!(
            "{} could not bind ports {}/{} again",
            self.bin, self.ca, self.pva
        );
    }
}

fn start(bin: &str, example: &str) -> Booted {
    for _ in 0..ATTEMPTS {
        let (ca, pva) = free_ports();
        if let Some(ioc) = try_start(bin, example, ca, pva) {
            // SAFETY: every test in a binary that boots an IOC calls `boot`
            // first, and `get_or_init` holds the others until this returns.
            unsafe {
                std::env::set_var("EPICS_CA_NAME_SERVERS", format!("127.0.0.1:{ca}"));
                std::env::set_var("EPICS_CA_ADDR_LIST", "");
                std::env::set_var("EPICS_CA_AUTO_ADDR_LIST", "NO");
                std::env::set_var("EPICS_CA_MAX_ARRAY_BYTES", MAX_ARRAY_BYTES);
                std::env::set_var("EPICS_PVA_NAME_SERVERS", format!("127.0.0.1:{pva}"));
                std::env::set_var("EPICS_PVA_ADDR_LIST", "");
                std::env::set_var("EPICS_PVA_AUTO_ADDR_LIST", "NO");
            }
            return Booted {
                bin: bin.to_string(),
                example: example.to_string(),
                ca,
                pva,
                ioc: Mutex::new(Some(ioc)),
            };
        }
    }
    panic!("{bin} lost its port {ATTEMPTS} times in a row");
}

/// A CA port free on TCP and UDP and a distinct PVA port free on TCP, both
/// below [`ephemeral_start`]. A hint only: the IOC's bind is the verdict.
pub fn free_ports() -> (u16, u16) {
    let ports = PORT_FLOOR..ephemeral_start();
    assert!(!ports.is_empty(), "no ports between {ports:?}");
    let pick = || {
        let n = RandomState::new().hash_one(());
        ports.start + (n % ports.len() as u64) as u16
    };
    loop {
        let (ca, pva) = (pick(), pick());
        if ca != pva
            && TcpListener::bind(("0.0.0.0", ca)).is_ok()
            && UdpSocket::bind(("0.0.0.0", ca)).is_ok()
            && TcpListener::bind(("0.0.0.0", pva)).is_ok()
        {
            return (ca, pva);
        }
    }
}

/// The first port the kernel hands out by itself. The IOC's ports lie below
/// it, so no socket bound to port 0, nor a connect to the stopped IOC, can
/// take one while an outage test has the IOC down.
pub fn ephemeral_start() -> u16 {
    std::fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range")
        .ok()
        .and_then(|range| range.split_whitespace().next()?.parse().ok())
        // Linux's default; macOS and Windows start at 49152.
        .unwrap_or(32768)
}

/// Boot `bin` on CA port `ca` and PVA port `pva`. `None` only when the IOC
/// reports that one of the two was taken; it is then gone.
pub fn try_start(bin: &str, example: &str, ca: u16, pva: u16) -> Option<Child> {
    let root = PathBuf::from(
        std::env::var_os("BSRS_EPICS_RS")
            .expect("BSRS_EPICS_RS names an epics-rs checkout with the example IOCs built"),
    );
    let exe = root.join("target/release").join(bin);
    let (reader, writer) = std::io::pipe().expect("a pipe");
    let mut child = Command::new(&exe)
        .arg("ioc/st.cmd")
        .current_dir(root.join("examples").join(example))
        .env("EPICS_CAS_SERVER_PORT", ca.to_string())
        .env("EPICS_PVAS_SERVER_PORT", pva.to_string())
        .env("EPICS_CAS_BEACON_ADDR_LIST", "127.0.0.1:1")
        .env("EPICS_CAS_AUTO_BEACON_ADDR_LIST", "NO")
        // A new server's beacon pokes every PVA client on the host into a
        // fast search before its name server is up, which then holds its
        // first searches back past the connect timeout.
        .env("EPICS_PVAS_BEACON_ADDR_LIST", "127.0.0.1:1")
        .env("EPICS_PVAS_AUTO_BEACON_ADDR_LIST", "NO")
        .env("EPICS_CA_MAX_ARRAY_BYTES", MAX_ARRAY_BYTES)
        // The IOC's own links must not search the LAN, where another IOC may
        // serve the same names.
        .env("EPICS_CA_ADDR_LIST", format!("127.0.0.1:{ca}"))
        .env("EPICS_CA_AUTO_ADDR_LIST", "NO")
        .env("EPICS_PVA_ADDR_LIST", format!("127.0.0.1:{pva}"))
        .env("EPICS_PVA_AUTO_ADDR_LIST", "NO")
        .env_remove("EPICS_CA_NAME_SERVERS")
        .env_remove("EPICS_PVA_NAME_SERVERS")
        .stdin(Stdio::piped())
        // One pipe, so a port warning is read before the marker it precedes.
        .stdout(writer.try_clone().expect("a pipe"))
        .stderr(writer)
        .spawn()
        .unwrap_or_else(|e| panic!("spawn {}: {e}", exe.display()));
    // The shell reads this only once both servers are bound.
    let stdin = child.stdin.as_mut().expect("piped stdin");
    writeln!(stdin, "echo {READY}").expect("write to the IOC's stdin");

    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let mut log = String::new();
        let mut lines = BufReader::new(reader).lines();
        for line in lines.by_ref() {
            let Ok(line) = line else { break };
            log.push_str(&line);
            log.push('\n');
            if line.ends_with(READY) && !line.contains("echo") {
                let _ = tx.send((true, std::mem::take(&mut log)));
                // Drained to the end: a full pipe would stall the IOC.
                lines.for_each(drop);
                return;
            }
        }
        let _ = tx.send((false, log));
    });

    let (ready, log) = match rx.recv_timeout(BOOT_TIMEOUT) {
        Ok(verdict) => verdict,
        Err(_) => {
            let _ = child.kill();
            panic!("{bin} did not reach its shell in {BOOT_TIMEOUT:?}");
        }
    };
    // The bind address is EPICS_CAS_INTF_ADDR_LIST's, which the caller sets.
    let ca_port = format!(":{ca}");
    let ca_udp_taken = log.lines().any(|l| {
        l.contains("AddrInUse")
            && l.split("UDP search responder bind ").skip(1).any(|bind| {
                bind.split_once('"')
                    .is_some_and(|(a, _)| a.ends_with(&ca_port))
            })
    });
    let ca_tcp_taken = log.contains("Configured TCP port was unavailable");
    let pva_taken = log.contains(&format!("unable to bind port {pva},"));
    if ready && !ca_tcp_taken && !pva_taken {
        return Some(child);
    }
    let _ = child.kill();
    let status = child.wait().expect("reap the IOC");
    if ca_udp_taken || ca_tcp_taken || pva_taken {
        return None;
    }
    panic!("{bin} exited before its shell ({status}):\n{log}");
}
