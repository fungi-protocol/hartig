#![allow(clippy::unwrap_used)]

use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

const TIMEOUT: Duration = Duration::from_secs(10);

struct Server(Child);

impl Server {
    fn start(addr: impl AsRef<std::ffi::OsStr>, data_dir: &Path) -> (Self, String) {
        let mut child = Command::new(env!("CARGO_BIN_EXE_hartig"))
            .env("HARTIG_ADDR", addr)
            .env("HARTIG_DATA_DIR", data_dir)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let stdout = BufReader::new(child.stdout.take().unwrap());
        let server = Self(child);
        let (first_line, received) = mpsc::channel();
        std::thread::spawn(move || {
            let mut lines = stdout.lines();
            let _ = first_line.send(lines.next());
            lines.for_each(drop);
        });
        let line = received.recv_timeout(TIMEOUT).unwrap().unwrap().unwrap();
        let listening_on = line
            .strip_prefix("hartig listening on ")
            .unwrap()
            .to_owned();
        (server, listening_on)
    }

    fn terminate(mut self) -> ExitStatus {
        let pid = self.0.id().to_string();
        assert!(
            Command::new("kill")
                .args(["-TERM", &pid])
                .status()
                .unwrap()
                .success()
        );
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if let Some(status) = self.0.try_wait().unwrap() {
                return status;
            }
            assert!(Instant::now() < deadline, "hartig did not stop on SIGTERM");
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn get(mut stream: impl Read + Write) -> String {
    stream
        .write_all(b"GET /unknown HTTP/1.1\r\nHost: hartig\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    response
}

#[test]
fn unix_socket_is_served_and_removed_on_sigterm() {
    let dir = std::env::temp_dir().join(format!("hartig-listen-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let socket: PathBuf = dir.join("h.sock");

    for _ in 0..2 {
        let (server, listening_on) = Server::start(&socket, &dir.join("data"));
        assert_eq!(listening_on, socket.to_str().unwrap());
        let response = get(std::os::unix::net::UnixStream::connect(&socket).unwrap());
        assert!(response.starts_with("HTTP/1.1 404"), "{response}");

        assert!(server.terminate().success());
        assert!(!socket.exists(), "socket left behind after SIGTERM");
    }

    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn tcp_prints_the_bound_port() {
    let dir = std::env::temp_dir().join(format!("hartig-tcp-{}", std::process::id()));
    let (server, listening_on) = Server::start("127.0.0.1:0", &dir);
    assert!(!listening_on.ends_with(":0"), "{listening_on}");
    let response = get(std::net::TcpStream::connect(&listening_on).unwrap());
    assert!(response.starts_with("HTTP/1.1 404"), "{response}");

    drop(server);
    std::fs::remove_dir_all(&dir).unwrap();
}
