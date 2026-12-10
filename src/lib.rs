use nix::sys::socket::CmsgIterator;
use nix::sys::socket::ControlMessage;
use nix::sys::socket::ControlMessageOwned;
use nix::sys::socket::IoSliceIterator;
use nix::sys::socket::MsgFlags;
use nix::sys::socket::recvmsg;
use nix::sys::socket::sendmsg;
use std::cmp;
use std::collections::LinkedList;
use std::env;
use std::io::IoSlice;
use std::io::IoSliceMut;
use std::os::fd::AsRawFd;
use std::os::fd::RawFd;
use std::os::unix::net::UnixStream;
use std::sync::LazyLock;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::process::Command;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::broadcast;
use tokio::sync::broadcast::Receiver;
use tokio::sync::broadcast::Sender;
use tokio::time::{Instant, sleep};
use uuid::Uuid;

const packet_size: usize = 4096;

fn get_socket_dir() -> String {
    let mut current_path = env::current_dir().expect("There was an error");

    current_path.push("tcp-migration");
    current_path.push("socket");

    current_path.display().to_string()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum LibCommand {
    StopListen = 1,
}

pub async fn wait_signal() -> Result<(), LibError> {
    let mut stream = signal(SignalKind::user_defined1()).unwrap();

    loop {
        stream.recv().await;
        println!("Got signal and performing migration");
        let _ = LibSignal::send_signal(LibCommand::StopListen);

        match launch_process().await {
            Ok(()) => return Ok(()),
            Err(LibError::LaunchError) => {
                eprintln!("There was an error launching new process");
                continue;
            }
        }
    }
}

pub async fn migrate() -> Vec<RawFd> {
    let deadline = Instant::now() + Duration::from_secs(5);

    let stream = loop {
        match UnixStream::connect(get_socket_dir()) {
            Ok(stream) => break stream,
            Err(_) => println!("[TCP_MIGRATION] can't connect to socket"),
        };
        if Instant::now() > deadline {
            panic!("[TCP_MIGRATION] Timeout, proxy never launched");
        }
        sleep(Duration::from_millis(50)).await;
    };

    println!("[TCP_MIGRATION] Nice, finally connected to proxy");

    let stream_fd = stream.as_raw_fd();

    let stream_pair = StreamPair::new(0, 0);
    let data = vec![];
    let mut snapshot = Snapshot::new(0, stream_pair, data);

    loop {
        let mut rbuf = [0u8; packet_size];
        let flags = MsgFlags::empty();
        let mut iov = [IoSliceMut::new(&mut rbuf)];
        let mut cmsg = nix::cmsg_space!([RawFd; 2]);

        let msg = recvmsg::<()>(stream.as_raw_fd(), &mut iov, Some(&mut cmsg), flags).unwrap();
        let mut cmsgs = msg.cmsgs().unwrap();

        match cmsgs.next() {
            Some(ControlMessageOwned::ScmRights(fds)) => {
                if fds.len() != 2 {
                    panic!("Not enough file descriptors");
                }

                snapshot.stream_pair.downstream = fds[0];
                snapshot.stream_pair.upstream = fds[1];
            }
            _ => println!("Normal packet"),
        };

        Store::add(snapshot);
    }
}

fn read_message(stream_fd: i32) -> Vec<i32> {
    let mut buf = [0u8; packet_size];
    let flags = MsgFlags::empty();
    let mut iov = [IoSliceMut::new(&mut buf)];
    let mut cmsg = nix::cmsg_space!([RawFd; 2]);

    let msg = recvmsg::<()>(stream_fd, &mut iov, Some(&mut cmsg), flags).unwrap();
    let mut cmsgs = msg.cmsgs().unwrap();

    let fds = match cmsgs.next() {
        Some(ControlMessageOwned::ScmRights(fds)) => fds,
        _ => vec![],
    };

    return fds;
}

pub enum LibError {
    LaunchError,
}

pub async fn launch_process() -> Result<(), LibError> {
    use std::os::unix::net::UnixListener;
    let current_path = env::current_dir().expect("There was an error");

    let mut toml_path = current_path.clone();
    toml_path.push("Cargo");
    toml_path.set_extension("toml");

    let _ = Command::new("cargo")
        .arg("run")
        .arg("-m")
        .arg(&toml_path.display().to_string())
        .arg("--bin")
        .arg("proxy")
        .arg("--")
        .arg("--migrate")
        .spawn()
        .expect("[TCP_MIGRATION] Can't launch the new process");

    let listener = UnixListener::bind(get_socket_dir()).unwrap();

    match listener.accept() {
        Ok((stream, _addr)) => Store::send_store(stream),
        Err(_) => {
            eprintln!("Can't establish connection with new proxy process");
        }
    }

    std::fs::remove_file(get_socket_dir()).unwrap();
    Ok(())
}

type SnapshotVersion = u64;
type SnapshotId = uuid::Uuid;

pub struct StreamPair {
    pub downstream: RawFd,
    pub upstream: RawFd,
}

impl StreamPair {
    pub fn new(downstream: RawFd, upstream: RawFd) -> Self {
        StreamPair {
            downstream,
            upstream,
        }
    }
}

pub struct Snapshot {
    pub id: SnapshotId,
    pub version: SnapshotVersion,
    pub stream_pair: StreamPair,
    pub data: Vec<u8>,
}

impl Snapshot {
    pub fn new(version: SnapshotVersion, stream_pair: StreamPair, data: Vec<u8>) -> Self {
        let id = Uuid::new_v4();

        Snapshot {
            id,
            version,
            stream_pair,
            data,
        }
    }
}

pub struct Store;

static STORE: LazyLock<Mutex<LinkedList<Snapshot>>> =
    LazyLock::new(|| Mutex::new(LinkedList::<Snapshot>::new()));

pub struct LibSignal;

static BROADCAST_CHAN: LazyLock<(Sender<LibCommand>, Receiver<LibCommand>)> =
    LazyLock::new(|| broadcast::channel::<LibCommand>(1));

pub trait SignalT {
    fn sub() -> Receiver<LibCommand>;
    fn send_signal(lib_command: LibCommand) -> Result<(), ()>;
    fn recv();
}

impl SignalT for LibSignal {
    fn sub() -> Receiver<LibCommand> {
        let (tx, _rx) = &*BROADCAST_CHAN;
        tx.subscribe()
    }

    fn recv() {
        todo!()
    }

    fn send_signal(lib_command: LibCommand) -> Result<(), ()> {
        let (tx, _rx) = &*BROADCAST_CHAN;
        match tx.send(lib_command) {
            Ok(_) => Ok(()),
            Err(_) => Err(()),
        }
    }
}

pub trait StoreT {
    fn add(snapshot: Snapshot) -> Result<(), ()>;
    fn remove(snapshot_id: SnapshotId) -> Option<Snapshot>;
    fn get(id: SnapshotId);
    fn modify<F: FnOnce(&mut Snapshot)>(id: SnapshotId, f: F);
}

impl Store {
    fn send_store(stream: UnixStream) {
        let store = &*STORE;
        let store = store.lock().unwrap();

        for snapshot in store.iter() {
            let mut fds = [0; 2];
            fds[0] = snapshot.stream_pair.downstream;
            fds[1] = snapshot.stream_pair.upstream;
            let control = [ControlMessage::ScmRights(&fds)];

            let mut data: Vec<u8> = vec![];
            data.extend_from_slice(&snapshot.id.into_bytes());
            data.extend_from_slice(&snapshot.version.to_ne_bytes());
            data.extend_from_slice(&snapshot.data);

            let slices = (data.len() as f64) / (packet_size as f64);
            let slices = slices.ceil() as usize;

            let mut i = 0;
            while i < slices {
                let b = packet_size * i;
                let t = packet_size * (i + 1);
                let t = cmp::min(t, data.len());
                let binary_data = IoSlice::new(&data[b..t]);
                let _sent = match i {
                    0 => sendmsg::<()>(
                        stream.as_raw_fd(),
                        &[binary_data],
                        &control,
                        MsgFlags::empty(),
                        None,
                    ),
                    _ => sendmsg::<()>(
                        stream.as_raw_fd(),
                        &[binary_data],
                        &[ControlMessage::ScmRights(&[])],
                        MsgFlags::empty(),
                        None,
                    ),
                };
                i += 1;
            }
        }
    }
}

impl StoreT for Store {
    fn add(snapshot: Snapshot) -> Result<(), ()> {
        let store = &*STORE;
        let mut store = store.lock().unwrap();
        store.push_back(snapshot);
        Ok(())
    }

    fn remove(snapshot_id: SnapshotId) -> Option<Snapshot> {
        let store = &*STORE;
        let mut store = store.lock().unwrap();
        let mut removed = store.extract_if(|snapshot| snapshot.id == snapshot_id);
        removed.next()
    }

    fn get(snapshot_id: SnapshotId) {
        todo!()
    }

    fn modify<F: FnOnce(&mut Snapshot)>(snapshot_id: SnapshotId, f: F) {
        let store = &*STORE;
        let mut store = store.lock().unwrap();
        let val = store.iter_mut().find(|snapshot| snapshot.id == snapshot_id);
        match val {
            Some(snapshot) => f(snapshot),
            _ => eprintln!("The snapshot was not found!"),
        };
    }
}
