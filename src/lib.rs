use nix::sys::socket::ControlMessage;
use nix::sys::socket::ControlMessageOwned;
use nix::sys::socket::MsgFlags;
use nix::sys::socket::recvmsg;
use nix::sys::socket::sendmsg;
use std::collections::LinkedList;
use std::env;
use std::io::IoSlice;
use std::io::IoSliceMut;
use std::io::Read;
use std::io::Write;
use std::os::fd::AsRawFd;
use std::os::fd::RawFd;
use std::os::unix::net::UnixStream;
use std::sync::LazyLock;
use std::sync::Mutex;
use std::time::Duration;
use tokio::process::Command;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::broadcast;
use tokio::sync::broadcast::Receiver;
use tokio::sync::broadcast::Sender;
use tokio::time::{Instant, sleep};
use uuid::Uuid;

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
    StopConnections = 2,
    StopWorking = 3,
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

fn ack(stream: &mut UnixStream) {
    let _ = stream.write_all(CONTINUE_MSG);
}

pub async fn migrate() {
    let deadline = Instant::now() + Duration::from_secs(5);

    let mut stream = loop {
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

    Store::recv_store(&mut stream);
    ack(&mut stream);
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
        Ok((mut stream, _addr)) => {
            Store::send_store(&mut stream);
            let mut buf = [0_u8; CONTINUE_MSG.len()];
            let _res = stream.read_exact(&mut buf);
            println!(
                "Received the meessage: {}",
                String::from_utf8(buf.to_vec()).unwrap()
            );
        }
        Err(_) => {
            eprintln!("Can't establish connection with new proxy process");
        }
    }

    let _ = LibSignal::send_signal(LibCommand::StopConnections);

    std::fs::remove_file(get_socket_dir()).unwrap();
    Ok(())
}

type SnapshotVersion = u64;
type SnapshotId = uuid::Uuid;

#[derive(Debug, Clone)]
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

#[derive(Debug, Clone)]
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
const STORE_SEND_MSG: &[u8; 40] = b"Requires sending some data or won't work";
const CONTINUE_MSG: &[u8; 8] = b"continue";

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
    fn get(id: SnapshotId) -> Option<Vec<u8>>;
    fn modify<F: FnOnce(&mut Snapshot)>(id: SnapshotId, f: F);
}

impl Store {
    fn send_store(stream: &mut UnixStream) {
        let store = &*STORE;
        let store = store.lock().unwrap();
        let snapshots = store.len();

        let _res = stream.write_all(&snapshots.to_ne_bytes());

        let stream_fd = stream.as_raw_fd();
        for snapshot in store.iter() {
            let mut fds = [0; 2];
            fds[0] = snapshot.stream_pair.downstream;
            fds[1] = snapshot.stream_pair.upstream;
            let control = [ControlMessage::ScmRights(&fds)];

            let sent = sendmsg::<()>(
                stream_fd,
                &[IoSlice::new(STORE_SEND_MSG)],
                &control,
                MsgFlags::empty(),
                None,
            );

            match sent {
                Ok(val) => println!("{} bytes were written", val),
                Err(err) => println!("Following error: {}", err),
            };
        }

        for snapshot in store.iter() {
            let _res = stream.write_all(&snapshot.id.into_bytes());
            let _res = stream.write_all(&snapshot.version.to_ne_bytes());
            let _res = stream.write_all(&snapshot.data.len().to_ne_bytes());
            let _res = stream.write_all(&snapshot.data);
        }
    }

    fn recv_store(stream: &mut UnixStream) {
        let mut buf = [0_u8; (usize::BITS / 8) as usize];
        let _res = stream.read_exact(&mut buf);
        let n_snapshots = usize::from_ne_bytes(buf);

        let stream_fd = stream.as_raw_fd();
        let mut i = 0;
        while i < n_snapshots {
            let mut buf = [0_u8; STORE_SEND_MSG.len()];
            let flags = MsgFlags::empty();
            let mut iov = [IoSliceMut::new(&mut buf)];
            let mut cmsg = nix::cmsg_space!([RawFd; 2]);

            let msg = recvmsg::<()>(stream_fd, &mut iov, Some(&mut cmsg), flags).unwrap();
            let mut cmsgs = msg.cmsgs().unwrap();

            match cmsgs.next() {
                Some(ControlMessageOwned::ScmRights(fds)) => {
                    if fds.len() != 2 {
                        panic!("Not enough file descriptors");
                    }
                    let stream_pair = StreamPair::new(0, 0);
                    let mut snapshot = Snapshot::new(0, stream_pair, vec![]);
                    snapshot.stream_pair.downstream = fds[0];
                    snapshot.stream_pair.upstream = fds[1];
                    let _ = Store::add(snapshot);
                }
                _ => eprintln!("This should not happen"),
            };
            i += 1;
        }

        let store = &*STORE;
        let mut store = store.lock().unwrap();

        for snapshot in store.iter_mut() {
            let mut id = [0_u8; 16];
            let _res = stream.read_exact(&mut id);
            let id = SnapshotId::from_bytes(id);

            let mut version = [0_u8; (SnapshotVersion::BITS / 8) as usize];
            let _res = stream.read_exact(&mut version);
            let version = SnapshotVersion::from_ne_bytes(version);

            let mut data_len = [0_u8; (usize::BITS / 8) as usize];
            let _res = stream.read_exact(&mut data_len);
            let data_len = usize::from_ne_bytes(data_len);

            let mut data: Vec<u8> = Vec::with_capacity(data_len);
            data.resize(data_len, 0);
            let _res = stream.read_exact(&mut data);

            snapshot.id = id;
            snapshot.version = version;
            snapshot.data = data;
        }
    }

    pub async fn execute<F, Fut>(f: F)
    where
        F: Fn(&mut Snapshot) -> Fut,
        Fut: Future<Output = ()>,
    {
        let store = &*STORE;
        let mut store = store.lock().unwrap();
        for snapshot in store.iter_mut() {
            f(snapshot).await;
        }
    }

    pub fn get_snapshots() -> LinkedList<Snapshot> {
        let store = &*STORE;
        let mut store = store.lock().unwrap();
        let snapshots = store.iter().map(|s| s.to_owned()).collect();
        store.clear();
        snapshots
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

    fn get(snapshot_id: SnapshotId) -> Option<Vec<u8>> {
        let store = &*STORE;
        let mut store = store.lock().unwrap();
        let val = store.iter_mut().find(|snapshot| snapshot.id == snapshot_id);
        match val {
            Some(snapshot) => {
                let data = snapshot.data.to_vec();
                snapshot.data.clear();
                Some(data)
            }
            _ => {
                eprintln!("The snapshot was not found!");
                None
            }
        }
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
