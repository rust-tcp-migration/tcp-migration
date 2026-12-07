use nix::sys::socket::ControlMessage;
use nix::sys::socket::ControlMessageOwned;
use nix::sys::socket::MsgFlags;
use nix::sys::socket::recvmsg;
use nix::sys::socket::sendmsg;
use std::env;
use std::io::IoSlice;
use std::io::IoSliceMut;
use std::os::fd::AsRawFd;
use std::os::fd::RawFd;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::UnixListener;
use tokio::net::UnixStream;
use tokio::process::Command;
use tokio::signal::unix::{SignalKind, signal};
use tokio::time::{Instant, sleep};

fn get_socket_dir() -> String {
    let mut current_path = env::current_dir().expect("There was an error");

    current_path.push("tcp-migration");
    current_path.push("socket");

    current_path.display().to_string()
}

pub async fn wait_signal(
    stream_store: StreamPairStore,
) -> Result<(), Box<dyn std::error::Error + Send>> {
    let mut stream = signal(SignalKind::user_defined1()).unwrap();

    loop {
        let ss = Arc::clone(&stream_store);
        stream.recv().await;
        println!("Got signal and performing migration");
        launch_process(ss).await;
    }
}

pub async fn migrate() -> Vec<RawFd> {
    use std::os::unix::net::UnixStream;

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

    let mut rbuf = [0u8; 2048];
    let flags = MsgFlags::empty();
    let mut iov2 = [IoSliceMut::new(&mut rbuf)];
    let mut cmsg = nix::cmsg_space!([RawFd; 2]);

    let recv = recvmsg::<()>(stream.as_raw_fd(), &mut iov2, Some(&mut cmsg), flags).unwrap();
    let mut cmsgs = recv.cmsgs().unwrap();

    match cmsgs.next() {
        Some(ControlMessageOwned::ScmRights(fds)) => fds,
        _ => panic!("There was an error accessing fds (or maybe there aren't any!)"),
    }
}

async fn launch_process(stream_store: StreamPairStore) {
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
        Ok((stream, _addr)) => {
            let mut fds = vec![];
            {
                let store = stream_store.lock().unwrap();
                for stream_pair in store.iter() {
                    fds.push(stream_pair.downstream);
                    fds.push(stream_pair.upstream);
                }
            }
            let control = [ControlMessage::ScmRights(&fds)];
            let sent = sendmsg::<()>(
                stream.as_raw_fd(),
                &[IoSlice::new(b"F")],
                &control,
                MsgFlags::empty(),
                None,
            );
        }
        Err(_) => {
            eprintln!("Can't establish connection with new proxy process");
        }
    }

    std::fs::remove_file(get_socket_dir()).unwrap();
}

pub type StreamPairStore = Arc<Mutex<Vec<StreamPair>>>;

pub fn create_stream_store() -> StreamPairStore {
    let store: Arc<Mutex<Vec<StreamPair>>> = Arc::new(Mutex::new(vec![]));
    store
}

pub struct StreamPair {
    pub downstream: RawFd,
    pub upstream: RawFd,
}
