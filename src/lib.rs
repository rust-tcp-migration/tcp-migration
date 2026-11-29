use nix::sys::socket::ControlMessage;
use nix::sys::socket::MsgFlags;
use nix::sys::socket::sendmsg;
use std::env;
use std::io::IoSlice;
use std::os::fd::AsRawFd;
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

pub async fn wait_signal() -> Result<(), Box<dyn std::error::Error + Send>> {
    let mut stream = signal(SignalKind::user_defined1()).unwrap();

    loop {
        stream.recv().await;
        println!("Got signal and performing migration");
        launch_process().await;
    }
}

pub async fn migrate(flag: Option<String>) {
    if !flag.unwrap_or(String::from("NONE")).eq("--migrate") {
        println!("[TCP_MIGRATION] Not part of a migration!");
        return;
    }

    let deadline = Instant::now() + Duration::from_secs(5);

    let mut stream = loop {
        match UnixStream::connect(get_socket_dir()).await {
            Ok(stream) => break stream,
            Err(_) => println!("[TCP_MIGRATION] can't connect to socket"),
        };
        if Instant::now() > deadline {
            eprintln!("[TCP_MIGRATION] Timeout, proxy never launched");
            return;
        }
        sleep(Duration::from_millis(50)).await;
    };

    println!("[TCP_MIGRATION] Nice, finally connected to proxy");
}

async fn launch_process() {
    let current_path = env::current_dir().expect("There was an error");

    let mut toml_path = current_path.clone();
    toml_path.push("Cargo");
    toml_path.set_extension("toml");

    let mut pem_file = current_path.clone();
    pem_file.push("proxy");
    pem_file.push("sample");
    pem_file.set_extension("pem");

    let mut rsa_file = current_path.clone();
    rsa_file.push("proxy");
    rsa_file.push("sample");
    rsa_file.set_extension("rsa");

    let _ = Command::new("cargo")
        .arg("run")
        .arg("-m")
        .arg(&toml_path.display().to_string())
        .arg("--bin")
        .arg("proxy")
        .arg("--")
        .arg(&pem_file.display().to_string())
        .arg(&rsa_file.display().to_string())
        .arg("--migrate")
        .spawn()
        .expect("[TCP_MIGRATION] Can't launch the new process");

    let listener = UnixListener::bind(get_socket_dir()).unwrap();

    loop {
        match listener.accept().await {
            Ok((stream, _addr)) => {
                let fds = [1];
                let control = [ControlMessage::ScmRights(&fds)];
                let sent = match sendmsg::<()>(
                    stream.as_raw_fd(),
                    &[IoSlice::new(b"F")],
                    &control,
                    MsgFlags::empty(),
                    None,
                ) {
                    Ok(val) => val,
                    Err(err) => 0,
                };
            }
            Err(_) => {}
        }
    }
}
