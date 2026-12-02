use hartig_pubsub::files::FileStore;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use tokio::signal::unix::{Signal, SignalKind, signal};
use tokio::sync::oneshot;
use tokio_listener::{Listener, ListenerAddress, SomeSocketAddr, SystemOptions, UserOptions};

const ADDR_VAR: &str = "HARTIG_ADDR";
const ADDR_DOCS: &str =
    "https://docs.rs/tokio-listener/0.5.2/tokio_listener/enum.ListenerAddress.html";
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

const DATA_DIR_VAR: &str = "HARTIG_DATA_DIR";

struct Config {
    addr: ListenerAddress,
    data_dir: PathBuf,
}

fn env_var(name: &str) -> Result<String, String> {
    std::env::var(name).map_err(|err| format!("{name}: {err}"))
}

fn config() -> Result<Config, String> {
    let raw = env_var(ADDR_VAR)?;
    let addr = raw.parse().map_err(|err| {
        format!("{ADDR_VAR}={raw:?} is not a listen address: {err} (see {ADDR_DOCS})")
    })?;
    let data_dir = data_dir(env_var(DATA_DIR_VAR)?)?;
    Ok(Config { addr, data_dir })
}

fn data_dir(raw: String) -> Result<PathBuf, String> {
    if raw.is_empty() {
        return Err(format!("{DATA_DIR_VAR} must not be empty"));
    }
    Ok(PathBuf::from(raw))
}

#[tokio::main]
async fn main() {
    let config = match config() {
        Ok(config) => config,
        Err(msg) => {
            eprintln!("hartig: {msg}");
            std::process::exit(1);
        }
    };
    if let Err(err) = serve(config).await {
        eprintln!("hartig: {err}");
        std::process::exit(1);
    }
}

async fn serve(config: Config) -> std::io::Result<()> {
    let Config { addr, data_dir } = config;
    let store = FileStore::open(&data_dir).await.map_err(|err| {
        std::io::Error::new(
            err.kind(),
            format!("opening store at {}: {err}", data_dir.display()),
        )
    })?;
    let terminate = signal(SignalKind::terminate())?;
    let interrupt = signal(SignalKind::interrupt())?;
    let mut system_options = SystemOptions::default();
    system_options.sleep_on_errors = true;
    let listener = Listener::bind(&addr, &system_options, &UserOptions::default())
        .await
        .map_err(|err| std::io::Error::new(err.kind(), format!("binding {addr}: {err}")))?;
    let listening_on = match listener.local_addr()? {
        SomeSocketAddr::Tcp(local) => local.to_string(),
        _ => addr.to_string(),
    };
    println!("hartig listening on {listening_on}");
    println!("hartig storing pubsub data in {}", data_dir.display());
    let (stopping_tx, stopping_rx) = oneshot::channel();
    let server = axum::serve(listener, hartig::app(Arc::new(store)))
        .with_graceful_shutdown(async move {
            shutdown_requested(terminate, interrupt).await;
            let _ = stopping_tx.send(());
        })
        .into_future();
    let deadline = async {
        match stopping_rx.await {
            Ok(()) => tokio::time::sleep(SHUTDOWN_TIMEOUT).await,
            Err(_) => std::future::pending().await,
        }
    };
    tokio::select! {
        result = server => result?,
        () = deadline => eprintln!(
            "hartig: connections still open {SHUTDOWN_TIMEOUT:?} after shutdown was requested, closing them"
        ),
    }
    // The socket is removed only on a clean shutdown. After a crash or SIGKILL
    // it is left behind and the next start fails with "Address already in use";
    // operators must delete the socket file themselves before restarting.
    if let ListenerAddress::Path(path) = &addr
        && let Err(err) = tokio::fs::remove_file(path).await
        && err.kind() != std::io::ErrorKind::NotFound
    {
        return Err(std::io::Error::new(
            err.kind(),
            format!("removing {}: {err}", path.display()),
        ));
    }
    Ok(())
}

async fn shutdown_requested(mut terminate: Signal, mut interrupt: Signal) {
    tokio::select! {
        _ = interrupt.recv() => {}
        _ = terminate.recv() => {}
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::data_dir;
    use std::path::PathBuf;

    #[test]
    fn empty_data_dir_is_rejected() {
        assert!(data_dir(String::new()).is_err());
    }

    #[test]
    fn data_dir_is_taken_as_given() {
        assert_eq!(
            data_dir("/var/lib/hartig".to_owned()).unwrap(),
            PathBuf::from("/var/lib/hartig")
        );
    }
}
