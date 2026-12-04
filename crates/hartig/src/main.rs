use tokio::signal::unix::{Signal, SignalKind, signal};
use tokio_listener::{Listener, ListenerAddress, SomeSocketAddr, SystemOptions, UserOptions};

const ADDR_VAR: &str = "HARTIG_ADDR";
const ADDR_DOCS: &str =
    "https://docs.rs/tokio-listener/0.5.2/tokio_listener/enum.ListenerAddress.html";

fn listen_addr() -> Result<ListenerAddress, String> {
    let raw = std::env::var(ADDR_VAR).map_err(|err| format!("{ADDR_VAR}: {err}"))?;
    raw.parse().map_err(|err| {
        format!("{ADDR_VAR}={raw:?} is not a listen address: {err} (see {ADDR_DOCS})")
    })
}

#[tokio::main]
async fn main() {
    let addr = match listen_addr() {
        Ok(addr) => addr,
        Err(msg) => {
            eprintln!("hartig: {msg}");
            std::process::exit(1);
        }
    };
    if let Err(err) = serve(addr).await {
        eprintln!("hartig: {err}");
        std::process::exit(1);
    }
}

async fn serve(addr: ListenerAddress) -> std::io::Result<()> {
    let terminate = signal(SignalKind::terminate())?;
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
    axum::serve(listener, hartig::app())
        .with_graceful_shutdown(shutdown_requested(terminate))
        .await?;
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

async fn shutdown_requested(mut terminate: Signal) {
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = terminate.recv() => {}
    }
}
