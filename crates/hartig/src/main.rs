use hartig_pubsub::files::FileStore;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

const ADDR_VAR: &str = "HARTIG_ADDR";
const DATA_DIR_VAR: &str = "HARTIG_DATA_DIR";

struct Config {
    addr: SocketAddr,
    data_dir: PathBuf,
}

fn env_var(name: &str) -> Result<String, String> {
    std::env::var(name).map_err(|err| format!("{name}: {err}"))
}

fn config() -> Result<Config, String> {
    let raw = env_var(ADDR_VAR)?;
    let addr = raw
        .parse()
        .map_err(|err| format!("{ADDR_VAR}={raw:?} is not a socket address: {err}"))?;
    let data_dir = PathBuf::from(env_var(DATA_DIR_VAR)?);
    Ok(Config { addr, data_dir })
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
    let store = FileStore::open(&config.data_dir).await.map_err(|err| {
        std::io::Error::new(
            err.kind(),
            format!("opening store at {}: {err}", config.data_dir.display()),
        )
    })?;
    let listener = tokio::net::TcpListener::bind(config.addr).await?;
    println!(
        "hartig listening on {}, storing pubsub data in {}",
        listener.local_addr()?,
        config.data_dir.display()
    );
    axum::serve(listener, hartig::app(Arc::new(store))).await
}
