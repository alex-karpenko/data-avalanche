//! `data-avalanche run --config <path>`.

use clap::Parser;
use data_avalanche::{Cli, Command};

/// jemalloc, tuned in `.cargo/config.toml`: under concurrent MERGEs glibc's per-thread arenas
/// kept a node at ~3 GiB where jemalloc holds ~500 MiB (M17d).
#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

fn main() -> std::process::ExitCode {
    let cli = Cli::parse();
    // One rustls provider before any TLS (DA-DEP-5): two are linked.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("data-avalanche: cannot start the async runtime: {e}");
            return std::process::ExitCode::FAILURE;
        }
    };
    let Command::Run(args) = cli.command;
    match runtime.block_on(data_avalanche::run(args)) {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("data-avalanche: {e}");
            std::process::ExitCode::from(e.exit_code())
        }
    }
}

#[cfg(test)]
mod tests {
    use tikv_jemalloc_ctl::{config, epoch, opt, stats};

    /// The process allocates through jemalloc (its statistics count a fresh 64 MiB), with the
    /// tuning `.cargo/config.toml` builds in: freed pages go back within a second, and on Linux
    /// a background thread returns them (M17d: glibc's arenas held ~3 GiB where this holds ~500
    /// MiB). Elsewhere jemalloc has no background thread, and asking for one only warns.
    #[test]
    fn the_allocator_is_jemalloc_with_its_tuning() {
        let before = {
            epoch::advance().unwrap();
            stats::allocated::read().unwrap()
        };
        let held = vec![1_u8; 64 << 20];
        epoch::advance().unwrap();
        let after = stats::allocated::read().unwrap();
        assert!(after >= before + (64 << 20), "{before} → {after}");
        drop(held);

        let conf = config::malloc_conf::read().unwrap();
        assert!(
            conf.contains("dirty_decay_ms:1000,muzzy_decay_ms:0"),
            "{conf:?}"
        );
        let linux = cfg!(target_os = "linux");
        assert_eq!(conf.contains("background_thread:true"), linux, "{conf:?}");
        assert_eq!(opt::background_thread::read().unwrap(), linux);
    }
}
