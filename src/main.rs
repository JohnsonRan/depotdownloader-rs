use std::io::IsTerminal;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use depotdownloader::cdn::PoolConfig;
use depotdownloader::cli::{self, Args};
use depotdownloader::download::engine::EngineConfig;
use depotdownloader::download::{
    self, ContentDownloader, DEFAULT_BRANCH, DownloadConfig, FileFilter, INVALID_MANIFEST_ID,
};
use depotdownloader::error::Error;
use depotdownloader::steam::client::{LoginOptions, SteamClient};
use depotdownloader::store::AccountSettingsStore;
use depotdownloader::ui;

// On Windows, the process heap releases large chunk buffers without retaining
// mimalloc arenas for each worker.
#[cfg(not(windows))]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

const DEFAULT_LOGIN_ID: u32 = 0x534B32; // "SK2", as DepotDownloader uses
const MAX_IO_WORKERS: usize = 4;
const MAX_DEFAULT_CPU_THREADS: usize = 16;
const EXIT_UPDATES_AVAILABLE: u8 = 2;

fn main() -> ExitCode {
    let raw: Vec<String> = std::env::args().skip(1).collect();
    let io_workers = std::env::var("TOKIO_WORKER_THREADS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map_or(2, std::num::NonZeroUsize::get)
                .clamp(2, MAX_IO_WORKERS)
        });
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(io_workers)
        .max_blocking_threads(16)
        .enable_all()
        .build()
        .expect("failed to start async runtime");
    let code = runtime.block_on(run(raw));
    // Do not wait for lingering connection tasks.
    runtime.shutdown_timeout(std::time::Duration::from_millis(200));
    ExitCode::from(code)
}

macro_rules! bail {
    ($($t:tt)*) => {{
        ui::status_println(format_args!($($t)*));
        return 1;
    }};
}

macro_rules! arg {
    ($e:expr) => {
        match $e {
            Ok(v) => v,
            Err(msg) => bail!("{msg}"),
        }
    };
}

async fn run(raw: Vec<String>) -> u8 {
    if raw.is_empty() {
        cli::print_version(false);
        cli::print_usage();
        return 0;
    }
    if raw.len() == 1 && (raw[0] == "-V" || raw[0] == "--version") {
        cli::print_version(true);
        return 0;
    }
    if raw.len() == 1 && matches!(raw[0].as_str(), "-h" | "--help" | "-help" | "/?") {
        cli::print_version(false);
        cli::print_usage();
        return 0;
    }

    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    let mut args = Args::new(raw);
    arg!(args.validate());
    let debug = args.has("-debug");
    let json_output = args.has("-json");
    ui::set_status_to_stderr(json_output);
    init_logging(debug);
    if debug {
        cli::print_version(true);
    }

    let mut accounts = AccountSettingsStore::load(AccountSettingsStore::default_path());

    let username = args.get_str("-username").or_else(|| args.get_str("-user"));
    let mut password = args.get_str("-password").or_else(|| args.get_str("-pass"));
    let remember_password = args.has("-remember-password");
    let use_qr = args.has("-qr");
    let no_mobile = args.has("-no-mobile");

    if username.is_none() {
        if remember_password && !use_qr {
            bail!("Error: -remember-password can not be used without -username or -qr.");
        }
    } else if use_qr {
        bail!("Error: -qr can not be used with -username.");
    }

    let manifest_only = args.has("-manifest-only");
    let check_updates = args.has("-check-updates");
    if json_output && !check_updates {
        bail!("Error: -json currently requires -check-updates.");
    }
    let cell_id = arg!(args.get::<i64>("-cellid"))
        .filter(|&c| c > 0)
        .unwrap_or(0) as u32;

    // Never turn a failed filter into an unrestricted depot download.
    let file_filter = match args.get_str("-filelist") {
        Some(list) => {
            let filter = arg!(
                FileFilter::load(Path::new(&list))
                    .map_err(|e| format!("Error: Unable to load filelist '{list}': {e}"))
            );
            ui::status_println(format_args!("Using filelist: '{list}'."));
            Some(filter)
        }
        None if args.has("-filelist") => bail!("Error: -filelist requires a path."),
        None => None,
    };

    let install_dir = args
        .get_str("-dir")
        .filter(|d| !d.trim().is_empty())
        .map(PathBuf::from);
    let verify_all = args.has("-verify-all") || args.has("-verify_all") || args.has("-validate");

    if check_updates && manifest_only {
        bail!("Error: -check-updates cannot be used with -manifest-only.");
    }
    if check_updates && verify_all {
        bail!("Error: -check-updates cannot be used with -validate.");
    }
    if check_updates && file_filter.is_some() {
        bail!("Error: -check-updates cannot be used with -filelist.");
    }

    let use_lancache = args.has("-use-lancache");
    let max_downloads: Option<usize> = arg!(args.get("-max-downloads"));
    let login_id: Option<u32> = arg!(args.get("-loginid"));
    let max_servers: usize = arg!(args.get("-max-servers")).unwrap_or(8);
    let per_server_arg: Option<usize> = arg!(args.get("-max-per-server"));
    let per_server: usize = per_server_arg.unwrap_or(6);
    let per_server_explicit = per_server_arg.is_some();
    let threads: usize = arg!(args.get("-threads"))
        .unwrap_or_else(|| num_cpus::get().clamp(1, MAX_DEFAULT_CPU_THREADS));
    let only_hosts: Vec<String> = args
        .get_str("-cdn")
        .map(|s| {
            s.split(',')
                .map(|h| h.trim().to_string())
                .filter(|h| !h.is_empty())
                .collect()
        })
        .unwrap_or_default();
    let hedge = !args.has("-no-hedge");
    let prefer_ipv6 = args.has("-prefer-ipv6");
    let verbose = args.has("-verbose");
    let progress = !args.has("-no-progress") && std::io::stderr().is_terminal();

    let mut lancache_ip = None;
    if use_lancache && !check_updates {
        lancache_ip = download::detect_lancache().await;
        if lancache_ip.is_some() {
            ui::status_println(format_args!(
                "Detected Lancache server! Downloads will be directed through the Lancache."
            ));
        } else {
            ui::status_println(format_args!(
                "No Lancache server detected; downloading directly from Steam."
            ));
        }
    }

    let Some(app_id) = arg!(args.get::<u32>("-app")) else {
        bail!("Error: -app not specified!");
    };

    let pubfile: Option<u64> = arg!(args.get("-pubfile"));
    let ugc: Option<u64> = arg!(args.get("-ugc"));
    if check_updates
        && (pubfile.filter(|&p| p != INVALID_MANIFEST_ID).is_some()
            || ugc.filter(|&u| u != INVALID_MANIFEST_ID).is_some())
    {
        bail!("Error: -check-updates cannot be used with -pubfile or -ugc.");
    }

    enum Mode {
        Pubfile(u64),
        Ugc(u64),
        App {
            ids: Vec<(u32, u64)>,
            branch: String,
            os: Option<String>,
            arch: Option<String>,
            language: Option<String>,
            lv: bool,
        },
    }

    let mut beta_password = None;
    let (mut all_platforms, mut all_archs, mut all_languages, mut languages_only) =
        (false, false, false, false);
    let mode = if let Some(p) = pubfile.filter(|&p| p != INVALID_MANIFEST_ID) {
        Mode::Pubfile(p)
    } else if let Some(u) = ugc.filter(|&u| u != INVALID_MANIFEST_ID) {
        Mode::Ugc(u)
    } else {
        let branch = args
            .get_str("-branch")
            .or_else(|| args.get_str("-beta"))
            .unwrap_or_else(|| DEFAULT_BRANCH.to_string());
        beta_password = args
            .get_str("-branchpassword")
            .or_else(|| args.get_str("-betapassword"));
        if beta_password.as_deref().is_some_and(|p| !p.is_empty()) && branch.is_empty() {
            bail!("Error: Cannot specify -branchpassword when -branch is not specified.");
        }
        all_platforms = args.has("-all-platforms");
        let os = args.get_str("-os");
        if all_platforms && os.as_deref().is_some_and(|o| !o.is_empty()) {
            bail!("Error: Cannot specify -os when -all-platforms is specified.");
        }
        all_archs = args.has("-all-archs");
        let arch = args.get_str("-osarch");
        if all_archs && arch.as_deref().is_some_and(|a| !a.is_empty()) {
            bail!("Error: Cannot specify -osarch when -all-archs is specified.");
        }
        all_languages = args.has("-all-languages");
        languages_only = args.has("-languages-only");
        let language = args.get_str("-language");
        if all_languages && language.as_deref().is_some_and(|l| !l.is_empty()) {
            bail!("Error: Cannot specify -language when -all-languages is specified.");
        }
        if languages_only && language.is_none() {
            all_languages = true;
        }
        let lv = args.has("-lowviolence");

        let depots: Vec<u32> = arg!(args.get_list("-depot"));
        if languages_only && !depots.is_empty() {
            bail!("Error: Cannot specify -languages-only when -depot is specified.");
        }
        let manifests: Vec<u64> = arg!(args.get_list("-manifest"));
        let ids = if !manifests.is_empty() {
            if depots.len() != manifests.len() {
                bail!("Error: -manifest requires one id for every -depot specified");
            }
            depots.into_iter().zip(manifests).collect()
        } else {
            depots
                .into_iter()
                .map(|d| (d, INVALID_MANIFEST_ID))
                .collect()
        };
        Mode::App {
            ids,
            branch,
            os,
            arch,
            language,
            lv,
        }
    };

    args.print_unconsumed();

    // Same password rules as DepotDownloader's InitializeSteam.
    if !use_qr {
        if let Some(user) = &username {
            let has_token = accounts.login_token(user).is_some();
            if password.is_none() && (!remember_password || !has_token) {
                if has_token {
                    ui::status_println(format_args!(
                        "Account \"{user}\" has stored credentials. Did you forget to specify -remember-password?"
                    ));
                }
                loop {
                    match ui::read_password(&format!("Enter account password for \"{user}\": ")) {
                        Ok(p) if !p.is_empty() => {
                            password = Some(p);
                            break;
                        }
                        Ok(_) => continue,
                        Err(e) => bail!("Error: failed to read password: {e}"),
                    }
                }
            }
        } else {
            ui::status_println(format_args!(
                "No username given. Using anonymous account with dedicated server subscription."
            ));
        }
    }
    if let Some(p) = password.as_deref().filter(|p| !p.is_empty()) {
        if p.len() > 64 {
            eprintln!(
                "Warning: Password is longer than 64 characters, which is not supported by Steam."
            );
        }
        if !p.is_ascii() {
            eprintln!(
                "Warning: Password contains non-ASCII characters, which is not supported by Steam."
            );
        }
    }

    let tls_cfg = match depotdownloader::cdn::shared_tls_config(false) {
        Ok(c) => c,
        Err(e) => bail!("Error: failed to initialize TLS config: {e}"),
    };
    let http = match reqwest::Client::builder()
        .user_agent(depotdownloader::cdn::user_agent())
        .tls_backend_preconfigured(tls_cfg)
        .connect_timeout(std::time::Duration::from_secs(10))
        .build()
    {
        Ok(c) => c,
        Err(e) => bail!("Error: failed to create HTTP client: {e}"),
    };

    let steam = match SteamClient::login(
        http,
        LoginOptions {
            username,
            password,
            remember_password,
            use_qr,
            no_mobile,
            login_id: login_id.unwrap_or(DEFAULT_LOGIN_ID),
            cell_id,
        },
        &mut accounts,
    )
    .await
    {
        Ok(s) => s,
        Err(e) => {
            ui::status_println(format_args!(""));
            ui::status_println(format_args!("{e}"));
            bail!("Error: InitializeSteam failed");
        }
    };

    let cancel = Arc::new(AtomicBool::new(false));
    {
        let cancel = cancel.clone();
        tokio::spawn(async move {
            if tokio::signal::ctrl_c().await.is_ok() {
                eprintln!("\nCancelling... (press Ctrl+C again to exit immediately)");
                cancel.store(true, Ordering::SeqCst);
                if tokio::signal::ctrl_c().await.is_ok() {
                    std::process::exit(130);
                }
            }
        });
    }

    let concurrency = max_downloads
        .unwrap_or_else(|| (max_servers.max(1) * per_server.max(1)).clamp(32, 64))
        .max(1);
    let cfg = DownloadConfig {
        install_dir,
        file_filter,
        verify_all,
        manifest_only,
        beta_password,
        all_platforms,
        all_archs,
        all_languages,
        languages_only,
        engine: EngineConfig {
            max_downloads: concurrency,
            cpu_threads: threads.max(1),
            verbose,
            progress,
        },
        pool: PoolConfig {
            max_servers: max_servers.max(1),
            per_server: per_server.max(1),
            per_server_explicit,
            prefer_ipv6,
            lancache: lancache_ip.is_some(),
            hedge,
            only_hosts,
        },
        lancache_ip,
    };

    let mut downloader = ContentDownloader::new(steam.clone(), cfg, &accounts, cancel.clone());
    match mode {
        Mode::Pubfile(id) => {
            let result = downloader.download_pubfile(app_id, id).await;
            steam.disconnect().await;
            exit_status(result, "Download cancelled.")
        }
        Mode::Ugc(id) => {
            let result = downloader.download_ugc(app_id, id).await;
            steam.disconnect().await;
            exit_status(result, "Download cancelled.")
        }
        Mode::App {
            ids,
            branch,
            os,
            arch,
            language,
            lv,
        } if check_updates => {
            let result = downloader
                .check_updates(
                    app_id,
                    ids,
                    &branch,
                    os.as_deref(),
                    arch.as_deref(),
                    language.as_deref(),
                    lv,
                )
                .await;
            steam.disconnect().await;
            match result {
                Ok(report) => {
                    if json_output {
                        match report.to_json_pretty() {
                            Ok(json) => println!("{json}"),
                            Err(e) => bail!("{e}"),
                        }
                    } else {
                        println!();
                        print!("{}", report.format_summary());
                    }
                    if report.has_updates() {
                        EXIT_UPDATES_AVAILABLE
                    } else {
                        0
                    }
                }
                Err(Error::Cancelled) => bail!("Check cancelled."),
                Err(e) => bail!("{e}"),
            }
        }
        Mode::App {
            ids,
            branch,
            os,
            arch,
            language,
            lv,
        } => {
            let result = downloader
                .download_app(
                    app_id,
                    ids,
                    &branch,
                    os.as_deref(),
                    arch.as_deref(),
                    language.as_deref(),
                    lv,
                    false,
                )
                .await;
            steam.disconnect().await;
            exit_status(result, "Download cancelled.")
        }
    }
}

fn exit_status(result: depotdownloader::error::Result<()>, cancelled_msg: &str) -> u8 {
    match result {
        Ok(()) => 0,
        Err(Error::Cancelled) => {
            ui::status_println(format_args!("{cancelled_msg}"));
            1
        }
        Err(e) => {
            ui::status_println(format_args!("{e}"));
            1
        }
    }
}

fn init_logging(debug: bool) {
    use tracing_subscriber::EnvFilter;
    let default = if debug {
        "depotdownloader=debug,warn"
    } else {
        "warn"
    };
    let filter = EnvFilter::try_from_env("RUST_LOG").unwrap_or_else(|_| EnvFilter::new(default));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .with_writer(std::io::stderr)
        .try_init();
}
