use axum::{
    body::Body,
    extract::{Path, Query, Request, State},
    http::{header, HeaderValue, StatusCode},
    middleware::{self, Next},
    response::Response,
    routing::{get, post},
    Json, Router,
};
use chrono::{Local, NaiveDate, NaiveDateTime};
use serde::{Deserialize, Serialize};
use std::os::unix::{
    ffi::OsStrExt,
    fs::{FileTypeExt, PermissionsExt},
};
use std::{
    collections::{HashMap, HashSet},
    env,
    ffi::CString,
    net::SocketAddr,
    path::{Path as FsPath, PathBuf},
    sync::Arc,
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    fs::{self, OpenOptions},
    io::{AsyncBufReadExt, AsyncReadExt, AsyncSeekExt, AsyncWriteExt, BufReader},
    net::UdpSocket,
    process::{Child, Command},
    sync::RwLock,
};
use tracing::{error, info, warn};
use uuid::Uuid;

#[derive(Clone)]
struct AppState {
    inner: Arc<RwLock<ManagerState>>,
    deletion_jobs: Arc<RwLock<HashMap<String, ServerDeletionJob>>>,
    token: Arc<str>,
    data_dir: PathBuf,
    logs_dir: PathBuf,
    server_binary: PathBuf,
    server_cwd: PathBuf,
    saves_dir: PathBuf,
    plugins_dir: PathBuf,
    udp_proxies: Arc<RwLock<HashMap<String, tokio::task::JoinHandle<()>>>>,
    plugin_overrides: Arc<RwLock<HashMap<String, HashSet<String>>>>,
    idle_empty_since: Arc<RwLock<HashMap<String, (u64, u64)>>>,
}

#[derive(Clone, Serialize, Deserialize)]
struct ServerDeletionJob {
    id: String,
    server_id: String,
    world_id: String,
    status: String,
    error: Option<String>,
}

#[derive(Deserialize)]
struct DeleteServer {
    world_id: String,
}

#[derive(Serialize)]
struct ServerDeletionView {
    id: String,
    server_id: String,
    status: String,
    error: Option<String>,
}

#[derive(Serialize)]
struct ServerStatusView {
    process_id: String,
    status: ProcessStatus,
    player_count: usize,
    uptime_seconds: u64,
}

#[derive(Serialize, Clone)]
struct ServerActivity {
    kind: String,
    message: String,
    timestamp: String,
}

#[derive(Default)]
struct ManagerState {
    processes: HashMap<String, ProcessRecord>,
    children: HashMap<String, Child>,
    console_inputs: HashMap<String, fs::File>,
}

#[derive(Clone, Serialize, Deserialize)]
struct ProcessRecord {
    id: String,
    command: String,
    args: Vec<String>,
    cwd: Option<String>,
    env: HashMap<String, String>,
    auto_restart: bool,
    pid: Option<u32>,
    status: ProcessStatus,
    created_at: u64,
    updated_at: u64,
    #[serde(default)]
    world_id: Option<String>,
    #[serde(default)]
    game: Option<String>,
    #[serde(default)]
    run_id: Option<String>,
    #[serde(default)]
    run_started_at: Option<u64>,
    #[serde(default)]
    console_fifo: Option<PathBuf>,
    #[serde(default)]
    log_path: Option<PathBuf>,
    #[serde(default)]
    run_offset: u64,
    #[serde(default)]
    detached: bool,
    #[serde(default)]
    on_demand: bool,
    #[serde(default)]
    on_demand_ready: bool,
    #[serde(default)]
    public_port: u16,
    #[serde(default)]
    no_exit: bool,
    #[serde(default)]
    idle_timeout_secs: Option<u64>,
}

#[derive(Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
enum ProcessStatus {
    Stopped,
    Running,
    Exited,
    Unknown,
}

#[derive(Deserialize)]
struct CreateProcess {
    id: Option<String>,
    command: String,
    #[serde(default)]
    args: Vec<String>,
    cwd: Option<String>,
    #[serde(default)]
    env: HashMap<String, String>,
    #[serde(default)]
    auto_restart: bool,
}

#[derive(Serialize)]
struct ProcessView {
    id: String,
    command: String,
    args: Vec<String>,
    cwd: Option<String>,
    auto_restart: bool,
    pid: Option<u32>,
    status: ProcessStatus,
    created_at: u64,
    updated_at: u64,
    world_id: Option<String>,
    game: Option<String>,
    run_id: Option<String>,
    log_path: Option<String>,
    detached: bool,
    on_demand: bool,
}

#[derive(Serialize)]
struct LogView {
    process_id: String,
    content: String,
}

#[derive(Deserialize)]
struct StartServer {
    world_id: String,
    game: String,
    port: u16,
    max_players: u16,
    #[serde(default)]
    on_demand: bool,
    #[serde(default)]
    no_exit: bool,
    #[serde(default)]
    idle_timeout_secs: Option<u64>,
}

#[derive(Deserialize)]
struct ServerCommand {
    command: String,
}

fn blockheads_server_args(input: &StartServer) -> Vec<String> {
    vec![
        "--load".to_string(),
        input.world_id.clone(),
        "--port".to_string(),
        input.port.to_string(),
        "--max_players".to_string(),
        input.max_players.to_string(),
        "--save_delay".to_string(),
        "3".to_string(),
    ]
    .into_iter()
    .chain(input.no_exit.then(|| "--no-exit".to_string()))
    .collect()
}

fn world_logs_dir(base_dir: &FsPath, world_id: &str) -> PathBuf {
    base_dir.join(world_id).join("logs")
}

#[derive(Deserialize)]
struct LogQuery {
    run_id: Option<String>,
    offset: Option<u64>,
    wait: Option<u64>,
}

#[derive(Serialize)]
struct ServerLogView {
    process_id: String,
    run_id: Option<String>,
    offset: u64,
    content: String,
    status: ProcessStatus,
}

#[derive(Serialize)]
struct ServerLogFileView {
    date: String,
    from: Option<String>,
    till: Option<String>,
    size_bytes: u64,
}

#[derive(Clone, Deserialize)]
struct PluginSpec {
    id: String,
    title: String,
    description: String,
    category: String,
    critical: bool,
    file: String,
}

#[derive(Deserialize)]
struct PluginManifest {
    plugins: Vec<PluginSpec>,
}

#[derive(Clone, Serialize)]
struct PluginView {
    id: String,
    title: String,
    description: String,
    category: String,
    critical: bool,
    enabled: bool,
    available: bool,
}

#[derive(Serialize)]
struct PluginListView {
    plugins: Vec<PluginView>,
    server_running: bool,
}

#[derive(Deserialize)]
struct SetPlugin {
    plugin_id: String,
    enabled: bool,
}

#[derive(Serialize)]
struct ErrorView {
    error: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            env::var("RUST_LOG").unwrap_or_else(|_| "blockheads_host_manager=info".into()),
        )
        .init();

    let data_dir =
        PathBuf::from(env::var("BLOCKHEADS_MANAGER_DATA").unwrap_or_else(|_| "./data".into()));
    fs::create_dir_all(data_dir.join("logs")).await?;

    let logs_dir = PathBuf::from(
        env::var("BLOCKHEADS_LOGS_DIR").unwrap_or_else(|_| "/media/novadev/storage/blockheadshost/logs".into()),
    );
    fs::create_dir_all(&logs_dir).await?;

    let token =
        env::var("BLOCKHEADS_MANAGER_TOKEN").map_err(|_| "BLOCKHEADS_MANAGER_TOKEN must be set")?;
    if token.len() < 32 {
        return Err("BLOCKHEADS_MANAGER_TOKEN must be at least 32 characters".into());
    }

    // Plugin paths are passed to the server via the dynamic linker's
    // --preload option (or LD_PRELOAD as a fallback), which resolves them
    // relative to the server's cwd — so they must be absolute.
    let plugins_dir = PathBuf::from(env::var("BLOCKHEADS_PLUGINS_DIR").unwrap_or_else(|_| {
        "/home/novadev/server/BlockheadsHost/plugins".into()
    }));
    fs::create_dir_all(&plugins_dir).await?;
    let plugins_dir = plugins_dir.canonicalize().unwrap_or(plugins_dir);

    let server_binary = PathBuf::from(
        env::var("BLOCKHEADS_SERVER_BINARY")
            .unwrap_or_else(|_| "./blockheads_server171".into()),
    );
    let server_binary = server_binary.canonicalize().unwrap_or(server_binary);

    let state = AppState {
        inner: Arc::new(RwLock::new(ManagerState::default())),
        deletion_jobs: Arc::new(RwLock::new(HashMap::new())),
        token: Arc::from(token),
        data_dir,
        logs_dir,
        server_binary,
        server_cwd: PathBuf::from(env::var("BLOCKHEADS_SERVER_CWD").unwrap_or_else(|_| ".".into())),
        saves_dir: PathBuf::from(env::var("BLOCKHEADS_SAVES_DIR").unwrap_or_else(|_| {
            "/home/novadev/GNUstep/Library/ApplicationSupport/TheBlockheads/saves".into()
        })),
        plugins_dir,
        udp_proxies: Arc::new(RwLock::new(HashMap::new())),
        plugin_overrides: Arc::new(RwLock::new(HashMap::new())),
        idle_empty_since: Arc::new(RwLock::new(HashMap::new())),
    };
    load_records(&state).await?;
    load_deletion_jobs(&state).await?;
    load_plugin_overrides(&state).await?;
    resume_server_deletions(state.clone()).await;
    let monitor_state = state.clone();
    tokio::spawn(async move {
        monitor_processes(monitor_state).await;
    });
    let udp_state = state.clone();
    tokio::spawn(async move {
        monitor_udp_traffic(udp_state).await;
    });
    let idle_state = state.clone();
    tokio::spawn(async move {
        monitor_idle_servers(idle_state).await;
    });

    let protected = Router::new()
        .route("/v1/health", get(health))
        .route("/v1/processes", get(list_processes).post(create_process))
        .route(
            "/v1/processes/{id}",
            get(get_process).delete(delete_process),
        )
        .route("/v1/processes/{id}/start", post(start_process))
        .route("/v1/processes/{id}/stop", post(stop_process))
        .route("/v1/processes/{id}/restart", post(restart_process))
        .route("/v1/processes/{id}/logs", get(process_logs))
        .route("/v1/servers/{id}/start", post(start_server))
        .route(
            "/v1/server-deletions/{id}",
            get(get_server_deletion).post(delete_server),
        )
        .route("/v1/servers/{id}/stop", post(stop_process))
        .route("/v1/servers/{id}/disconnect", post(disconnect_process))
        .route("/v1/servers/{id}/reconnect", post(reconnect_process))
        .route("/v1/servers/{id}/status", get(server_status))
        .route("/v1/servers/{id}/activity", get(server_activity))
        .route("/v1/servers/{id}/command", post(server_command))
        .route("/v1/servers/{id}/logs", get(server_logs))
        .route("/v1/servers/{id}/log-files", get(server_log_files))
        .route("/v1/servers/{id}/log-files/{date}", get(server_log_file))
        .route("/v1/servers/{id}/plugins", get(list_server_plugins).put(set_server_plugin))
        .layer(middleware::from_fn_with_state(state.clone(), authenticate));

    let app = Router::new().merge(protected).with_state(state);
    let bind = env::var("BLOCKHEADS_MANAGER_BIND").unwrap_or_else(|_| "127.0.0.1:4040".into());
    let address: SocketAddr = bind.parse()?;
    info!(%address, "manager listening");
    let listener = tokio::net::TcpListener::bind(address).await?;
    axum::serve(listener, app).await?;
    Ok(())
}

async fn authenticate(
    State(state): State<AppState>,
    request: Request<Body>,
    next: Next,
) -> Result<Response, StatusCode> {
    let supplied = request
        .headers()
        .get("x-manager-token")
        .and_then(|value| value.to_str().ok())
        .or_else(|| {
            request
                .headers()
                .get(header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.strip_prefix("Bearer "))
        });

    if supplied != Some(state.token.as_ref()) {
        return Err(StatusCode::UNAUTHORIZED);
    }
    Ok(next.run(request).await)
}

async fn health() -> Json<serde_json::Value> {
    Json(serde_json::json!({ "ok": true, "service": "blockheads-host-manager" }))
}

async fn list_processes(
    State(state): State<AppState>,
) -> Result<Json<Vec<ProcessView>>, (StatusCode, Json<ErrorView>)> {
    reconcile(&state).await.map_err(internal_error)?;
    let manager = state.inner.read().await;
    Ok(Json(
        manager.processes.values().map(ProcessView::from).collect(),
    ))
}

async fn get_process(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<ProcessView>, (StatusCode, Json<ErrorView>)> {
    validate_id(&id)?;
    reconcile(&state).await.map_err(internal_error)?;
    let manager = state.inner.read().await;
    manager
        .processes
        .get(&id)
        .map(ProcessView::from)
        .map(Json)
        .ok_or_else(|| not_found("process not found"))
}

async fn create_process(
    State(state): State<AppState>,
    Json(input): Json<CreateProcess>,
) -> Result<(StatusCode, Json<ProcessView>), (StatusCode, Json<ErrorView>)> {
    validate_command(&input)?;
    let id = input.id.unwrap_or_else(|| Uuid::new_v4().to_string());
    validate_id(&id)?;
    let now = now();
    let record = ProcessRecord {
        id: id.clone(),
        command: input.command,
        args: input.args,
        cwd: input.cwd,
        env: input.env,
        auto_restart: input.auto_restart,
        pid: None,
        status: ProcessStatus::Stopped,
        created_at: now,
        updated_at: now,
        world_id: None,
        game: None,
        run_id: None,
        run_started_at: None,
        console_fifo: None,
        log_path: None,
        run_offset: 0,
        detached: false,
        on_demand: false,
        on_demand_ready: false,
        public_port: 0,
        no_exit: false,
        idle_timeout_secs: None,
    };

    let mut manager = state.inner.write().await;
    if manager.processes.contains_key(&id) {
        return Err((
            StatusCode::CONFLICT,
            Json(ErrorView {
                error: "process already exists".into(),
            }),
        ));
    }
    manager.processes.insert(id.clone(), record);
    persist_records(&state, &manager.processes)
        .await
        .map_err(internal_error)?;
    let view = manager.processes.get(&id).map(ProcessView::from);
    drop(manager);
    view.map(|view| (StatusCode::CREATED, Json(view)))
        .ok_or_else(|| internal_error("failed to create process"))
}

async fn start_process(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<ProcessView>, (StatusCode, Json<ErrorView>)> {
    validate_id(&id)?;
    let mut manager = state.inner.write().await;
    let record = manager
        .processes
        .get(&id)
        .cloned()
        .ok_or_else(|| not_found("process not found"))?;
    if record.pid.is_some_and(process_is_alive) {
        return Ok(Json(ProcessView::from(&record)));
    }

    let log_path = state.data_dir.join("logs").join(format!("{id}.log"));
    let log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_path)
        .await
        .map_err(|error| internal_error(error.to_string()))?;
    let stderr = log
        .try_clone()
        .await
        .map_err(|error| internal_error(error.to_string()))?;
    let mut command = Command::new(&record.command);
    command.args(&record.args);
    if let Some(cwd) = &record.cwd {
        command.current_dir(cwd);
    }
    command.envs(&record.env);
    command
        .stdin(std::process::Stdio::null())
        .stdout(log.into_std().await)
        .stderr(stderr.into_std().await);
    let child = command.spawn().map_err(|error| {
        (
            StatusCode::BAD_REQUEST,
            Json(ErrorView {
                error: error.to_string(),
            }),
        )
    })?;
    let pid = child.id();
    manager.children.insert(id.clone(), child);
    if let Some(record) = manager.processes.get_mut(&id) {
        record.pid = pid;
        record.status = ProcessStatus::Running;
        record.detached = false;
        record.updated_at = now();
    }
    persist_records(&state, &manager.processes)
        .await
        .map_err(internal_error)?;
    Ok(Json(ProcessView::from(
        manager.processes.get(&id).expect("record exists"),
    )))
}

async fn start_server(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(input): Json<StartServer>,
) -> Result<Json<ProcessView>, (StatusCode, Json<ErrorView>)> {
    validate_id(&id)?;
    if input.game != "blockheads_1" {
        return Err((
            StatusCode::NOT_IMPLEMENTED,
            Json(ErrorView {
                error: "Blockheads 2 servers are not available yet".into(),
            }),
        ));
    }
    if !valid_world_id(&input.world_id) {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ErrorView {
                error: "world_id must contain only letters, numbers, underscores, or hyphens"
                    .into(),
            }),
        ));
    }
    let world_id = input.world_id.clone();
    if input.port == 0 || input.max_players == 0 || input.max_players > 128 {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ErrorView {
                error: "port and max_players must be valid positive values".into(),
            }),
        ));
    }

    let deletion_in_progress = state
        .deletion_jobs
        .read()
        .await
        .values()
        .any(|job| job.server_id == id && matches!(job.status.as_str(), "pending" | "running"));
    if deletion_in_progress {
        return Err((
            StatusCode::CONFLICT,
            Json(ErrorView {
                error: "this server is being deleted".into(),
            }),
        ));
    }

    let mut manager = state.inner.write().await;
    if let Some(record) = manager.processes.get(&id) {
        if record.pid.is_some_and(process_is_alive) {
            if record.world_id.as_deref() != Some(input.world_id.as_str()) {
                return Err((
                    StatusCode::CONFLICT,
                    Json(ErrorView {
                        error: "this process is already running a different world".into(),
                    }),
                ));
            }
            return Ok(Json(ProcessView::from(record)));
        }
    }

    let logs_dir = world_logs_dir(&state.logs_dir, &world_id);
    fs::create_dir_all(&logs_dir)
        .await
        .map_err(|error| internal_error(error.to_string()))?;
    let (log_path, mut log_file) = open_daily_log(&logs_dir).await.map_err(internal_error)?;
    let run_id = Uuid::new_v4().to_string();
    let started_at = Local::now().format("%Y-%m-%d %H:%M:%S%.3f").to_string();
    let is_restart = manager
        .processes
        .get(&id)
        .is_some_and(|record| record.run_id.is_some());
    log_file
        .write_all(
            format!(
                "\n=== Starting run {run_id} at {started_at} ===\n=== Activity {} {started_at} ===\n",
                if is_restart {
                    "server_restarted"
                } else {
                    "server_started"
                }
            )
            .as_bytes(),
        )
        .await
        .map_err(|error| internal_error(error.to_string()))?;
    log_file
        .flush()
        .await
        .map_err(|error| internal_error(error.to_string()))?;
    let run_offset = log_file
        .metadata()
        .await
        .map_err(|error| internal_error(error.to_string()))?
        .len();
    let stderr = log_file
        .try_clone()
        .await
        .map_err(|error| internal_error(error.to_string()))?;
    let console_dir = state.data_dir.join("console");
    fs::create_dir_all(&console_dir)
        .await
        .map_err(|error| internal_error(error.to_string()))?;
    let console_fifo = console_dir.join(format!("{id}.stdin"));
    ensure_fifo(&console_fifo).map_err(internal_error)?;
    let console_file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&console_fifo)
        .map_err(|error| internal_error(error.to_string()))?;
    let console_stdin = console_file
        .try_clone()
        .map_err(|error| internal_error(error.to_string()))?;
    
    // For on-demand servers, use offset port for the actual server process
    // The UDP proxy will bind to the public port and forward to this offset port
    let server_port = if input.on_demand {
        input.port + 10000
    } else {
        input.port
    };
    
    let server_input = StartServer {
        world_id: input.world_id.clone(),
        game: input.game.clone(),
        port: server_port,
        max_players: input.max_players,
        on_demand: input.on_demand,
        no_exit: input.no_exit,
        idle_timeout_secs: input.idle_timeout_secs,
    };
    
    let args = blockheads_server_args(&server_input);
    let preload = plugin_preload(&state, &id).await;
    let mut command = blockheads_server_command(&state, preload.as_deref());
    command
        .args(&args)
        .current_dir(&state.server_cwd)
        .stdin(std::process::Stdio::from(console_stdin))
        .stdout(log_file.into_std().await)
        .stderr(stderr.into_std().await);
    let child = command.spawn().map_err(|error| {
        (
            StatusCode::BAD_REQUEST,
            Json(ErrorView {
                error: format!("unable to start Blockheads server: {error}"),
            }),
        )
    })?;

    let pid = child.id();
    manager.children.insert(id.clone(), child);
    manager
        .console_inputs
        .insert(id.clone(), fs::File::from_std(console_file));
    let timestamp = now();
    let record = manager
        .processes
        .entry(id.clone())
        .or_insert_with(|| ProcessRecord {
            id: id.clone(),
            command: String::new(),
            args: Vec::new(),
            cwd: None,
            env: HashMap::new(),
            auto_restart: false,
            pid: None,
            status: ProcessStatus::Stopped,
            created_at: timestamp,
            updated_at: timestamp,
            world_id: None,
            game: None,
            run_id: None,
            run_started_at: None,
            console_fifo: None,
            log_path: None,
            run_offset: 0,
            detached: false,
            on_demand: false,
            on_demand_ready: false,
            public_port: 0,
            no_exit: false,
            idle_timeout_secs: None,
        });
    record.command = state.server_binary.to_string_lossy().into_owned();
    record.args = args;
    record.cwd = Some(state.server_cwd.to_string_lossy().into_owned());
    record.world_id = Some(input.world_id);
    record.game = Some(input.game);
    record.pid = pid;
    record.status = ProcessStatus::Running;
    record.run_id = Some(run_id);
    record.run_started_at = Some(timestamp);
    record.console_fifo = Some(console_fifo);
    record.log_path = Some(log_path);
    record.run_offset = run_offset;
    record.detached = false;
    record.on_demand = input.on_demand;
    record.on_demand_ready = !input.on_demand;
    record.public_port = input.port; // Store original public port for proxy
    record.no_exit = input.no_exit;
    record.idle_timeout_secs = input.idle_timeout_secs;
    record.updated_at = timestamp;

    persist_records(&state, &manager.processes)
        .await
        .map_err(internal_error)?;
    Ok(Json(ProcessView::from(
        manager.processes.get(&id).expect("record exists"),
    )))
}

async fn stop_process(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<ProcessView>, (StatusCode, Json<ErrorView>)> {
    validate_id(&id)?;
    let mut manager = state.inner.write().await;
    let (pid, was_active) = {
        let record = manager
            .processes
            .get(&id)
            .ok_or_else(|| not_found("process not found"))?;
        (record.pid, record.status == ProcessStatus::Running)
    };
    if let Some(pid) = pid {
        if process_is_alive(pid) {
            if let Some(child) = manager.children.get_mut(&id) {
                send_signal(pid, "TERM").map_err(internal_error)?;
                match tokio::time::timeout(std::time::Duration::from_secs(5), child.wait()).await {
                    Ok(Ok(_)) => {}
                    Ok(Err(error)) => return Err(internal_error(error.to_string())),
                    Err(_) => child
                        .kill()
                        .await
                        .map_err(|error| internal_error(error.to_string()))?,
                }
            } else {
                terminate(pid).await.map_err(internal_error)?;
            }
        }
    }
    manager.children.remove(&id);
    manager.console_inputs.remove(&id);
    let record = manager
        .processes
        .get_mut(&id)
        .ok_or_else(|| not_found("process not found"))?;
    record.pid = None;
    record.status = ProcessStatus::Stopped;
    record.detached = false;
    record.on_demand = false; // Disable on-demand when explicitly stopped
    record.on_demand_ready = false;
    record.updated_at = now();
    let stopped_log = (was_active && record.game.as_deref() == Some("blockheads_1"))
        .then(|| record.log_path.clone())
        .flatten();
    if let Some(log_path) = stopped_log {
        append_server_activity(&log_path, "server_stopped", now_activity_timestamp())
            .await
            .map_err(internal_error)?;
    }
    persist_records(&state, &manager.processes)
        .await
        .map_err(internal_error)?;
    Ok(Json(ProcessView::from(
        manager.processes.get(&id).expect("record exists"),
    )))
}

async fn disconnect_process(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<ProcessView>, (StatusCode, Json<ErrorView>)> {
    validate_id(&id)?;
    let mut manager = state.inner.write().await;
    let record = manager
        .processes
        .get_mut(&id)
        .ok_or_else(|| not_found("process not found"))?;
    if !record.pid.is_some_and(process_is_alive) {
        return Err(not_found("process is not running"));
    }
    record.detached = true;
    record.updated_at = now();
    persist_records(&state, &manager.processes)
        .await
        .map_err(internal_error)?;
    Ok(Json(ProcessView::from(
        manager.processes.get(&id).expect("record exists"),
    )))
}

async fn reconnect_process(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<ProcessView>, (StatusCode, Json<ErrorView>)> {
    validate_id(&id)?;
    let mut manager = state.inner.write().await;
    let record = manager
        .processes
        .get_mut(&id)
        .ok_or_else(|| not_found("process not found"))?;
    if !record.pid.is_some_and(process_is_alive) {
        record.pid = None;
        record.status = ProcessStatus::Exited;
        record.updated_at = now();
        return Err(not_found("process is not running"));
    }
    record.status = ProcessStatus::Running;
    record.detached = false;
    record.updated_at = now();
    persist_records(&state, &manager.processes)
        .await
        .map_err(internal_error)?;
    Ok(Json(ProcessView::from(
        manager.processes.get(&id).expect("record exists"),
    )))
}

async fn restart_process(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<ProcessView>, (StatusCode, Json<ErrorView>)> {
    let _ = stop_process(State(state.clone()), Path(id.clone())).await?;
    start_process(State(state), Path(id)).await
}

async fn delete_process(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<StatusCode, (StatusCode, Json<ErrorView>)> {
    let _ = stop_process(State(state.clone()), Path(id.clone())).await?;
    let mut manager = state.inner.write().await;
    manager.processes.remove(&id);
    persist_records(&state, &manager.processes)
        .await
        .map_err(internal_error)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn process_logs(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<LogView>, (StatusCode, Json<ErrorView>)> {
    validate_id(&id)?;
    let manager = state.inner.read().await;
    if !manager.processes.contains_key(&id) {
        return Err(not_found("process not found"));
    }
    drop(manager);
    let path = state.data_dir.join("logs").join(format!("{id}.log"));
    let content = match fs::read_to_string(path).await {
        Ok(content) => content,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(error) => return Err(internal_error(error.to_string())),
    };
    let content = content
        .chars()
        .rev()
        .take(64 * 1024)
        .collect::<String>()
        .chars()
        .rev()
        .collect();
    Ok(Json(LogView {
        process_id: id,
        content,
    }))
}

async fn server_logs(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(query): Query<LogQuery>,
) -> Result<Json<ServerLogView>, (StatusCode, Json<ErrorView>)> {
    validate_id(&id)?;
    let wait = query.wait.unwrap_or(20).min(25);
    let started = tokio::time::Instant::now();

    loop {
        let (path, run_id, run_offset, status) = {
            let manager = state.inner.read().await;
            let Some(record) = manager.processes.get(&id) else {
                return Ok(Json(ServerLogView {
                    process_id: id,
                    run_id: None,
                    offset: 0,
                    content: String::new(),
                    status: ProcessStatus::Stopped,
                }));
            };
            (
                record.log_path.clone(),
                record.run_id.clone(),
                record.run_offset,
                record.status.clone(),
            )
        };

        let offset = match query.run_id.as_deref() {
            None => run_offset,
            Some(requested_run) if Some(requested_run) != run_id.as_deref() => run_offset,
            Some(_) => query.offset.unwrap_or(run_offset),
        };
        let Some(path) = path else {
            return Ok(Json(ServerLogView {
                process_id: id,
                run_id,
                offset: 0,
                content: String::new(),
                status,
            }));
        };
        let (content, next_offset) = match fs::File::open(path).await {
            Ok(mut file) => {
                let file_length = file
                    .metadata()
                    .await
                    .map_err(|error| internal_error(error.to_string()))?
                    .len();
                let safe_offset = offset.min(file_length);
                file.seek(std::io::SeekFrom::Start(safe_offset))
                    .await
                    .map_err(|error| internal_error(error.to_string()))?;
                let mut bytes = Vec::new();
                file.read_to_end(&mut bytes)
                    .await
                    .map_err(|error| internal_error(error.to_string()))?;
                (
                    String::from_utf8_lossy(&bytes).into_owned(),
                    safe_offset + bytes.len() as u64,
                )
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => (String::new(), 0),
            Err(error) => return Err(internal_error(error.to_string())),
        };
        if !content.is_empty()
            || status != ProcessStatus::Running
            || wait == 0
            || started.elapsed() >= std::time::Duration::from_secs(wait)
        {
            return Ok(Json(ServerLogView {
                process_id: id,
                run_id,
                offset: next_offset,
                content,
                status,
            }));
        }
        tokio::time::sleep(std::time::Duration::from_millis(400)).await;
    }
}

async fn server_log_files(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Vec<ServerLogFileView>>, (StatusCode, Json<ErrorView>)> {
    validate_id(&id)?;
    let record = {
        let manager = state.inner.read().await;
        manager.processes.get(&id).cloned()
    };
    let Some(record) = record.filter(|record| record.game.as_deref() == Some("blockheads_1"))
    else {
        return Ok(Json(Vec::new()));
    };
    let Some(log_path) = record.log_path else {
        return Ok(Json(Vec::new()));
    };
    let Some(logs_dir) = log_path.parent() else {
        return Err(internal_error("server log path has no parent directory"));
    };

    let mut entries = fs::read_dir(logs_dir)
        .await
        .map_err(|error| internal_error(error.to_string()))?;
    let mut log_files = Vec::new();
    while let Some(entry) = entries
        .next_entry()
        .await
        .map_err(|error| internal_error(error.to_string()))?
    {
        let path = entry.path();
        let Some(date) = path.file_stem().and_then(|stem| stem.to_str()) else {
            continue;
        };
        if path.extension().is_none_or(|extension| extension != "log")
            || NaiveDate::parse_from_str(date, "%Y-%m-%d").is_err()
        {
            continue;
        }
        let metadata = entry
            .metadata()
            .await
            .map_err(|error| internal_error(error.to_string()))?;
        if !metadata.is_file() {
            continue;
        }
        let (from, till) = read_log_time_range(&path)
            .await
            .map_err(|error| internal_error(error))?;
        log_files.push(ServerLogFileView {
            date: date.to_string(),
            from,
            till,
            size_bytes: metadata.len(),
        });
    }
    log_files.sort_by(|left, right| right.date.cmp(&left.date));
    Ok(Json(log_files))
}

async fn server_log_file(
    State(state): State<AppState>,
    Path((id, date)): Path<(String, String)>,
) -> Result<Response, (StatusCode, Json<ErrorView>)> {
    validate_id(&id)?;
    if NaiveDate::parse_from_str(&date, "%Y-%m-%d").is_err() {
        return Err(not_found("log file not found"));
    }
    let record = {
        let manager = state.inner.read().await;
        manager.processes.get(&id).cloned()
    };
    let Some(record) = record.filter(|record| record.game.as_deref() == Some("blockheads_1"))
    else {
        return Err(not_found("log file not found"));
    };
    let Some(log_path) = record.log_path else {
        return Err(not_found("log file not found"));
    };
    let Some(logs_dir) = log_path.parent() else {
        return Err(internal_error("server log path has no parent directory"));
    };
    let path = logs_dir.join(format!("{date}.log"));
    let contents = fs::read(path).await.map_err(|error| {
        if error.kind() == std::io::ErrorKind::NotFound {
            not_found("log file not found")
        } else {
            internal_error(error.to_string())
        }
    })?;
    let mut response = Response::new(Body::from(String::from_utf8_lossy(&contents).into_owned()));
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    Ok(response)
}

async fn load_plugin_manifest(state: &AppState) -> Result<Vec<PluginSpec>, String> {
    let path = state.plugins_dir.join("plugins.json");
    let contents = fs::read_to_string(&path)
        .await
        .map_err(|error| format!("unable to read {}: {error}", path.display()))?;
    let manifest: PluginManifest =
        serde_json::from_str(&contents).map_err(|error| format!("invalid plugins.json: {error}"))?;
    let plugins = manifest
        .plugins
        .into_iter()
        .filter(|spec| {
            let valid = spec.file.ends_with(".so") && !spec.file.contains("..");
            if !valid {
                warn!(plugin = %spec.id, file = %spec.file, "skipping plugin with unsafe file path");
            }
            valid
        })
        .collect();
    Ok(plugins)
}

fn plugin_path(state: &AppState, spec: &PluginSpec) -> PathBuf {
    state.plugins_dir.join(&spec.file)
}

fn plugin_view(
    state: &AppState,
    spec: &PluginSpec,
    enabled_ids: Option<&HashSet<String>>,
) -> PluginView {
    PluginView {
        id: spec.id.clone(),
        title: spec.title.clone(),
        description: spec.description.clone(),
        category: spec.category.clone(),
        critical: spec.critical,
        enabled: spec.critical || enabled_ids.is_some_and(|ids| ids.contains(spec.id.as_str())),
        available: plugin_path(state, spec).is_file(),
    }
}

fn plugin_list_view(
    state: &AppState,
    plugins: &[PluginSpec],
    enabled_ids: Option<&HashSet<String>>,
    server_running: bool,
) -> PluginListView {
    PluginListView {
        plugins: plugins
            .iter()
            .map(|spec| plugin_view(state, spec, enabled_ids))
            .collect(),
        server_running,
    }
}

async fn server_plugin_state(
    state: &AppState,
    id: &str,
) -> (Option<HashSet<String>>, bool) {
    let overrides = state.plugin_overrides.read().await;
    let manager = state.inner.read().await;
    let running = manager
        .processes
        .get(id)
        .is_some_and(|record| record.status == ProcessStatus::Running);
    (overrides.get(id).cloned(), running)
}

async fn list_server_plugins(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<PluginListView>, (StatusCode, Json<ErrorView>)> {
    validate_id(&id)?;
    let plugins = load_plugin_manifest(&state)
        .await
        .map_err(|error| {
            warn!(%error, "failed to load plugin manifest");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ErrorView {
                    error: "unable to load plugin manifest".into(),
                }),
            )
        })?;
    let (enabled_ids, server_running) = server_plugin_state(&state, &id).await;
    Ok(Json(plugin_list_view(
        &state,
        &plugins,
        enabled_ids.as_ref(),
        server_running,
    )))
}

async fn set_server_plugin(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(input): Json<SetPlugin>,
) -> Result<Json<PluginListView>, (StatusCode, Json<ErrorView>)> {
    validate_id(&id)?;
    let plugins = load_plugin_manifest(&state)
        .await
        .map_err(|error| {
            warn!(%error, "failed to load plugin manifest");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ErrorView {
                    error: "unable to load plugin manifest".into(),
                }),
            )
        })?;
    let spec = plugins
        .iter()
        .find(|spec| spec.id == input.plugin_id)
        .ok_or_else(|| not_found("plugin not found"))?;
    if spec.critical && !input.enabled {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ErrorView {
                error: "critical patches are always enabled".into(),
            }),
        ));
    }

    {
        let mut overrides = state.plugin_overrides.write().await;
        let enabled_ids = overrides.entry(id.clone()).or_default();
        if input.enabled {
            enabled_ids.insert(spec.id.clone());
        } else {
            enabled_ids.remove(&spec.id);
        }
        persist_plugin_overrides(&state, &overrides)
            .await
            .map_err(internal_error)?;
    }

    let (enabled_ids, server_running) = server_plugin_state(&state, &id).await;
    Ok(Json(plugin_list_view(
        &state,
        &plugins,
        enabled_ids.as_ref(),
        server_running,
    )))
}

async fn load_plugin_overrides(state: &AppState) -> Result<(), Box<dyn std::error::Error>> {
    let path = state.data_dir.join("plugin-overrides.json");
    let contents = match fs::read_to_string(path).await {
        Ok(contents) => contents,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    let overrides: HashMap<String, HashSet<String>> = serde_json::from_str(&contents)?;
    let mut stored = state.plugin_overrides.write().await;
    *stored = overrides;
    Ok(())
}

async fn persist_plugin_overrides(
    state: &AppState,
    overrides: &HashMap<String, HashSet<String>>,
) -> Result<(), String> {
    let path = state.data_dir.join("plugin-overrides.json");
    let temporary = state.data_dir.join("plugin-overrides.json.tmp");
    let contents = serde_json::to_vec_pretty(overrides).map_err(|error| error.to_string())?;
    let mut file = fs::File::create(&temporary)
        .await
        .map_err(|error| error.to_string())?;
    file.write_all(&contents)
        .await
        .map_err(|error| error.to_string())?;
    file.sync_all().await.map_err(|error| error.to_string())?;
    fs::rename(temporary, path)
        .await
        .map_err(|error| error.to_string())
}

fn blockheads_server_command(state: &AppState, preload: Option<&str>) -> Command {
    const LD_LINUX: &str = "/lib64/ld-linux-x86-64.so.2";
    // Server output is redirected to log files, so compact_logging would see a
    // non-TTY stderr and disable colours. Force them on; the dashboard renders
    // the ANSI codes.
    let mut command = if let Some(list) = preload {
        if FsPath::new(LD_LINUX).is_file() {
            // Launch through the dynamic linker so plugins only apply to the
            // server process. LD_PRELOAD would leak into child processes
            // (e.g. the sh -c commands GNUstep spawns at startup), where the
            // plugins' constructors crash on missing ObjC symbols.
            let argv0 = state
                .server_binary
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or("blockheads_server171");
            let mut command = Command::new(LD_LINUX);
            command
                .arg("--preload")
                .arg(list)
                .arg("--argv0")
                .arg(argv0)
                .arg(&state.server_binary);
            command
        } else {
            let mut command = Command::new(&state.server_binary);
            command.env("LD_PRELOAD", list);
            command
        }
    } else {
        Command::new(&state.server_binary)
    };
    command.env("BH_LOG_COLOR", "always");
    command
}

async fn plugin_preload(state: &AppState, server_id: &str) -> Option<String> {
    let plugins = match load_plugin_manifest(state).await {
        Ok(plugins) => plugins,
        Err(error) => {
            warn!(%error, "unable to load plugin manifest for server start");
            return None;
        }
    };
    let enabled_ids = state.plugin_overrides.read().await.get(server_id).cloned();
    let mut paths = Vec::new();
    for spec in &plugins {
        if !spec.critical && !enabled_ids.as_ref().is_some_and(|ids| ids.contains(&spec.id)) {
            continue;
        }
        let path = plugin_path(state, spec);
        if path.is_file() {
            paths.push(path.to_string_lossy().into_owned());
        } else {
            warn!(plugin = %spec.id, path = %path.display(), "plugin binary missing, skipping");
        }
    }
    // anti_dos_attacks must initialize before the other patches so its hooks
    // win; ld.so runs preloaded constructors in reverse list order, so keep
    // it last in the preload list.
    paths.sort_by_key(|path| path.ends_with("anti_dos_attacks.so"));
    if paths.is_empty() {
        return None;
    }
    let mut preload = env::var("LD_PRELOAD").unwrap_or_default();
    if !preload.is_empty() {
        preload.push(':');
    }
    preload.push_str(&paths.join(":"));
    Some(preload)
}

async fn read_log_time_range(path: &FsPath) -> Result<(Option<String>, Option<String>), String> {
    // CompactLogging lines carry only "HH:MM:SS.mmm"; the log filename supplies
    // the date so timestamps still sort and display correctly.
    let file_date = path
        .file_stem()
        .and_then(|stem| stem.to_str())
        .and_then(|stem| NaiveDate::parse_from_str(stem, "%Y-%m-%d").ok());
    let file = fs::File::open(path)
        .await
        .map_err(|error| error.to_string())?;
    let mut lines = BufReader::new(file);
    let mut from = None;
    let mut till = None;
    let mut line = Vec::new();
    while lines
        .read_until(b'\n', &mut line)
        .await
        .map_err(|error| error.to_string())?
        > 0
    {
        if let Some(timestamp) =
            parse_log_timestamp(&String::from_utf8_lossy(&line), file_date)
        {
            from.get_or_insert_with(|| timestamp.clone());
            till = Some(timestamp);
        }
        line.clear();
    }
    Ok((from, till))
}

fn parse_log_timestamp(line: &str, file_date: Option<NaiveDate>) -> Option<String> {
    let fields: Vec<_> = line.split_whitespace().collect();
    for pair in fields.windows(2) {
        let time = pair[1].trim_end_matches("===");
        if let Ok(date) = NaiveDate::parse_from_str(pair[0], "%Y-%m-%d") {
            if let Ok(timestamp) = NaiveDateTime::parse_from_str(
                &format!("{} {time}", date.format("%Y-%m-%d")),
                "%Y-%m-%d %H:%M:%S%.f",
            ) {
                return Some(timestamp.format("%Y-%m-%d %H:%M:%S%.3f").to_string());
            }
        }
    }
    // CompactLogging format: "HH:MM:SS.mmm ..." — combine with the file date.
    let date = file_date?;
    let time = fields.first()?;
    let timestamp = NaiveDateTime::parse_from_str(
        &format!("{} {time}", date.format("%Y-%m-%d")),
        "%Y-%m-%d %H:%M:%S%.f",
    )
    .ok()?;
    Some(timestamp.format("%Y-%m-%d %H:%M:%S%.3f").to_string())
}

async fn server_status(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<ServerStatusView>, (StatusCode, Json<ErrorView>)> {
    validate_id(&id)?;
    let record = {
        let manager = state.inner.read().await;
        manager.processes.get(&id).cloned()
    };
    let Some(record) = record else {
        return Ok(Json(ServerStatusView {
            process_id: id,
            status: ProcessStatus::Stopped,
            player_count: 0,
            uptime_seconds: 0,
        }));
    };

    let is_running =
        record.status == ProcessStatus::Running && (record.pid.is_some_and(process_is_alive) || record.on_demand);
    let player_count = if is_running && record.pid.is_some_and(process_is_alive) {
        if record.log_path.is_none() {
            return Err(internal_error("running server has no log path"));
        }
        count_record_players(&record).await.map_err(internal_error)?
    } else {
        0
    };
    let current_time = now();
    let uptime_seconds = if is_running {
        current_time.saturating_sub(
            record
                .run_started_at
                .unwrap_or(record.updated_at)
                .min(current_time),
        )
    } else {
        0
    };

    Ok(Json(ServerStatusView {
        process_id: id,
        status: if is_running {
            ProcessStatus::Running
        } else {
            ProcessStatus::Stopped
        },
        player_count,
        uptime_seconds,
    }))
}

async fn server_activity(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Vec<ServerActivity>>, (StatusCode, Json<ErrorView>)> {
    validate_id(&id)?;
    let record = {
        let manager = state.inner.read().await;
        manager.processes.get(&id).cloned()
    };
    let Some(record) = record.filter(|record| record.game.as_deref() == Some("blockheads_1"))
    else {
        return Ok(Json(Vec::new()));
    };
    let Some(log_path) = record.log_path else {
        return Ok(Json(Vec::new()));
    };
    let Some(logs_dir) = log_path.parent() else {
        return Err(internal_error("server log path has no parent directory"));
    };
    let mut entries = fs::read_dir(logs_dir)
        .await
        .map_err(|error| internal_error(error.to_string()))?;
    let mut paths = Vec::new();
    while let Some(entry) = entries
        .next_entry()
        .await
        .map_err(|error| internal_error(error.to_string()))?
    {
        let path = entry.path();
        if path.extension().is_some_and(|extension| extension == "log") {
            paths.push(path);
        }
    }
    paths.sort_by(|left, right| right.file_name().cmp(&left.file_name()));

    // Log files are named by run start date and runs are sequential, so files
    // sorted newest-first contain the newest events first. Read each file in
    // full and stop once enough events are collected — older files cannot
    // contain anything newer than the runs already processed.
    let mut activities = Vec::new();
    for path in paths {
        let bytes = fs::read(&path)
            .await
            .map_err(|error| internal_error(error.to_string()))?;
        activities.extend(parse_server_activities(&String::from_utf8_lossy(&bytes)));
        if activities.len() >= 5 {
            break;
        }
    }
    Ok(Json(latest_server_activities(activities)))
}

async fn delete_server(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(input): Json<DeleteServer>,
) -> Result<(StatusCode, Json<ServerDeletionView>), (StatusCode, Json<ErrorView>)> {
    validate_id(&id)?;
    if !valid_world_id(&input.world_id) {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ErrorView {
                error: "invalid world ID".into(),
            }),
        ));
    }

    let mut jobs = state.deletion_jobs.write().await;
    if let Some(existing) = jobs.values().find(|job| {
        job.server_id == id
            && job.world_id == input.world_id
            && matches!(job.status.as_str(), "pending" | "running" | "completed")
    }) {
        return Ok((
            StatusCode::ACCEPTED,
            Json(ServerDeletionView {
                id: existing.id.clone(),
                server_id: existing.server_id.clone(),
                status: existing.status.clone(),
                error: existing.error.clone(),
            }),
        ));
    }

    let job = ServerDeletionJob {
        id: Uuid::new_v4().to_string(),
        server_id: id,
        world_id: input.world_id,
        status: "pending".into(),
        error: None,
    };
    jobs.insert(job.id.clone(), job.clone());
    persist_deletion_jobs(&state, &jobs)
        .await
        .map_err(internal_error)?;
    drop(jobs);

    let worker_state = state.clone();
    let job_id = job.id.clone();
    tokio::spawn(async move {
        run_server_deletion(worker_state, job_id).await;
    });

    Ok((
        StatusCode::ACCEPTED,
        Json(ServerDeletionView {
            id: job.id,
            server_id: job.server_id,
            status: job.status,
            error: None,
        }),
    ))
}

async fn get_server_deletion(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<ServerDeletionView>, (StatusCode, Json<ErrorView>)> {
    validate_id(&id)?;
    let jobs = state.deletion_jobs.read().await;
    jobs.get(&id)
        .map(|job| {
            Json(ServerDeletionView {
                id: job.id.clone(),
                server_id: job.server_id.clone(),
                status: job.status.clone(),
                error: job.error.clone(),
            })
        })
        .ok_or_else(|| not_found("deletion job not found"))
}

async fn run_server_deletion(state: AppState, job_id: String) {
    let job = {
        let mut jobs = state.deletion_jobs.write().await;
        let Some(job) = jobs.get_mut(&job_id) else {
            return;
        };
        job.status = "running".into();
        job.error = None;
        let job = job.clone();
        if let Err(error) = persist_deletion_jobs(&state, &jobs).await {
            error!(deletion_id = %job_id, %error, "failed to persist server deletion state");
            return;
        }
        job
    };

    let result = async {
        let has_process = state
            .inner
            .read()
            .await
            .processes
            .contains_key(&job.server_id);
        if has_process {
            let _ = stop_process(State(state.clone()), Path(job.server_id.clone()))
                .await
                .map_err(|(_, Json(error))| error.error)?;
        }

        match fs::canonicalize(&state.saves_dir).await {
            Ok(saves_root) => {
                let world_path = saves_root.join(&job.world_id);
                match fs::symlink_metadata(&world_path).await {
                    Ok(metadata) if metadata.file_type().is_symlink() => {
                        return Err(
                            "world directory is a symbolic link; refusing to remove it".into()
                        );
                    }
                    Ok(metadata) if metadata.is_dir() => {
                        force_remove_world_dir(&world_path)
                            .await
                            .map_err(|error| error.to_string())?;
                    }
                    Ok(_) => return Err("world path exists but is not a directory".into()),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error.to_string()),
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.to_string()),
        }

        let mut manager = state.inner.write().await;
        manager.processes.remove(&job.server_id);
        manager.children.remove(&job.server_id);
        drop(manager.console_inputs.remove(&job.server_id));
        persist_records(&state, &manager.processes).await?;
        drop(manager);
        let console_fifo = state
            .data_dir
            .join("console")
            .join(format!("{}.stdin", job.server_id));
        match fs::remove_file(console_fifo).await {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.to_string()),
        }
        Ok::<(), String>(())
    }
    .await;

    if let Err(error) = &result {
        warn!(deletion_id = %job_id, server_id = %job.server_id, %error, "server deletion failed");
    }

    let mut jobs = state.deletion_jobs.write().await;
    if let Some(job) = jobs.get_mut(&job_id) {
        match result {
            Ok(()) => {
                job.status = "completed".into();
                job.error = None;
            }
            Err(error) => {
                job.status = "failed".into();
                job.error = Some(error);
            }
        }
        if let Err(error) = persist_deletion_jobs(&state, &jobs).await {
            error!(deletion_id = %job_id, %error, "failed to persist server deletion result");
        }
    }
}

async fn server_command(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(input): Json<ServerCommand>,
) -> Result<StatusCode, (StatusCode, Json<ErrorView>)> {
    validate_id(&id)?;
    let command = input.command.trim();
    if command.is_empty()
        || command.len() > 512
        || command.chars().any(|character| character.is_control())
    {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ErrorView {
                error: "command must be a single non-empty line of at most 512 characters".into(),
            }),
        ));
    }

    let mut manager = state.inner.write().await;
    let record = manager
        .processes
        .get(&id)
        .ok_or_else(|| not_found("server process not found"))?;
    if record.game.as_deref() != Some("blockheads_1") {
        return Err((
            StatusCode::NOT_IMPLEMENTED,
            Json(ErrorView {
                error: "console commands are only available for Blockheads 1".into(),
            }),
        ));
    }
    let pid = record
        .pid
        .filter(|pid| process_is_alive(*pid))
        .ok_or_else(|| {
            (
                StatusCode::CONFLICT,
                Json(ErrorView {
                    error: "server is not running".into(),
                }),
            )
        })?;

    let console_fifo = record.console_fifo.clone().ok_or_else(|| {
        (
            StatusCode::CONFLICT,
            Json(ErrorView {
                error: "restart this server once to enable console commands".into(),
            }),
        )
    })?;
    if !manager.console_inputs.contains_key(&id) {
        if !process_is_alive(pid) {
            return Err(not_found("server is not running"));
        }
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&console_fifo)
            .map_err(|error| {
                internal_error(format!("unable to open server console input: {error}"))
            })?;
        manager
            .console_inputs
            .insert(id.clone(), fs::File::from_std(file));
    }
    let mut line = command.as_bytes().to_vec();
    line.push(b'\n');
    let stdin = manager
        .console_inputs
        .get_mut(&id)
        .expect("console input was opened");
    stdin
        .write_all(&line)
        .await
        .map_err(|error| internal_error(format!("unable to send console command: {error}")))?;
    stdin
        .flush()
        .await
        .map_err(|error| internal_error(format!("unable to flush console command: {error}")))?;
    Ok(StatusCode::NO_CONTENT)
}

async fn count_record_players(record: &ProcessRecord) -> Result<usize, String> {
    let Some(log_path) = record.log_path.as_ref() else {
        return Ok(0);
    };
    let mut file = fs::File::open(log_path)
        .await
        .map_err(|error| error.to_string())?;
    let file_length = file
        .metadata()
        .await
        .map_err(|error| error.to_string())?
        .len();
    const MAX_PLAYER_LOG_BYTES: u64 = 256 * 1024;
    let log_start = record
        .run_offset
        .max(file_length.saturating_sub(MAX_PLAYER_LOG_BYTES));
    file.seek(std::io::SeekFrom::Start(log_start))
        .await
        .map_err(|error| error.to_string())?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .await
        .map_err(|error| error.to_string())?;
    Ok(count_active_players(&String::from_utf8_lossy(&bytes)))
}

fn count_active_players(log: &str) -> usize {
    let mut players = HashSet::new();
    for line in log.lines() {
        let lower = line.to_ascii_lowercase();
        let parsed = [
            ("player connected:", true),
            ("player disconnected:", false),
            (" - player connected ", true),
            (" - player disconnected ", false),
        ]
        .iter()
        .find_map(|(marker, connected)| {
            lower
                .find(marker)
                .map(|index| (*connected, &line[index + marker.len()..]))
        });
        let Some((connected, raw_name)) = parsed else {
            continue;
        };
        let name = raw_name
            .split(" (")
            .next()
            .unwrap_or_default()
            .split('|')
            .next()
            .unwrap_or_default()
            .trim()
            .to_lowercase();
        if name.is_empty() {
            continue;
        }
        if connected {
            players.insert(name);
        } else {
            players.remove(&name);
        }
    }
    players.len()
}

async fn load_records(state: &AppState) -> Result<(), Box<dyn std::error::Error>> {
    let path = state.data_dir.join("processes.json");
    let contents = match fs::read_to_string(path).await {
        Ok(contents) => contents,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    let records: HashMap<String, ProcessRecord> = serde_json::from_str(&contents)?;
    let mut manager = state.inner.write().await;
    manager.processes = records;
    for record in manager.processes.values_mut() {
        if let Some(pid) = record.pid {
            if process_is_alive(pid) {
                record.status = ProcessStatus::Running;
                if record.run_started_at.is_none() {
                    record.run_started_at = Some(record.updated_at);
                }
            } else {
                record.pid = None;
                // On-demand servers stay "running" (standby) while waiting for a player
                record.status = if record.on_demand && record.status != ProcessStatus::Stopped {
                    ProcessStatus::Running
                } else {
                    ProcessStatus::Exited
                };
            }
        }
    }
    persist_records(state, &manager.processes).await?;
    Ok(())
}

async fn load_deletion_jobs(state: &AppState) -> Result<(), Box<dyn std::error::Error>> {
    let path = state.data_dir.join("server-deletions.json");
    let contents = match fs::read_to_string(path).await {
        Ok(contents) => contents,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    let mut jobs: HashMap<String, ServerDeletionJob> = serde_json::from_str(&contents)?;
    for job in jobs.values_mut() {
        if matches!(job.status.as_str(), "pending" | "running") {
            job.status = "pending".into();
            job.error = None;
        }
    }
    let mut stored_jobs = state.deletion_jobs.write().await;
    *stored_jobs = jobs;
    persist_deletion_jobs(state, &stored_jobs).await?;
    Ok(())
}

async fn resume_server_deletions(state: AppState) {
    let pending: Vec<String> = state
        .deletion_jobs
        .read()
        .await
        .values()
        .filter(|job| job.status == "pending")
        .map(|job| job.id.clone())
        .collect();
    for job_id in pending {
        let worker_state = state.clone();
        tokio::spawn(async move {
            run_server_deletion(worker_state, job_id).await;
        });
    }
}

async fn persist_deletion_jobs(
    state: &AppState,
    jobs: &HashMap<String, ServerDeletionJob>,
) -> Result<(), String> {
    let path = state.data_dir.join("server-deletions.json");
    let temporary = state.data_dir.join("server-deletions.json.tmp");
    let contents = serde_json::to_vec_pretty(jobs).map_err(|error| error.to_string())?;
    let mut file = fs::File::create(&temporary)
        .await
        .map_err(|error| error.to_string())?;
    file.write_all(&contents)
        .await
        .map_err(|error| error.to_string())?;
    file.sync_all().await.map_err(|error| error.to_string())?;
    fs::rename(temporary, path)
        .await
        .map_err(|error| error.to_string())
}

async fn reconcile(state: &AppState) -> Result<(), String> {
    let mut manager = state.inner.write().await;
    let ids: Vec<String> = manager.processes.keys().cloned().collect();
    for id in ids {
        let Some(record) = manager.processes.get_mut(&id) else {
            continue;
        };
        if let Some(pid) = record.pid {
            if !process_is_alive(pid) {
                record.pid = None;
                // On-demand servers stay "running" (standby) while waiting for a player
                record.status = if record.on_demand && record.status != ProcessStatus::Stopped {
                    ProcessStatus::Running
                } else {
                    ProcessStatus::Exited
                };
                record.updated_at = now();
                if record.auto_restart {
                    warn!(process_id = %id, "managed process exited; restart is enabled");
                }
            }
        }
    }
    persist_records(state, &manager.processes).await
}

async fn monitor_processes(state: AppState) {
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(2));
    loop {
        interval.tick().await;
        let restart_ids = {
            let mut manager = state.inner.write().await;
            let mut restart_ids = Vec::new();
            
            // Check for "World load complete." in logs of running on-demand servers
            let process_ids: Vec<String> = manager.processes.keys().cloned().collect();
            for id in process_ids {
                if let Some(record) = manager.processes.get(&id) {
                    if record.on_demand && !record.on_demand_ready && record.status == ProcessStatus::Running {
                        if let Some(log_path) = &record.log_path {
                            if let Ok(content) = check_log_for_world_complete(log_path, record.run_offset).await {
                                if content {
                                    info!(process_id = %id, "World load complete detected, marking server as ready");
                                    if let Some(r) = manager.processes.get_mut(&id) {
                                        r.on_demand_ready = true;
                                        r.updated_at = now();
                                    }
                                }
                            }
                        }
                    }
                }
            }
            
            let child_ids: Vec<String> = manager.children.keys().cloned().collect();
            for id in child_ids {
                let exited = match manager.children.get_mut(&id) {
                    Some(child) => match child.try_wait() {
                        Ok(Some(status)) => {
                            info!(process_id = %id, ?status, "managed process exited");
                            true
                        }
                        Ok(None) => false,
                        Err(error) => {
                            error!(process_id = %id, %error, "failed to poll managed process");
                            true
                        }
                    },
                    None => false,
                };
                if exited {
                    manager.children.remove(&id);
                    let (log_path, on_demand) = manager
                        .processes
                        .get(&id)
                        .filter(|record| record.game.as_deref() == Some("blockheads_1"))
                        .map(|record| (record.log_path.clone(), record.on_demand))
                        .unwrap_or((None, false));
                    if let Some(record) = manager.processes.get_mut(&id) {
                        let is_on_demand = record.on_demand;
                        record.pid = None;
                        // For on-demand servers, keep status as Running when process exits
                        record.status = if is_on_demand { ProcessStatus::Running } else { ProcessStatus::Exited };
                        record.updated_at = now();
                        record.on_demand_ready = false; // Reset ready state on exit
                        if record.auto_restart && !is_on_demand {
                            restart_ids.push(id.clone());
                        }
                    }
                    if let Some(log_path) = log_path {
                        let kind = if on_demand { "server_standby" } else { "server_stopped" };
                        if let Err(error) = append_server_activity(
                            &log_path,
                            kind,
                            now_activity_timestamp(),
                        )
                        .await
                        {
                            error!(process_id = %id, %error, "failed to log server stop activity");
                        }
                    }
                }
            }
            let orphaned_ids: Vec<String> = manager
                .processes
                .iter()
                .filter_map(|(id, record)| {
                    (record.pid.is_some()
                        && !manager.children.contains_key(id)
                        && !process_is_alive(record.pid.expect("pid exists")))
                    .then_some(id.clone())
                })
                .collect();
            for id in orphaned_ids {
                let (log_path, on_demand) = manager
                    .processes
                    .get(&id)
                    .filter(|record| record.game.as_deref() == Some("blockheads_1"))
                    .map(|record| (record.log_path.clone(), record.on_demand))
                    .unwrap_or((None, false));
                if let Some(record) = manager.processes.get_mut(&id) {
                    let is_on_demand = record.on_demand;
                    record.pid = None;
                    record.status = if is_on_demand { ProcessStatus::Running } else { ProcessStatus::Exited };
                    record.updated_at = now();
                    record.on_demand_ready = false;
                    if record.auto_restart && !is_on_demand {
                        restart_ids.push(id.clone());
                    }
                }
                if let Some(log_path) = log_path {
                    let kind = if on_demand { "server_standby" } else { "server_stopped" };
                    if let Err(error) = append_server_activity(
                        &log_path,
                        kind,
                        now_activity_timestamp(),
                    )
                    .await
                    {
                        error!(process_id = %id, %error, "failed to log server stop activity");
                    }
                }
            }
            if let Err(error) = persist_records(&state, &manager.processes).await {
                error!(%error, "failed to persist process state");
            }
            restart_ids
        };
        for id in restart_ids {
            if let Err((_, Json(error))) =
                start_process(State(state.clone()), Path(id.clone())).await
            {
                error!(process_id = %id, message = %error.error, "automatic process restart failed");
            }
        }
    }
}

async fn monitor_idle_servers(state: AppState) {
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(10));
    loop {
        interval.tick().await;
        let current = now();

        let candidates: Vec<ProcessRecord> = {
            let manager = state.inner.read().await;
            manager
                .processes
                .values()
                .filter(|record| {
                    record.on_demand
                        && record.status == ProcessStatus::Running
                        && record.game.as_deref() == Some("blockheads_1")
                        && record.pid.is_some_and(process_is_alive)
                        && record.idle_timeout_secs.is_some()
                })
                .cloned()
                .collect()
        };
        if candidates.is_empty() {
            state.idle_empty_since.write().await.clear();
            continue;
        }

        let mut observed = Vec::new();
        for record in &candidates {
            match count_record_players(record).await {
                Ok(players) => observed.push((
                    record.id.clone(),
                    record.run_started_at.unwrap_or(record.updated_at),
                    record.idle_timeout_secs.unwrap_or(0),
                    players,
                )),
                Err(error) => {
                    warn!(process_id = %record.id, %error, "failed to count players for idle check");
                }
            }
        }

        let mut expired = Vec::new();
        {
            let mut timers = state.idle_empty_since.write().await;
            let active_ids: HashSet<&str> =
                candidates.iter().map(|record| record.id.as_str()).collect();
            timers.retain(|id, _| active_ids.contains(id.as_str()));

            for (id, run_key, timeout, players) in observed {
                if players > 0 {
                    timers.remove(&id);
                    continue;
                }
                let since = match timers.get(&id) {
                    Some(&(key, since)) if key == run_key => since,
                    _ => {
                        timers.insert(id.clone(), (run_key, current));
                        current
                    }
                };
                if current.saturating_sub(since) >= timeout {
                    timers.remove(&id);
                    expired.push(id);
                }
            }
        }

        for id in expired {
            stop_idle_server(&state, &id).await;
        }
    }
}

async fn stop_idle_server(state: &AppState, id: &str) {
    let mut manager = state.inner.write().await;
    let Some(record) = manager.processes.get(id).cloned() else {
        return;
    };
    let Some(pid) = record.pid.filter(|pid| process_is_alive(*pid)) else {
        return;
    };
    info!(process_id = %id, "idle timeout reached, stopping empty on-demand server");
    if let Some(child) = manager.children.get_mut(id) {
        let _ = send_signal(pid, "TERM");
        match tokio::time::timeout(std::time::Duration::from_secs(5), child.wait()).await {
            Ok(Ok(_)) => {}
            Ok(Err(error)) => {
                warn!(process_id = %id, %error, "failed to wait for idle server shutdown");
                let _ = child.kill().await;
            }
            Err(_) => {
                warn!(process_id = %id, "idle server did not stop gracefully, killing");
                let _ = child.kill().await;
            }
        }
    } else if let Err(error) = terminate(pid).await {
        warn!(process_id = %id, %error, "failed to stop idle server");
    }
}

async fn persist_records(
    state: &AppState,
    records: &HashMap<String, ProcessRecord>,
) -> Result<(), String> {
    let path = state.data_dir.join("processes.json");
    let temporary = state.data_dir.join("processes.json.tmp");
    let contents = serde_json::to_vec_pretty(records).map_err(|error| error.to_string())?;
    let mut file = fs::File::create(&temporary)
        .await
        .map_err(|error| error.to_string())?;
    file.write_all(&contents)
        .await
        .map_err(|error| error.to_string())?;
    file.sync_all().await.map_err(|error| error.to_string())?;
    fs::rename(temporary, path)
        .await
        .map_err(|error| error.to_string())
}

async fn force_remove_world_dir(root: &FsPath) -> Result<(), std::io::Error> {
    let mut pending = vec![(root.to_path_buf(), false)];
    while let Some((path, expanded)) = pending.pop() {
        let metadata = match fs::symlink_metadata(&path).await {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        let file_type = metadata.file_type();

        if file_type.is_symlink() || !file_type.is_dir() {
            if !file_type.is_symlink() {
                fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).await?;
            }
            fs::remove_file(path).await?;
        } else if expanded {
            fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).await?;
            fs::remove_dir(path).await?;
        } else {
            fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).await?;
            pending.push((path.clone(), true));
            let mut entries = fs::read_dir(path).await?;
            while let Some(entry) = entries.next_entry().await? {
                pending.push((entry.path(), false));
            }
        }
    }
    Ok(())
}

async fn check_log_for_world_complete(log_path: &PathBuf, run_offset: u64) -> Result<bool, std::io::Error> {
    let mut file = fs::File::open(log_path).await?;
    let file_length = file.metadata().await?.len();
    let safe_offset = run_offset.min(file_length);
    file.seek(std::io::SeekFrom::Start(safe_offset)).await?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes).await?;
    let content = String::from_utf8_lossy(&bytes);
    // Older runs log "World load complete." while CompactLogging normalises it
    // to "World loaded: ..." — accept either readiness marker.
    Ok(content.contains("World load complete.") || content.contains("World loaded:"))
}

async fn monitor_udp_traffic(state: AppState) {
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(5));
    loop {
        interval.tick().await;
        
        let servers_to_proxy = {
            let manager = state.inner.read().await;
            let mut servers = Vec::new();
            
            for (id, record) in &manager.processes {
                if record.on_demand 
                    && record.status == ProcessStatus::Running 
                    && record.game.as_deref() == Some("blockheads_1")
                    && record.public_port > 0
                {
                    let proxies = state.udp_proxies.read().await;
                    if !proxies.contains_key(id) {
                        servers.push((id.clone(), record.public_port, record.world_id.clone()));
                    }
                }
            }
            servers
        };
        
        for (id, port, world_id) in servers_to_proxy {
            let state_clone = state.clone();
            let id_clone = id.clone();
            let handle = tokio::spawn(async move {
                run_udp_proxy(state_clone, id_clone, port, world_id).await;
            });
            
            let mut proxies = state.udp_proxies.write().await;
            proxies.insert(id, handle);
        }
    }
}

struct ClientChannel {
    backend: Arc<UdpSocket>,
    last_seen: Instant,
    relay: tokio::task::JoinHandle<()>,
}

const CLIENT_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);
const MAX_PROXY_CLIENTS: usize = 64;

async fn run_udp_proxy(state: AppState, server_id: String, public_port: u16, world_id: Option<String>) {
    let bind_addr = format!("0.0.0.0:{}", public_port);
    info!(server_id = %server_id, %bind_addr, "Starting UDP proxy for on-demand server");

    // Try to bind to the public port
    match UdpSocket::bind(&bind_addr).await {
        Ok(socket) => {
            let public = Arc::new(socket);
            let server_port = public_port + 10000; // Use offset port for actual server
            let server_addr: SocketAddr = match format!("127.0.0.1:{}", server_port).parse() {
                Ok(addr) => addr,
                Err(e) => {
                    error!(server_id = %server_id, %e, "Invalid server address");
                    let mut proxies = state.udp_proxies.write().await;
                    proxies.remove(&server_id);
                    return;
                }
            };

            // Each client gets its own backend socket so the game server sees
            // a distinct source address per player. A relay task per client
            // forwards server replies back through the public socket.
            let mut clients: HashMap<SocketAddr, ClientChannel> = HashMap::new();
            let mut client_buf = [0u8; 65535];
            let mut dropping = true;

            loop {
                // Check if we should stop proxying
                let should_stop = {
                    let manager = state.inner.read().await;
                    let record = manager.processes.get(&server_id);
                    match record {
                        Some(r) => !r.on_demand || r.status != ProcessStatus::Running,
                        None => true,
                    }
                };

                if should_stop {
                    info!(server_id = %server_id, "Stopping UDP proxy");
                    for (_, channel) in clients.drain() {
                        channel.relay.abort();
                    }
                    let mut proxies = state.udp_proxies.write().await;
                    proxies.remove(&server_id);
                    return;
                }

                // Check if server is ready
                let is_ready = {
                    let manager = state.inner.read().await;
                    manager.processes.get(&server_id)
                        .map(|r| r.on_demand_ready && r.pid.is_some_and(process_is_alive))
                        .unwrap_or(false)
                };

                // If server is ready and we were dropping, switch to forwarding
                if is_ready && dropping {
                    dropping = false;
                    info!(server_id = %server_id, "Server ready, now forwarding UDP packets");
                }

                // If server stopped but we were forwarding, drop all client
                // channels — the restarted server has forgotten every session.
                if !is_ready && !dropping {
                    dropping = true;
                    info!(server_id = %server_id, "Server stopped, dropping UDP packets");
                    for (_, channel) in clients.drain() {
                        channel.relay.abort();
                    }
                }

                // Expire idle clients
                let now = Instant::now();
                clients.retain(|_, channel| {
                    if now.duration_since(channel.last_seen) > CLIENT_IDLE_TIMEOUT {
                        channel.relay.abort();
                        false
                    } else {
                        true
                    }
                });

                // Wait for a client packet on the public socket
                let client_recv = tokio::time::timeout(
                    std::time::Duration::from_millis(500),
                    public.recv_from(&mut client_buf),
                );

                if let Ok(Ok((len, src))) = client_recv.await {
                    if dropping {
                        // Drop packet and start server if not running
                        let pending_start = {
                            let manager = state.inner.read().await;
                            manager.processes.get(&server_id).and_then(|r| {
                                (r.on_demand && !r.pid.is_some_and(process_is_alive))
                                    .then(|| (r.no_exit, r.idle_timeout_secs))
                            })
                        };

                        if let (Some((no_exit, idle_timeout_secs)), Some(world_id)) =
                            (pending_start, world_id.as_ref())
                        {
                            info!(server_id = %server_id, "UDP traffic detected, starting on-demand server");

                            // Start server on localhost with offset port
                            let start_input = StartServer {
                                world_id: world_id.clone(),
                                game: "blockheads_1".to_string(),
                                port: server_port, // Use offset port
                                max_players: 32,
                                on_demand: true,
                                no_exit,
                                idle_timeout_secs,
                            };

                            let _ = start_server_internal(state.clone(), server_id.clone(), start_input).await;
                        }
                        // Packet is dropped
                    } else {
                        // Forward packet to the actual server on localhost via
                        // this client's dedicated backend socket
                        if !clients.contains_key(&src) {
                            if clients.len() >= MAX_PROXY_CLIENTS {
                                continue;
                            }
                            match UdpSocket::bind("0.0.0.0:0").await {
                                Ok(backend) => {
                                    let backend = Arc::new(backend);
                                    let relay_public = Arc::clone(&public);
                                    let relay_backend = Arc::clone(&backend);
                                    let relay = tokio::spawn(async move {
                                        let mut buf = [0u8; 65535];
                                        loop {
                                            match relay_backend.recv_from(&mut buf).await {
                                                Ok((len, _)) => {
                                                    let _ = relay_public.send_to(&buf[..len], src).await;
                                                }
                                                Err(_) => break,
                                            }
                                        }
                                    });
                                    clients.insert(src, ClientChannel {
                                        backend: Arc::clone(&backend),
                                        last_seen: Instant::now(),
                                        relay,
                                    });
                                }
                                Err(e) => {
                                    warn!(server_id = %server_id, %e, "Failed to bind backend UDP socket for client");
                                    continue;
                                }
                            }
                        }
                        if let Some(channel) = clients.get_mut(&src) {
                            channel.last_seen = Instant::now();
                            let _ = channel.backend.send_to(&client_buf[..len], server_addr).await;
                        }
                    }
                }
            }
        }
        Err(e) => {
            error!(server_id = %server_id, %bind_addr, %e, "Failed to bind UDP socket for proxy - port may be in use by another process");
            let mut proxies = state.udp_proxies.write().await;
            proxies.remove(&server_id);
        }
    }
}

async fn start_server_internal(state: AppState, id: String, input: StartServer) -> Result<(), Box<dyn std::error::Error>> {
    if !valid_world_id(&id) {
        return Err("invalid server ID".into());
    }
    if input.game != "blockheads_1" {
        return Err("Blockheads 2 servers are not available yet".into());
    }
    
    let mut manager = state.inner.write().await;
    if let Some(record) = manager.processes.get(&id) {
        if record.pid.is_some_and(process_is_alive) {
            return Ok(());
        }
    }
    
    let world_id = input.world_id.clone();
    let logs_dir = world_logs_dir(&state.logs_dir, &world_id);
    fs::create_dir_all(&logs_dir).await?;
    let (log_path, mut log_file) = open_daily_log(&logs_dir).await?;
    let run_id = Uuid::new_v4().to_string();
    let started_at = Local::now().format("%Y-%m-%d %H:%M:%S%.3f").to_string();
    
    log_file.write_all(format!("\n=== Starting run {run_id} at {started_at} (auto-start) ===\n=== Activity server_started {started_at} ===\n").as_bytes()).await?;
    log_file.flush().await?;
    
    let run_offset = log_file.metadata().await?.len();
    let stderr = log_file.try_clone().await?;
    
    let console_dir = state.data_dir.join("console");
    fs::create_dir_all(&console_dir).await?;
    let console_fifo = console_dir.join(format!("{id}.stdin"));
    ensure_fifo(&console_fifo)?;
    
    let console_file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&console_fifo)?;
    let console_stdin = console_file.try_clone()?;
    
    let args = blockheads_server_args(&input);
    let preload = plugin_preload(&state, &id).await;
    let mut command = blockheads_server_command(&state, preload.as_deref());
    command
        .args(&args)
        .current_dir(&state.server_cwd)
        .stdin(std::process::Stdio::from(console_stdin))
        .stdout(log_file.into_std().await)
        .stderr(stderr.into_std().await);
    let child = command.spawn()?;
    
    let pid = child.id();
    manager.children.insert(id.clone(), child);
    manager.console_inputs.insert(id.clone(), fs::File::from_std(console_file));
    
    let timestamp = now();
    let record = manager.processes.entry(id.clone()).or_insert_with(|| ProcessRecord {
        id: id.clone(),
        command: String::new(),
        args: Vec::new(),
        cwd: None,
        env: HashMap::new(),
        auto_restart: false,
        pid: None,
        status: ProcessStatus::Stopped,
        created_at: timestamp,
        updated_at: timestamp,
        world_id: None,
        game: None,
        run_id: None,
        run_started_at: None,
        console_fifo: None,
        log_path: None,
        run_offset: 0,
        detached: false,
        on_demand: false,
        on_demand_ready: false,
        public_port: 0,
        no_exit: false,
        idle_timeout_secs: None,
    });
    
    record.command = state.server_binary.to_string_lossy().into_owned();
    record.args = args;
    record.cwd = Some(state.server_cwd.to_string_lossy().into_owned());
    record.world_id = Some(input.world_id);
    record.game = Some(input.game);
    record.pid = pid;
    record.status = ProcessStatus::Running;
    record.run_id = Some(run_id);
    record.run_started_at = Some(timestamp);
    record.console_fifo = Some(console_fifo);
    record.log_path = Some(log_path);
    record.run_offset = run_offset;
    record.detached = false;
    record.on_demand = input.on_demand;
    record.on_demand_ready = !input.on_demand;
    record.public_port = input.port; // Store original public port for proxy
    record.no_exit = input.no_exit;
    record.idle_timeout_secs = input.idle_timeout_secs;
    record.updated_at = timestamp;
    
    persist_records(&state, &manager.processes).await?;
    Ok(())
}

async fn open_daily_log(directory: &FsPath) -> Result<(PathBuf, tokio::fs::File), std::io::Error> {
    let date = Local::now().format("%Y-%m-%d");
    let path = directory.join(format!("{date}.log"));
    let file = OpenOptions::new()
        .write(true)
        .append(true)
        .create(true)
        .open(&path)
        .await?;
    Ok((path, file))
}

fn now_activity_timestamp() -> String {
    Local::now().format("%Y-%m-%d %H:%M:%S%.3f").to_string()
}

async fn append_server_activity(
    log_path: &FsPath,
    kind: &str,
    timestamp: String,
) -> Result<(), String> {
    let mut file = OpenOptions::new()
        .append(true)
        .open(log_path)
        .await
        .map_err(|error| error.to_string())?;
    file.write_all(format!("=== Activity {kind} {timestamp} ===\n").as_bytes())
        .await
        .map_err(|error| error.to_string())?;
    file.flush().await.map_err(|error| error.to_string())
}

fn parse_server_activities(contents: &str) -> Vec<ServerActivity> {
    let mut activities = Vec::new();
    for line in contents.lines() {
        if let Some(activity) = parse_server_activity_line(line) {
            activities.push(activity);
        }
    }
    activities
}

fn latest_server_activities(mut activities: Vec<ServerActivity>) -> Vec<ServerActivity> {
    activities.sort_by(|left, right| right.timestamp.cmp(&left.timestamp));
    activities.truncate(5);
    activities
}

fn parse_server_activity_line(line: &str) -> Option<ServerActivity> {
    let trimmed = line.trim();
    if let Some(marker) = trimmed.strip_prefix("=== Activity ") {
        let mut fields = marker.split_whitespace();
        let kind = fields.next()?;
        let date = fields.next()?;
        let time = fields.next()?.trim_end_matches("===");
        if !matches!(
            kind,
            "server_started" | "server_restarted" | "server_stopped" | "server_standby"
        ) {
            return None;
        }
        return Some(ServerActivity {
            kind: kind.to_string(),
            message: match kind {
                "server_started" => "Server started",
                "server_restarted" => "Server restarted",
                "server_standby" => "Server on standby — starts when a player joins",
                _ => "Server stopped",
            }
            .to_string(),
            timestamp: format!("{date} {time}"),
        });
    }

    // Timestamp prefixes seen in the wild:
    //   "YYYY-MM-DD HH:MM:SS.mmm" (original game output)
    //   "HH:MM:SS.mmm"          (early CompactLogging format)
    //   "YYYY-MM-DD HH:MM:SS"   (current CompactLogging format)
    let first_end = trimmed.find(char::is_whitespace).unwrap_or(trimmed.len());
    let first = &trimmed[..first_end];
    let timestamp = if NaiveDate::parse_from_str(first, "%Y-%m-%d").is_ok() {
        let rest = trimmed[first_end..].trim_start();
        let time_end = rest.find(char::is_whitespace).unwrap_or(rest.len());
        let time = rest[..time_end].trim_end_matches("===");
        format!("{first} {time}")
    } else if first.len() >= 8 && first.as_bytes()[2] == b':' && first.as_bytes()[5] == b':' {
        first.to_string()
    } else {
        trimmed.get(..23)?.to_string()
    };
    for (marker, kind, action) in [
        ("player connected:", "player_join", "joined"),
        (" - player connected ", "player_join", "joined"),
        ("player disconnected:", "player_leave", "left"),
        (" - player disconnected ", "player_leave", "left"),
    ] {
        let Some(start) = trimmed.to_ascii_lowercase().find(marker) else {
            continue;
        };
        let player_name = trimmed[start + marker.len()..]
            .split(" (")
            .next()
            .unwrap_or_default()
            .split(" | ")
            .next()
            .unwrap_or_default()
            .trim();
        if player_name.is_empty() {
            return None;
        }
        return Some(ServerActivity {
            kind: kind.to_string(),
            message: format!("Player {action}: {player_name}"),
            timestamp: timestamp.to_string(),
        });
    }
    None
}

fn validate_command(input: &CreateProcess) -> Result<(), (StatusCode, Json<ErrorView>)> {
    if input.command.trim().is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ErrorView {
                error: "command is required".into(),
            }),
        ));
    }
    if input.command.len() > 4096 || input.args.iter().any(|arg| arg.len() > 4096) {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ErrorView {
                error: "command or argument is too long".into(),
            }),
        ));
    }
    if let Some(cwd) = &input.cwd {
        if !FsPath::new(cwd).is_absolute() {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ErrorView {
                    error: "cwd must be an absolute path".into(),
                }),
            ));
        }
    }
    Ok(())
}

fn validate_id(id: &str) -> Result<(), (StatusCode, Json<ErrorView>)> {
    if id.is_empty()
        || id.len() > 128
        || !id
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || matches!(character, '-' | '_'))
    {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ErrorView {
                error: "invalid process id".into(),
            }),
        ));
    }
    Ok(())
}

fn valid_world_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || matches!(character, '-' | '_'))
}

fn ensure_fifo(path: &FsPath) -> Result<(), String> {
    let c_path = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| "console FIFO path contains a NUL byte".to_string())?;
    let result = unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) };
    if result == 0 {
        return Ok(());
    }

    let error = std::io::Error::last_os_error();
    if error.raw_os_error() != Some(libc::EEXIST) {
        return Err(format!("unable to create console FIFO: {error}"));
    }

    let metadata = std::fs::symlink_metadata(path)
        .map_err(|error| format!("unable to inspect console FIFO: {error}"))?;
    if !metadata.file_type().is_fifo() {
        return Err("console input path exists but is not a FIFO".into());
    }
    Ok(())
}

fn process_is_alive(pid: u32) -> bool {
    FsPath::new("/proc").join(pid.to_string()).exists()
}

async fn terminate(pid: u32) -> Result<(), String> {
    send_signal(pid, "TERM")?;
    for _ in 0..50 {
        if !process_is_alive(pid) {
            return Ok(());
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    send_signal(pid, "KILL")?;
    for _ in 0..20 {
        if !process_is_alive(pid) {
            return Ok(());
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    Err(format!("process {pid} did not stop"))
}

fn send_signal(pid: u32, signal: &str) -> Result<(), String> {
    let status = std::process::Command::new("kill")
        .args([format!("-{signal}"), pid.to_string()])
        .status()
        .map_err(|error| error.to_string())?;
    if status.success() || !process_is_alive(pid) {
        Ok(())
    } else {
        Err(format!("failed to send {signal} to process {pid}"))
    }
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn internal_error(error: impl ToString) -> (StatusCode, Json<ErrorView>) {
    error!(message = %error.to_string(), "manager request failed");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(ErrorView {
            error: "internal manager error".into(),
        }),
    )
}

fn not_found(message: &str) -> (StatusCode, Json<ErrorView>) {
    (
        StatusCode::NOT_FOUND,
        Json(ErrorView {
            error: message.into(),
        }),
    )
}

impl From<&ProcessRecord> for ProcessView {
    fn from(record: &ProcessRecord) -> Self {
        Self {
            id: record.id.clone(),
            command: record.command.clone(),
            args: record.args.clone(),
            cwd: record.cwd.clone(),
            auto_restart: record.auto_restart,
            pid: record.pid,
            status: record.status.clone(),
            created_at: record.created_at,
            updated_at: record.updated_at,
            world_id: record.world_id.clone(),
            game: record.game.clone(),
            run_id: record.run_id.clone(),
            log_path: record
                .log_path
                .as_ref()
                .map(|path| path.to_string_lossy().into_owned()),
            detached: record.detached,
            on_demand: record.on_demand,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn world_logs_dir_puts_each_world_under_the_log_root() {
        let root = FsPath::new("/media/novadev/storage/blockheadshost/logs");
        assert_eq!(
            world_logs_dir(root, "world-123"),
            FsPath::new("/media/novadev/storage/blockheadshost/logs/world-123/logs")
        );
    }

    #[test]
    fn console_input_uses_a_private_reusable_fifo() {
        let directory = env::temp_dir().join(format!("blockheads-console-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&directory).expect("create console directory");
        let fifo = directory.join("server.stdin");

        ensure_fifo(&fifo).expect("create console fifo");
        assert!(std::fs::symlink_metadata(&fifo)
            .expect("inspect console fifo")
            .file_type()
            .is_fifo());
        ensure_fifo(&fifo).expect("reuse console fifo");

        std::fs::remove_dir_all(directory).expect("remove console directory");
    }

    #[test]
    fn counts_players_from_blockheads_connection_log_lines() {
        let logs = concat!(
            "2026-10-01 08:09:03.998 blockheads_server171[1158115:1158115] SKEEVES ASTEROID - Player Connected CAPI-BARA | 68.6.109.102 | 3a4e9c0c2cdf97571fa3b664f96ac0f2\n",
            "2026-10-10 12:07:56.429 blockheads_server171[1158115:1158115] SKEEVES ASTEROID - Player Connected DEM_KAMPUCHEA | 99.71.236.0 | c30b57bb7f04f5dc11c2147beab0b285\n",
        );
        assert_eq!(count_active_players(logs), 2);

        let logs = concat!(
            "2026-10-01 08:09:03.998 blockheads_server171[1158115:1158115] SKEEVES ASTEROID - Player Connected CAPI-BARA | 68.6.109.102 | 3a4e9c0c2cdf97571fa3b664f96ac0f2\n",
            "2026-10-01 08:09:42.501 blockheads_server171[1158115:1158115] SKEEVES ASTEROID - Player Disconnected CAPI-BARA\n",
        );
        assert_eq!(count_active_players(logs), 0);
    }

    #[test]
    fn parses_activity_from_blockheads_player_log_lines() {
        let logs = concat!(
            "2026-10-01 08:09:03.998 blockheads_server171[1158115:1158115] SKEEVES ASTEROID - Player Connected CAPI-BARA | 68.6.109.102 | 3a4e9c0c2cdf97571fa3b664f96ac0f2\n",
            "2026-10-01 08:09:42.400 blockheads_server171[1158115:1158115] SKEEVES ASTEROID - Client disconnected:3a4e9c0c2cdf97571fa3b664f96ac0f2\n",
            "2026-10-01 08:09:42.501 blockheads_server171[1158115:1158115] SKEEVES ASTEROID - Player Disconnected CAPI-BARA\n",
        );
        let activities = parse_server_activities(logs);

        assert_eq!(activities.len(), 2);
        assert_eq!(activities[0].kind, "player_join");
        assert_eq!(activities[0].message, "Player joined: CAPI-BARA");
        assert_eq!(activities[0].timestamp, "2026-10-01 08:09:03.998");
        assert_eq!(activities[1].kind, "player_leave");
        assert_eq!(activities[1].message, "Player left: CAPI-BARA");
        assert_eq!(activities[1].timestamp, "2026-10-01 08:09:42.501");
    }

    #[test]
    fn parses_server_lifecycle_activity_markers() {
        let activities = parse_server_activities(concat!(
            "=== Activity server_restarted 2026-10-01 08:09:03.998 ===\n",
            "=== Activity server_standby 2026-10-01 08:10:03.998 ===\n",
        ));

        assert_eq!(activities.len(), 2);
        assert_eq!(activities[0].kind, "server_restarted");
        assert_eq!(activities[0].message, "Server restarted");
        assert_eq!(activities[0].timestamp, "2026-10-01 08:09:03.998");
        assert_eq!(activities[1].kind, "server_standby");
        assert_eq!(
            activities[1].message,
            "Server on standby — starts when a player joins"
        );
        assert_eq!(activities[1].timestamp, "2026-10-01 08:10:03.998");
    }

    #[test]
    fn parses_timestamps_from_output_and_activity_log_lines() {
        assert_eq!(
            parse_log_timestamp(
                "2026-10-01 08:09:03.998 blockheads_server171[1:1] Server started",
                None
            ),
            Some("2026-10-01 08:09:03.998".into())
        );
        assert_eq!(
            parse_log_timestamp(
                "=== Activity server_stopped 2026-10-01 08:09:42.5 ===",
                None
            ),
            Some("2026-10-01 08:09:42.500".into())
        );
        assert_eq!(
            parse_log_timestamp(
                "09:38:34.025 [617418] INFO  World loading",
                NaiveDate::from_ymd_opt(2026, 12, 23)
            ),
            Some("2026-12-23 09:38:34.025".into())
        );
        assert_eq!(
            parse_log_timestamp(
                "2026-12-22 09:38:34 [617418] INFO  World loading",
                None
            ),
            Some("2026-12-22 09:38:34.000".into())
        );
        assert_eq!(parse_log_timestamp("unrecognized log line", None), None);
    }

    #[tokio::test]
    async fn force_removes_read_only_world_contents_without_following_symlinks() {
        let directory = env::temp_dir().join(format!("blockheads-delete-{}", Uuid::new_v4()));
        let world = directory.join("world");
        let nested = world.join("nested");
        std::fs::create_dir_all(&nested).expect("create world directory");
        let saved_file = nested.join("world.dat");
        std::fs::write(&saved_file, "world data").expect("write world file");
        let outside_file = directory.join("outside.dat");
        std::fs::write(&outside_file, "keep").expect("write external file");
        std::os::unix::fs::symlink(&outside_file, world.join("external-link"))
            .expect("create external symlink");
        std::fs::set_permissions(&saved_file, std::fs::Permissions::from_mode(0o400))
            .expect("make world file read-only");
        std::fs::set_permissions(&nested, std::fs::Permissions::from_mode(0o500))
            .expect("make nested directory read-only");
        std::fs::set_permissions(&world, std::fs::Permissions::from_mode(0o500))
            .expect("make world directory read-only");

        force_remove_world_dir(&world)
            .await
            .expect("force-remove world directory");

        assert!(!world.exists());
        assert_eq!(
            std::fs::read_to_string(outside_file).expect("read external file"),
            "keep"
        );
        std::fs::remove_dir_all(directory).expect("remove test directory");
    }

    #[test]
    fn returns_only_the_five_newest_activity_events() {
        let activities = (1..=7)
            .map(|minute| ServerActivity {
                kind: "player_join".into(),
                message: format!("Player {minute} joined"),
                timestamp: format!("2026-10-01 08:{minute:02}:00.000"),
            })
            .collect();

        let latest = latest_server_activities(activities);

        assert_eq!(latest.len(), 5);
        assert_eq!(latest[0].message, "Player 7 joined");
        assert_eq!(latest[4].message, "Player 3 joined");
    }

    #[test]
    fn blockheads_start_args_include_save_delay() {
        let input = StartServer {
            world_id: "world123".into(),
            game: "blockheads_1".into(),
            port: 30_123,
            max_players: 8,
            on_demand: true,
            no_exit: false,
            idle_timeout_secs: None,
        };
        assert_eq!(
            blockheads_server_args(&input),
            [
                "--load",
                "world123",
                "--port",
                "30123",
                "--max_players",
                "8",
                "--save_delay",
                "3",
            ]
        );
    }

    #[test]
    fn blockheads_start_args_include_no_exit_when_enabled() {
        let input = StartServer {
            world_id: "world123".into(),
            game: "blockheads_1".into(),
            port: 30_123,
            max_players: 8,
            on_demand: true,
            no_exit: true,
            idle_timeout_secs: Some(300),
        };
        assert_eq!(
            blockheads_server_args(&input),
            [
                "--load",
                "world123",
                "--port",
                "30123",
                "--max_players",
                "8",
                "--save_delay",
                "3",
                "--no-exit",
            ]
        );
    }

    #[tokio::test]
    async fn starts_on_the_same_local_date_append_to_one_log() {
        let directory = env::temp_dir().join(format!("blockheads-manager-{}", Uuid::new_v4()));
        fs::create_dir_all(&directory)
            .await
            .expect("create test directory");

        let (first_path, mut first_file) = open_daily_log(&directory).await.expect("first log");
        let (second_path, mut second_file) = open_daily_log(&directory).await.expect("second log");
        let prefix = Local::now().format("%Y-%m-%d").to_string();
        let expected_name = format!("{prefix}.log");
        first_file
            .write_all(b"first run\n")
            .await
            .expect("write first run");
        second_file
            .write_all(b"second run\n")
            .await
            .expect("write second run");

        assert_eq!(first_path, second_path);
        assert_eq!(
            first_path.file_name().and_then(|name| name.to_str()),
            Some(expected_name.as_str())
        );

        drop((first_file, second_file));
        let content = fs::read_to_string(&first_path)
            .await
            .expect("read daily log");
        assert_eq!(content, "first run\nsecond run\n");
        fs::remove_dir_all(directory)
            .await
            .expect("remove test directory");
    }
}
