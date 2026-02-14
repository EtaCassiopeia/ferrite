# Task 59: ferrite-trace eBPF Companion Tool

**Phase**: 6 - Distribution (Future)
**Depends on**: 47 (USDT probe points from Phase 4)
**Blocks**: None
**Estimated size**: Large PR

---

## Objective

Build a standalone CLI tool called `ferrite-trace` that uses the Aya eBPF library to attach to running ferrite processes via USDT probes. The tool provides real-time, zero-overhead observability: a TUI dashboard showing workflow execution, step latency, journal write rates, active workflow counts, and timer polling frequency. When not attached, the ferrite application has zero performance overhead from the probes.

## What to Implement

### New Crate: `ferrite-trace/`

This is a standalone binary crate, not a library. It runs as a separate process and attaches to a target ferrite application via its PID.

#### `ferrite-trace/Cargo.toml`

```toml
[package]
name = "ferrite-trace"
version.workspace = true
edition.workspace = true
license.workspace = true
repository.workspace = true
description = "eBPF-based observability tool for ferrite durable execution engine"

[[bin]]
name = "ferrite-trace"
path = "src/main.rs"

[dependencies]
aya = "0.12"
aya-log = "0.2"
clap = { version = "4", features = ["derive"] }
crossterm = "0.28"
ratatui = "0.29"
tokio = { version = "1", features = ["full"] }
chrono = { workspace = true }
anyhow = "1"
bytes = "1"
```

#### `ferrite-trace/src/main.rs`

```rust
use clap::Parser;
use std::time::Duration;

mod attach;
mod events;
mod tui;

#[derive(Parser, Debug)]
#[command(name = "ferrite-trace", about = "Real-time tracing for ferrite processes")]
struct Cli {
    /// PID of the ferrite process to trace.
    #[arg(long)]
    pid: u32,

    /// Update interval in milliseconds.
    #[arg(long, default_value = "100")]
    interval_ms: u64,

    /// Output format: tui (default) or json.
    #[arg(long, default_value = "tui")]
    format: OutputFormat,

    /// Duration to trace (e.g., "30s", "5m"). If not set, traces until Ctrl-C.
    #[arg(long)]
    duration: Option<String>,
}

#[derive(Debug, Clone, clap::ValueEnum)]
enum OutputFormat {
    Tui,
    Json,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();

    eprintln!("Attaching to PID {}...", cli.pid);

    let mut tracer = attach::FerriteTracer::attach(cli.pid).await?;

    eprintln!("Attached. Press Ctrl-C to detach.");

    match cli.format {
        OutputFormat::Tui => {
            tui::run_tui(&mut tracer, Duration::from_millis(cli.interval_ms)).await?;
        }
        OutputFormat::Json => {
            events::stream_json(&mut tracer).await?;
        }
    }

    tracer.detach().await?;
    Ok(())
}
```

#### `ferrite-trace/src/attach.rs`

Attach to USDT probes using Aya:

```rust
use aya::{Bpf, programs::UProbe};
use aya::maps::perf::AsyncPerfEventArray;
use aya::util::online_cpus;

/// Manages eBPF program attachment to a ferrite process.
pub struct FerriteTracer {
    bpf: Bpf,
    pid: u32,
    events: AsyncPerfEventArray<aya::maps::MapData>,
}

impl FerriteTracer {
    /// Attach eBPF programs to USDT probes in the target process.
    pub async fn attach(pid: u32) -> anyhow::Result<Self> {
        // Load the compiled eBPF program
        let mut bpf = Bpf::load(include_bytes_aligned!(
            "../../target/bpfel-unknown-none/release/ferrite-trace-ebpf"
        ))?;

        // Attach to each USDT probe point defined in Task 47

        // Probe: workflow_start
        let prog: &mut UProbe = bpf.program_mut("trace_workflow_start")
            .unwrap()
            .try_into()?;
        prog.load()?;
        prog.attach_uprobe(
            Some(pid as i32),
            "ferrite_workflow_start", // USDT probe name
            None, // auto-detect binary path from /proc/<pid>/exe
            0,    // offset (0 for USDT)
        )?;

        // Probe: step_execute
        let prog: &mut UProbe = bpf.program_mut("trace_step_execute")
            .unwrap()
            .try_into()?;
        prog.load()?;
        prog.attach_uprobe(
            Some(pid as i32),
            "ferrite_step_execute",
            None,
            0,
        )?;

        // Probe: step_complete
        let prog: &mut UProbe = bpf.program_mut("trace_step_complete")
            .unwrap()
            .try_into()?;
        prog.load()?;
        prog.attach_uprobe(
            Some(pid as i32),
            "ferrite_step_complete",
            None,
            0,
        )?;

        // Probe: journal_write
        let prog: &mut UProbe = bpf.program_mut("trace_journal_write")
            .unwrap()
            .try_into()?;
        prog.load()?;
        prog.attach_uprobe(
            Some(pid as i32),
            "ferrite_journal_write",
            None,
            0,
        )?;

        // Probe: timer_poll
        let prog: &mut UProbe = bpf.program_mut("trace_timer_poll")
            .unwrap()
            .try_into()?;
        prog.load()?;
        prog.attach_uprobe(
            Some(pid as i32),
            "ferrite_timer_poll",
            None,
            0,
        )?;

        // Set up perf event array for receiving events from eBPF
        let events = AsyncPerfEventArray::try_from(bpf.take_map("EVENTS").unwrap())?;

        Ok(Self { bpf, pid, events })
    }

    /// Read the next batch of events from the eBPF perf buffer.
    pub async fn poll_events(&mut self) -> anyhow::Result<Vec<TraceEvent>> {
        let mut events = Vec::new();

        for cpu_id in online_cpus()? {
            let mut buf = self.events.open(cpu_id, None)?;
            let mut buffers = [bytes::BytesMut::with_capacity(1024)];

            while let Ok(read_events) = buf.read_events(&mut buffers).await {
                for i in 0..read_events.read {
                    let event = TraceEvent::from_bytes(&buffers[i])?;
                    events.push(event);
                }
                if read_events.read == 0 {
                    break;
                }
            }
        }

        Ok(events)
    }

    /// Detach all eBPF programs.
    pub async fn detach(self) -> anyhow::Result<()> {
        // Aya automatically detaches on drop
        drop(self.bpf);
        Ok(())
    }
}
```

#### `ferrite-trace/src/events.rs`

Event types received from eBPF:

```rust
use chrono::{DateTime, Utc};

/// Events captured from USDT probes via eBPF.
#[derive(Debug, Clone)]
pub enum TraceEvent {
    WorkflowStart {
        timestamp: DateTime<Utc>,
        workflow_id: String,
        workflow_name: String,
    },
    WorkflowComplete {
        timestamp: DateTime<Utc>,
        workflow_id: String,
        duration_us: u64,
    },
    StepExecute {
        timestamp: DateTime<Utc>,
        workflow_id: String,
        step_name: String,
        seq: u64,
    },
    StepComplete {
        timestamp: DateTime<Utc>,
        workflow_id: String,
        step_name: String,
        seq: u64,
        duration_us: u64,
        is_replay: bool,
    },
    JournalWrite {
        timestamp: DateTime<Utc>,
        workflow_id: String,
        seq: u64,
        bytes: u64,
    },
    TimerPoll {
        timestamp: DateTime<Utc>,
        timers_due: u32,
        timers_fired: u32,
    },
}

impl TraceEvent {
    /// Deserialize from the eBPF perf buffer format.
    pub fn from_bytes(buf: &[u8]) -> anyhow::Result<Self> {
        // Parse the fixed-size struct from the eBPF program
        // Format depends on the eBPF-side struct layout
        todo!()
    }
}

/// Stream events as newline-delimited JSON to stdout.
pub async fn stream_json(tracer: &mut FerriteTracer) -> anyhow::Result<()> {
    loop {
        let events = tracer.poll_events().await?;
        for event in events {
            let json = serde_json::to_string(&event)?;
            println!("{json}");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
```

#### `ferrite-trace/src/tui.rs`

Terminal UI using ratatui:

```rust
use ratatui::prelude::*;
use ratatui::widgets::*;
use crossterm::event::{self, Event, KeyCode};
use std::collections::VecDeque;
use std::time::{Duration, Instant};

/// Aggregated statistics computed from trace events.
struct Stats {
    /// Recent workflow/step events for the table display.
    recent_events: VecDeque<RecentStep>,

    /// Rolling counters.
    journal_writes_per_sec: f64,
    active_workflows: u64,
    timer_polls_per_sec: f64,
    total_workflows_completed: u64,

    /// Latency histogram (step latencies in microseconds).
    step_latencies: VecDeque<u64>,
}

struct RecentStep {
    workflow_id: String,
    step_name: String,
    latency: Duration,
    status: &'static str,
    timestamp: DateTime<Utc>,
}

/// Run the TUI dashboard.
pub async fn run_tui(
    tracer: &mut FerriteTracer,
    update_interval: Duration,
) -> anyhow::Result<()> {
    // Initialize terminal
    crossterm::terminal::enable_raw_mode()?;
    let mut stdout = std::io::stdout();
    crossterm::execute!(stdout, crossterm::terminal::EnterAlternateScreen)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    let mut stats = Stats::new();
    let mut last_update = Instant::now();

    loop {
        // Poll for trace events
        let events = tracer.poll_events().await?;
        stats.update(events);

        // Render TUI
        if last_update.elapsed() >= update_interval {
            terminal.draw(|frame| render_dashboard(frame, &stats))?;
            last_update = Instant::now();
        }

        // Check for quit key
        if event::poll(Duration::from_millis(10))? {
            if let Event::Key(key) = event::read()? {
                if key.code == KeyCode::Char('q') || key.code == KeyCode::Esc {
                    break;
                }
            }
        }
    }

    // Restore terminal
    crossterm::terminal::disable_raw_mode()?;
    crossterm::execute!(
        terminal.backend_mut(),
        crossterm::terminal::LeaveAlternateScreen
    )?;

    Ok(())
}

fn render_dashboard(frame: &mut Frame, stats: &Stats) {
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),  // Header
            Constraint::Min(10),   // Table
            Constraint::Length(5), // Stats bar
        ])
        .split(frame.area());

    // Header
    let header = Paragraph::new("ferrite-trace -- Real-time Workflow Tracing (q to quit)")
        .style(Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD))
        .block(Block::default().borders(Borders::BOTTOM));
    frame.render_widget(header, chunks[0]);

    // Workflow/Step table
    let rows: Vec<Row> = stats.recent_events.iter().map(|e| {
        Row::new(vec![
            Cell::from(e.workflow_id.clone()),
            Cell::from(e.step_name.clone()),
            Cell::from(format!("{:.1}ms", e.latency.as_secs_f64() * 1000.0)),
            Cell::from(e.status).style(match e.status {
                "OK" => Style::default().fg(Color::Green),
                "Running" => Style::default().fg(Color::Yellow),
                "Error" => Style::default().fg(Color::Red),
                _ => Style::default(),
            }),
        ])
    }).collect();

    let table = Table::new(
        rows,
        [
            Constraint::Percentage(30),
            Constraint::Percentage(30),
            Constraint::Percentage(20),
            Constraint::Percentage(20),
        ],
    )
    .header(
        Row::new(vec!["Workflow", "Step", "Latency", "Status"])
            .style(Style::default().add_modifier(Modifier::BOLD))
    )
    .block(Block::default().title(" Recent Activity ").borders(Borders::ALL));
    frame.render_widget(table, chunks[1]);

    // Stats bar
    let stats_text = format!(
        " Journal writes/sec: {:.0}  |  Active workflows: {}  |  Timer polls/sec: {:.0}  |  Completed: {} ",
        stats.journal_writes_per_sec,
        stats.active_workflows,
        stats.timer_polls_per_sec,
        stats.total_workflows_completed,
    );
    let stats_bar = Paragraph::new(stats_text)
        .style(Style::default().fg(Color::White).bg(Color::DarkGray))
        .block(Block::default().borders(Borders::TOP));
    frame.render_widget(stats_bar, chunks[2]);
}
```

#### eBPF Program (Kernel-Side)

```rust
// ferrite-trace/ebpf/src/main.rs
// Compiled with aya-bpf for the eBPF target

#![no_std]
#![no_main]

use aya_bpf::prelude::*;
use aya_bpf::macros::{uprobe, map};
use aya_bpf::maps::PerfEventArray;

#[repr(C)]
struct StepEvent {
    event_type: u32,
    timestamp_ns: u64,
    workflow_id: [u8; 64],
    step_name: [u8; 64],
    seq: u64,
    duration_us: u64,
    extra: u64,
}

#[map]
static EVENTS: PerfEventArray<StepEvent> = PerfEventArray::new(0);

#[uprobe]
fn trace_step_execute(ctx: ProbeContext) -> u32 {
    match try_trace_step_execute(&ctx) {
        Ok(()) => 0,
        Err(_) => 1,
    }
}

fn try_trace_step_execute(ctx: &ProbeContext) -> Result<(), i64> {
    let event = StepEvent {
        event_type: 1, // STEP_EXECUTE
        timestamp_ns: unsafe { aya_bpf::helpers::bpf_ktime_get_ns() },
        workflow_id: [0u8; 64], // Read from probe args
        step_name: [0u8; 64],
        seq: 0,
        duration_us: 0,
        extra: 0,
    };

    EVENTS.output(ctx, &event, 0);
    Ok(())
}

#[uprobe]
fn trace_step_complete(ctx: ProbeContext) -> u32 {
    match try_trace_step_complete(&ctx) {
        Ok(()) => 0,
        Err(_) => 1,
    }
}

fn try_trace_step_complete(ctx: &ProbeContext) -> Result<(), i64> {
    let event = StepEvent {
        event_type: 2, // STEP_COMPLETE
        timestamp_ns: unsafe { aya_bpf::helpers::bpf_ktime_get_ns() },
        workflow_id: [0u8; 64],
        step_name: [0u8; 64],
        seq: 0,
        duration_us: 0, // Computed from start timestamp
        extra: 0,
    };

    EVENTS.output(ctx, &event, 0);
    Ok(())
}

#[uprobe]
fn trace_journal_write(ctx: ProbeContext) -> u32 {
    match try_trace_journal_write(&ctx) {
        Ok(()) => 0,
        Err(_) => 1,
    }
}

fn try_trace_journal_write(ctx: &ProbeContext) -> Result<(), i64> {
    let event = StepEvent {
        event_type: 3, // JOURNAL_WRITE
        timestamp_ns: unsafe { aya_bpf::helpers::bpf_ktime_get_ns() },
        workflow_id: [0u8; 64],
        step_name: [0u8; 64],
        seq: 0,
        duration_us: 0,
        extra: 0, // bytes written
    };

    EVENTS.output(ctx, &event, 0);
    Ok(())
}

#[uprobe]
fn trace_timer_poll(ctx: ProbeContext) -> u32 {
    match try_trace_timer_poll(&ctx) {
        Ok(()) => 0,
        Err(_) => 1,
    }
}

fn try_trace_timer_poll(ctx: &ProbeContext) -> Result<(), i64> {
    let event = StepEvent {
        event_type: 4, // TIMER_POLL
        timestamp_ns: unsafe { aya_bpf::helpers::bpf_ktime_get_ns() },
        workflow_id: [0u8; 64],
        step_name: [0u8; 64],
        seq: 0,
        duration_us: 0,
        extra: 0, // timers_due | (timers_fired << 32)
    };

    EVENTS.output(ctx, &event, 0);
    Ok(())
}

#[panic_handler]
fn panic(_info: &core::panic::PanicInfo) -> ! {
    loop {}
}
```

## Design Notes

- **Zero overhead when not attached**: USDT probes (from Task 47) are compiled as NOPs in the ferrite binary. The kernel patches them to active breakpoints only when an eBPF program attaches. When `ferrite-trace` disconnects, the probes revert to NOPs. This means production ferrite processes pay zero cost for observability until someone actively traces them.

- **Aya for eBPF**: Aya is the de facto Rust eBPF library. It provides both the kernel-side (`aya-bpf`, compiled to eBPF bytecode) and user-side (`aya`, loads and manages eBPF programs) components. Writing eBPF in Rust avoids the error-prone C eBPF development cycle.

- **PerfEventArray for data transfer**: Events are sent from eBPF to userspace via a perf event array -- the standard high-performance kernel-to-user communication channel. Each CPU has its own buffer, avoiding contention.

- **ratatui for TUI**: ratatui (fork of tui-rs) provides a modern terminal UI framework. The dashboard updates at a configurable interval (default 100ms) and is designed for quick glanceability.

- **JSON output mode**: For integration with other tools (log aggregation, dashboards, alerting), the `--format json` option streams newline-delimited JSON events to stdout. This can be piped to `jq`, Grafana Agent, or any log collector.

- **Requires root or CAP_BPF**: Attaching eBPF programs requires elevated privileges. This is expected for production observability tools. The tool should print a clear error message if run without sufficient permissions.

- **Linux-only**: eBPF is a Linux kernel feature. The `ferrite-trace` tool only compiles and runs on Linux. The USDT probes in ferrite (Task 47) are feature-gated and compiled as no-ops on non-Linux platforms.

- **Separate binary, not a library**: `ferrite-trace` is a standalone tool that operators run alongside their ferrite application. It has no compile-time dependency on the ferrite application -- it attaches at runtime via PID.

## Acceptance Criteria

- [ ] `ferrite-trace` binary compiles and links (Linux only)
- [ ] `--pid <PID>` attaches to a running ferrite process
- [ ] USDT probes for workflow_start, step_execute, step_complete, journal_write, timer_poll are captured
- [ ] TUI dashboard displays recent workflow/step events in a table
- [ ] TUI shows journal writes/sec, active workflows, timer polls/sec
- [ ] Latency column shows per-step duration
- [ ] Status column distinguishes OK, Running, Error
- [ ] `q` or `Esc` cleanly detaches and exits
- [ ] `--format json` streams events as newline-delimited JSON
- [ ] `--interval-ms` controls TUI refresh rate
- [ ] `--duration` limits tracing to a time window
- [ ] Detaching leaves the target process unaffected
- [ ] Target process has zero overhead when ferrite-trace is not attached
- [ ] Clear error message when run without CAP_BPF / root
- [ ] Integration test: start ferrite process, attach ferrite-trace, verify events captured
- [ ] README with usage examples and screenshots
