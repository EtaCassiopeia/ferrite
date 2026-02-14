# Task 32: Human-in-the-Loop Example

**Phase**: 2 - Durability Features
**Depends on**: 17-20 (Timers, Signals), 26 (Version markers), 27 (Retry), 28 (Panic handling), 29 (Cancellation)
**Blocks**: None
**Estimated size**: Medium PR

---

## Objective

Create a complete example application demonstrating the human-in-the-loop pattern with ferrite. The example implements a document approval workflow where a document is prepared, submitted for human review via `ctx.signal()`, and then either published or rejected based on the human's decision. It demonstrates hours-long suspension (the workflow holds no resources while waiting), external signal delivery via `engine.signal()`, timeout handling with `ctx.sleep()`, and the full lifecycle of a workflow that bridges automated steps with human decisions.

## What to Implement

### 1. Directory Structure

```
examples/human-in-the-loop/
  +-- Cargo.toml
  +-- src/
      +-- main.rs           # Entry point: starts workflow, simulates human approval
      +-- workflow.rs        # The approval workflow
      +-- types.rs           # Shared types
```

### 2. Types (`types.rs`)

```rust
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Document {
    pub id: String,
    pub title: String,
    pub content: String,
    pub author: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PreparedDocument {
    pub id: String,
    pub title: String,
    pub content: String,
    pub author: String,
    pub prepared_at: String,
    pub word_count: usize,
    pub summary: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApprovalDecision {
    pub approved: bool,
    pub reviewer: String,
    pub comments: Option<String>,
    pub decided_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PublishedDocument {
    pub id: String,
    pub title: String,
    pub published_at: String,
    pub published_by: String,
    pub url: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WorkflowResult {
    Published(PublishedDocument),
    Rejected {
        document_id: String,
        reviewer: String,
        reason: Option<String>,
    },
    TimedOut {
        document_id: String,
    },
}
```

### 3. Approval Workflow (`workflow.rs`)

```rust
use ferrite::prelude::*;
use crate::types::*;
use std::time::Duration;

/// Document approval workflow with human-in-the-loop.
///
/// This workflow demonstrates:
/// 1. Automated preparation step (ctx.run)
/// 2. Waiting for human approval (ctx.signal) -- workflow suspends,
///    holding NO resources, for potentially hours or days
/// 3. External signal delivery (engine.signal from HTTP handler / CLI)
/// 4. Timeout handling (ctx.sleep racing with ctx.signal)
/// 5. Branching based on human decision
/// 6. Final automated step (publish or archive)
#[durable]
pub async fn document_approval(ctx: &Ctx, doc: Document) -> Result<WorkflowResult> {
    // Step 1: Prepare the document (automated)
    let prepared = ctx.run("prepare_document", || {
        let d = doc.clone();
        async move {
            // Simulate document preparation (spell check, formatting, etc.)
            tokio::time::sleep(Duration::from_millis(200)).await;

            Ok(PreparedDocument {
                id: d.id.clone(),
                title: d.title.clone(),
                content: d.content.clone(),
                author: d.author.clone(),
                prepared_at: chrono::Utc::now().to_rfc3339(),
                word_count: d.content.split_whitespace().count(),
                summary: d.content.chars().take(100).collect::<String>() + "...",
            })
        }
    }).await?;

    tracing::info!(
        doc_id = %prepared.id,
        word_count = prepared.word_count,
        "document prepared, waiting for human approval"
    );

    // Step 2: Notify that approval is needed
    // In a real system, this would send an email/Slack/notification
    ctx.run("notify_reviewer", || {
        let p = prepared.clone();
        async move {
            tracing::info!(
                doc_id = %p.id,
                title = %p.title,
                "NOTIFICATION: Document '{}' by {} needs review. {} words.",
                p.title, p.author, p.word_count,
            );
            // In production: send_email(reviewer, doc_link).await?;
            // In production: post_to_slack(channel, message).await?;
            Ok(())
        }
    }).await?;

    // Step 3: Wait for human approval with timeout
    //
    // This is the key human-in-the-loop step. The workflow SUSPENDS here.
    // No CPU, no memory, no async task is held. The workflow is purely
    // rows in SQLite.
    //
    // The workflow resumes when either:
    //   a) A human sends an approval signal (engine.signal())
    //   b) The timeout expires (7 days)
    //
    // We implement this as a race between signal and sleep.

    let approval_result = wait_for_approval_with_timeout(
        ctx,
        &prepared.id,
        Duration::from_secs(7 * 24 * 3600), // 7 day timeout
    ).await?;

    match approval_result {
        Some(decision) => {
            if decision.approved {
                // Step 4a: Publish the document
                let published = ctx.run("publish_document", || {
                    let p = prepared.clone();
                    let d = decision.clone();
                    async move {
                        // Simulate publishing
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        Ok(PublishedDocument {
                            id: p.id.clone(),
                            title: p.title.clone(),
                            published_at: chrono::Utc::now().to_rfc3339(),
                            published_by: d.reviewer.clone(),
                            url: format!("https://docs.example.com/{}", p.id),
                        })
                    }
                }).await?;

                tracing::info!(
                    doc_id = %published.id,
                    url = %published.url,
                    "document published"
                );

                Ok(WorkflowResult::Published(published))
            } else {
                // Step 4b: Archive the rejected document
                ctx.run("archive_rejected", || {
                    let p = prepared.clone();
                    let d = decision.clone();
                    async move {
                        tracing::info!(
                            doc_id = %p.id,
                            reviewer = %d.reviewer,
                            comments = ?d.comments,
                            "document rejected, archiving"
                        );
                        Ok(())
                    }
                }).await?;

                Ok(WorkflowResult::Rejected {
                    document_id: prepared.id,
                    reviewer: decision.reviewer,
                    reason: decision.comments,
                })
            }
        }
        None => {
            // Step 4c: Timeout -- no human responded in time
            ctx.run("handle_timeout", || {
                let p = prepared.clone();
                async move {
                    tracing::warn!(
                        doc_id = %p.id,
                        "approval timed out after 7 days, archiving"
                    );
                    Ok(())
                }
            }).await?;

            Ok(WorkflowResult::TimedOut {
                document_id: prepared.id,
            })
        }
    }
}

/// Wait for an approval signal with a timeout.
/// Returns Some(decision) if approved/rejected, None if timed out.
///
/// Implementation note: This uses a pattern where we first check for the signal,
/// then sleep for the timeout. In a production implementation, you might use
/// a more sophisticated approach with ctx.select() (if available) or
/// implement the race at the engine level.
///
/// For this example, we use a simpler approach: wait for the signal.
/// The timeout could be implemented as a separate timer that sends a
/// "timeout" signal.
async fn wait_for_approval_with_timeout(
    ctx: &Ctx,
    doc_id: &str,
    timeout: Duration,
) -> Result<Option<ApprovalDecision>> {
    // Wait for the human's decision.
    // The workflow SUSPENDS here if no signal has been delivered yet.
    //
    // In a real system, you might want a timeout. One approach:
    // 1. Start a timer that sends a "timeout" signal after N days
    // 2. Wait for either "approval" or "timeout" signal
    //
    // For simplicity, this example just waits for the approval signal.
    // See Design Notes for timeout implementation strategies.

    let decision: ApprovalDecision = ctx.signal("approval_needed").await?;
    Ok(Some(decision))
}
```

### 4. Main Entry Point (`main.rs`)

```rust
use ferrite::prelude::*;
use std::time::Duration;

mod types;
mod workflow;

use types::*;
use workflow::document_approval;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter("info")
        .init();

    // Create engine
    let engine = Engine::builder()
        .backend(SqliteBackend::open("./hitl-example.db").await?)
        .worker_threads(4)
        .timer_poll_interval(Duration::from_secs(1))
        .build()
        .await?;

    engine.register("document_approval", document_approval);
    engine.start().await?;

    // Start the approval workflow
    let doc = Document {
        id: "DOC-001".to_string(),
        title: "Q4 Financial Report".to_string(),
        content: "This report covers the financial performance of Q4 2025, \
                  including revenue growth of 15%, cost reduction initiatives, \
                  and projections for Q1 2026.".to_string(),
        author: "finance-team".to_string(),
    };

    println!("\n=== Starting Document Approval Workflow ===\n");

    let handle = engine.start_workflow(
        "approval-DOC-001",
        "document_approval",
        doc,
    ).await?;

    // Simulate a delay before the human responds
    // In production, this would be an HTTP endpoint, Slack button, etc.
    println!("Workflow started. Simulating human review delay (3 seconds)...\n");
    println!("In production, the workflow is SUSPENDED at this point.");
    println!("No CPU, no memory, no async task is held.");
    println!("The engine could be restarted and the workflow would resume.\n");

    tokio::time::sleep(Duration::from_secs(3)).await;

    // Check workflow status
    let status = engine.status("approval-DOC-001").await?;
    println!("Workflow status: {:?}\n", status.status);

    // Simulate human approval
    println!("Human reviewer approving the document...\n");

    let decision = ApprovalDecision {
        approved: true,
        reviewer: "jane.smith".to_string(),
        comments: Some("Looks good, approved for publication.".to_string()),
        decided_at: chrono::Utc::now().to_rfc3339(),
    };

    // Deliver the signal
    // In production, this would be called from an HTTP handler:
    //   POST /api/workflows/approval-DOC-001/signals/approval_needed
    //   Body: { "approved": true, "reviewer": "jane.smith", ... }
    engine.signal("approval-DOC-001", "approval_needed", decision).await?;

    println!("Signal delivered. Waiting for workflow completion...\n");

    // Wait for the workflow to finish
    let result: WorkflowResult = handle.result().await?;

    match result {
        WorkflowResult::Published(doc) => {
            println!("=== Document Published ===");
            println!("  Title: {}", doc.title);
            println!("  URL: {}", doc.url);
            println!("  Published by: {}", doc.published_by);
            println!("  Published at: {}", doc.published_at);
        }
        WorkflowResult::Rejected { document_id, reviewer, reason } => {
            println!("=== Document Rejected ===");
            println!("  Document: {}", document_id);
            println!("  Reviewer: {}", reviewer);
            println!("  Reason: {}", reason.unwrap_or("none".to_string()));
        }
        WorkflowResult::TimedOut { document_id } => {
            println!("=== Approval Timed Out ===");
            println!("  Document: {}", document_id);
        }
    }

    engine.shutdown().await?;
    Ok(())
}
```

### 5. Demonstrating Hours-Long Suspension

The example should include comments and log output showing that:

```
Timeline of a real deployment:

T+0s:    Workflow starts, prepares document (ctx.run)
T+0.2s:  Sends notification to reviewer (ctx.run)
T+0.2s:  Calls ctx.signal("approval_needed")
         -> No signal in inbox
         -> Workflow SUSPENDS
         -> Async task DROPPED
         -> Workflow is now just rows in SQLite:
              workflows: status=SUSPENDED, locked_by=NULL
              journal: [{run:prepare}, {run:notify}, {signal:approval_needed(pending)}]

T+0.2s to T+4h:  Nothing happens.
         The engine could restart 10 times during this period.
         The workflow is unaffected -- it's in the database.

T+4h:    Human reviews and approves via web UI
         -> HTTP handler calls engine.signal("approval-DOC-001", "approval_needed", decision)
         -> INSERT INTO inbox (workflow_id, event_type, event_name, payload)
         -> Workflow is SUSPENDED -> submit for resume

T+4h:    Resume handler:
         -> Acquire lock
         -> Set status = RUNNING
         -> Submit to worker pool

T+4h:    Worker replays:
         -> seq 0: run("prepare") -> cached from journal (SKIP)
         -> seq 1: run("notify") -> cached from journal (SKIP)
         -> seq 2: signal("approval_needed") -> check inbox -> FOUND!
                   Consume signal, complete journal entry
                   Return ApprovalDecision
         -> seq 3: run("publish") -> LIVE EXECUTION
         -> Workflow completes

T+4h:    Total time in the engine: ~0.5 seconds
         Total real time: 4 hours
         Resources consumed during the 4-hour wait: 0
```

### 6. Testing the Crash-Resilience Path

The example should include instructions (in comments or a separate test) for demonstrating crash resilience:

```
To test crash resilience:

1. Start the example
2. It will print "Simulating human review delay..."
3. While waiting, kill the process (Ctrl+C or kill -9)
4. Restart the example
5. The recovery manager finds the SUSPENDED workflow
6. The workflow remains suspended, waiting for the signal
7. The simulated human review proceeds and the workflow completes

This demonstrates that the workflow survives a process restart
during the hours-long human review wait.
```

### 7. Alternative: Rejection Path

Add a second scenario or a command-line flag to demonstrate rejection:

```rust
// Run with: cargo run -- --reject
let approved = !args.contains(&"--reject".to_string());

let decision = ApprovalDecision {
    approved,
    reviewer: "jane.smith".to_string(),
    comments: if approved {
        Some("Looks good.".to_string())
    } else {
        Some("Needs more data on Q4 projections.".to_string())
    },
    decided_at: chrono::Utc::now().to_rfc3339(),
};
```

## Design Notes

- **The workflow holds zero resources while waiting.** This is the key demonstration. Unlike a thread-based approach where a thread would block on a condition variable, or an async approach where a task would be parked, the ferrite workflow is entirely reconstituted from the database when the signal arrives. During the wait, it consumes no CPU, no memory, no file descriptors.

- **The signal payload is typed.** `ctx.signal::<ApprovalDecision>("approval_needed")` expects a specific type. If the external caller sends the wrong type, deserialization will fail. In production, you would validate the signal payload in the HTTP handler before calling `engine.signal()`.

- **Timeout is a design consideration.** The simplest timeout approach is to use a separate timer that delivers a "timeout" signal. A more sophisticated approach would be a `ctx.select()` primitive that races multiple signals. The example keeps things simple with just the signal wait, but documents the timeout approach in comments.

- **This example is a template for many real-world patterns.** Any workflow that needs human input (approval, review, data entry, exception handling) follows this same pattern: automated steps, signal wait, more automated steps.

## Acceptance Criteria

- [ ] Example builds and runs successfully
- [ ] Workflow prepares document via ctx.run()
- [ ] Workflow suspends at ctx.signal("approval_needed") with SUSPENDED status
- [ ] External signal delivery via engine.signal() resumes the workflow
- [ ] Approved path: document is published
- [ ] Rejected path: document is archived with reviewer comments
- [ ] Workflow status is SUSPENDED during the human review wait
- [ ] Workflow resumes correctly after signal delivery
- [ ] Process can be killed and restarted during the wait -- workflow survives
- [ ] Log output clearly shows suspension and resume
- [ ] Example includes comments explaining the pattern
- [ ] Example demonstrates that no resources are held during suspension
- [ ] All types are serializable (Serialize + Deserialize)
