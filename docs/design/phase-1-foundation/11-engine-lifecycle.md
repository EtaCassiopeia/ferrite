# Task 11: Engine Builder and Lifecycle

**Phase**: 1 - Foundation
**Depends on**: 10 (Worker model)
**Blocks**: 12, 13
**Estimated size**: Medium PR

---

## Objective

Implement the `Engine` -- the top-level coordinator that users interact with. Includes the builder pattern, startup sequence, and shutdown.

## What to Implement

### `ferrite-core/src/engine.rs`

#### EngineConfig

```rust
pub struct EngineConfig {
    pub worker_threads: usize,              // default 4
    pub max_journal_entries: usize,         // default 10_000
    pub timer_poll_interval: Duration,      // default 1s
    pub recovery_batch_size: usize,         // default 100
    pub lock_ttl: Duration,                 // default 30s
    pub shutdown_timeout: Duration,         // default 30s
}

impl Default for EngineConfig {
    fn default() -> Self { ... }
}
```

#### Engine Struct

```rust
pub struct Engine {
    backend: Arc<dyn Backend>,
    registry: Arc<WorkflowRegistry>,
    worker_pool: Option<WorkerPool>,
    config: EngineConfig,
    started: AtomicBool,
}
```

#### Builder Pattern

```rust
pub struct EngineBuilder {
    backend: Option<Arc<dyn Backend>>,
    config: EngineConfig,
}

impl EngineBuilder {
    pub fn backend(mut self, backend: impl Backend + 'static) -> Self {
        self.backend = Some(Arc::new(backend));
        self
    }

    pub fn worker_threads(mut self, n: usize) -> Self {
        self.config.worker_threads = n;
        self
    }

    pub fn timer_poll_interval(mut self, d: Duration) -> Self {
        self.config.timer_poll_interval = d;
        self
    }

    // ... other config methods ...

    pub async fn build(self) -> Result<Engine> {
        let backend = self.backend
            .ok_or_else(|| DurableError::Backend("backend is required".into()))?;

        Ok(Engine {
            backend,
            registry: Arc::new(WorkflowRegistry::new()),
            worker_pool: None,
            config: self.config,
            started: AtomicBool::new(false),
        })
    }
}

impl Engine {
    pub fn builder() -> EngineBuilder {
        EngineBuilder {
            backend: None,
            config: EngineConfig::default(),
        }
    }
}
```

#### Registration

```rust
impl Engine {
    /// Register a workflow function by name.
    /// Must be called before `start()`.
    pub fn register<F, T, Input, Fut>(&self, name: &str, f: F)
    where
        Input: DeserializeOwned + Send + 'static,
        T: Serialize + Send + 'static,
        F: Fn(&Ctx, Input) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<T>> + Send + 'static,
    {
        // Wrap the typed function into the untyped factory
        let factory = move |ctx: &Ctx, input: serde_json::Value| -> BoxFuture<'_, Result<serde_json::Value>> {
            Box::pin(async move {
                let typed_input: Input = serde_json::from_value(input)
                    .map_err(|e| DurableError::Serialization(e.to_string()))?;
                let result = f(ctx, typed_input).await?;
                serde_json::to_value(result)
                    .map_err(|e| DurableError::Serialization(e.to_string()))
            })
        };

        Arc::get_mut(&mut self.registry)
            .expect("cannot register after start()")
            .register(name, factory);
    }
}
```

#### Startup

```rust
impl Engine {
    pub async fn start(&mut self) -> Result<()> {
        if self.started.load(Ordering::SeqCst) {
            return Err(DurableError::Backend("engine already started".into()));
        }

        // 1. Create worker pool
        let pool = WorkerPool::new(
            self.config.worker_threads,
            self.backend.clone(),
            self.registry.clone(),
        );
        self.worker_pool = Some(pool);

        // 2. Timer polling loop (Phase 2, placeholder here)
        // self.start_timer_poller();

        // 3. Recovery (Task 13)
        // self.run_recovery().await?;

        self.started.store(true, Ordering::SeqCst);
        tracing::info!("ferrite engine started");
        Ok(())
    }
}
```

#### Shutdown

```rust
impl Engine {
    pub async fn shutdown(mut self) -> Result<()> {
        tracing::info!("ferrite engine shutting down");

        // 1. Stop accepting new workflows
        self.started.store(false, Ordering::SeqCst);

        // 2. (Phase 2: Cancel timer polling loop)

        // 3. Shut down worker pool (waits for in-flight workflows)
        if let Some(pool) = self.worker_pool.take() {
            pool.shutdown().await;
        }

        // 4. Release all locks
        // (Phase 2: release_all_locks)

        tracing::info!("ferrite engine shut down complete");
        Ok(())
    }
}
```

## Acceptance Criteria

- [ ] `Engine::builder()` creates an EngineBuilder
- [ ] Builder validates that backend is provided
- [ ] `engine.register()` stores workflow factories
- [ ] `engine.start()` creates the worker pool
- [ ] `engine.start()` cannot be called twice
- [ ] `engine.shutdown()` cleanly stops workers
- [ ] Registrations cannot happen after start
- [ ] Config defaults are sensible
- [ ] Test: build engine with SQLite backend
- [ ] Test: register and start engine
- [ ] Test: shutdown is clean (no hanging tasks)
