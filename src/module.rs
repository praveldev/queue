//! The module that connects the queues and runs the processors (`BullModule`).

use std::{marker::PhantomData, sync::Arc};

use pravel::{
    Export, Module, ModuleBuilder, ModuleOptions, OnApplicationShutdown, OnModuleDestroy,
    OptionsModule, ProviderCell, Result, ShutdownSignal,
};

use crate::{
    JobData, MemoryBackend, Processor, Queue, QueueBackend, QueueOptions,
    options::Store,
    queue::Shared,
    redis::RedisBackend,
    worker::{WorkerServer, Workers},
};

/// Connects the queues and runs the processors of the application (`BullModule`). Import it in every module that adds
/// jobs, and list the classes with `#[process]` methods in `providers`. An application has one: all imports name the
/// same `O`. It exports [`Queue<T>`](Queue) for every [`JobData`].
///
/// Jobs are taken after every `on_application_bootstrap`, in an application served with `listen` or
/// `serve_connected`. An application context takes none, but can add. For a shutdown that waits for running jobs, call
/// `enable_shutdown_hooks()`.
///
/// ```
/// use pravel::prelude::*;
/// use pravel_queue::{JobData, Queue, QueueModule, QueueOptions};
/// use serde::{Deserialize, Serialize};
///
/// /// The jobs of the queue `mail`.
/// #[derive(Serialize, Deserialize)]
/// pub enum MailJob { Welcome { user_id: i64 }, Invoice { order_id: i64 } }
///
/// impl JobData for MailJob { const QUEUE: &'static str = "mail"; }
///
/// /// Where the jobs are kept (`BullModule.forRoot`).
/// pub struct AppQueue;
///
/// impl ModuleOptions for AppQueue {
///     type Options = QueueOptions;
///     type Imports = ();
///     /// Keeps the jobs in Redis.
///     async fn create((): ()) -> Result<QueueOptions> { Ok(QueueOptions::redis("redis://redis:6379")) }
/// }
///
/// #[injectable]
/// impl UsersService {
///     fn constructor(mail: Queue<MailJob>);
///
///     pub async fn register(user_id: i64) -> Result<()> {
///         self.mail.add(MailJob::Welcome { user_id }).await?;
///         Ok(())
///     }
/// }
///
/// #[module(imports = [QueueModule<AppQueue>], providers = [UsersService])]
/// pub struct UsersModule;
/// ```
pub struct QueueModule<O: ModuleOptions<Options = QueueOptions>> {
    shared: Arc<Shared>,
    workers: Arc<Workers>,
    marker: PhantomData<fn() -> O>,
}

impl<O: ModuleOptions<Options = QueueOptions>> Module for QueueModule<O> {
    type Imports = (Arc<OptionsModule<O>>,);

    /// Connects to the store, unless a test replaced `dyn QueueBackend`. Fails when Redis cannot be reached or is too
    /// old (QU-X5).
    async fn create((options,): Self::Imports) -> Result<Self> {
        let options: Arc<QueueOptions> = options.export();
        let backend = ProviderCell::<dyn QueueBackend>::new()
            .get_or_init(async {
                let backend: Arc<dyn QueueBackend> = match &options.store {
                    Store::Redis(url) => {
                        Arc::new(RedisBackend::connect(url, options.prefix.as_deref()).await?)
                    }
                    Store::Memory => {
                        tracing::info!("jobs are kept in memory: they are lost with the process");
                        Arc::new(MemoryBackend::new())
                    }
                };
                Ok(backend)
            })
            .await?;
        Ok(Self {
            shared: Shared::new(backend.clone(), options.max_job_size),
            workers: Workers::new(backend, options.lock, options.max_stalled),
            marker: PhantomData,
        })
    }

    /// Collects the processors, connects the server that runs them, and schedules the shutdown hooks.
    fn configure(self: &Arc<Self>, module: &mut ModuleBuilder) {
        let workers = self.workers.clone();
        module.connect(WorkerServer {
            workers: workers.clone(),
        });
        module.collect::<Processor, _>(move |processors| workers.register(processors));
        module.on_module_destroy(self);
        module.on_application_shutdown(self);
    }
}

impl<O: ModuleOptions<Options = QueueOptions>, T: JobData> Export<Queue<T>> for QueueModule<O> {
    /// Returns the queue `T::QUEUE`.
    fn export(&self) -> Arc<Queue<T>> {
        Arc::new(Queue::new(self.shared.clone()))
    }
}

impl<O: ModuleOptions<Options = QueueOptions>> OnModuleDestroy for QueueModule<O> {
    /// Takes no more jobs (QU-19). The drain of the application waits for those that run.
    async fn on_module_destroy(&self) -> Result<()> {
        self.workers.stop();
        Ok(())
    }
}

impl<O: ModuleOptions<Options = QueueOptions>> OnApplicationShutdown for QueueModule<O> {
    /// Names the jobs that outlived the shutdown timeout (QU-21), and closes the store.
    async fn on_application_shutdown(&self, _signal: Option<ShutdownSignal>) -> Result<()> {
        self.workers.close().await;
        Ok(())
    }
}
