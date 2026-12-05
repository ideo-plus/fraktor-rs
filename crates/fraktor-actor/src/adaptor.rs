//! Standard-library backed implementations.
//!
//! The implementations of the ports live in `fraktor-actor-adaptor-std`,
//! which knows nothing of the kernel; this module keeps their old paths and
//! holds the parts that need the kernel's types (#931 S6b, #946).

#[cfg(feature = "tokio")]
use std::sync::Arc;

#[cfg(feature = "tokio")]
use fraktor_actor_adaptor_tokio::{TokioClock, TokioSignal, TokioSpawner};
#[cfg(feature = "tokio")]
use fraktor_actor_kernel::kernel::actor::Terminated;
#[cfg(feature = "tokio")]
use fraktor_actor_kernel::kernel::actor_system::{ActorSystem, DriveControl, TerminationFailure, TerminationFuture};
#[cfg(feature = "tokio")]
use fraktor_actor_kernel::kernel::setup::ActorSystemSetup;
#[cfg(feature = "tokio")]
use fraktor_actor_port::TaskSpawner;
#[cfg(feature = "tokio")]
use tokio::runtime::Handle;
#[cfg(feature = "tokio")]
use tokio::task::{JoinError, JoinHandle};

mod channel_boundary;
#[cfg(feature = "tokio")]
mod tokio_boundary;
#[cfg(feature = "tracing")]
mod tracing_logger;
mod wait_driver;

pub use fraktor_actor_adaptor_std::dns::{SystemHostDnsConfiguration, UnsupportedHostDnsPlatformError};
pub use fraktor_actor_adaptor_std::id::{RandomIdGenerator, UnsupportedIdGeneratorPolicyError};
pub use fraktor_actor_adaptor_std::{
  CondvarSignal, RevolverSchedulerDriver, SenderThreadTrampoline, StdLockFactory, SystemClock, UnwindCatcher,
};

// The types the kernel crate defines keep their old paths here (#950,
// approved in e38169 and e38154). The adaptor exists only with `std`, which
// turns on the kernel's `blocking-api` that defines them.
pub use fraktor_actor_kernel::kernel::actor::ActorNotFound;
pub use fraktor_actor_kernel::kernel::actor::ResolveOneFuture;
pub use fraktor_actor_kernel::kernel::actor_system::TerminationWaitError;
pub use fraktor_actor_kernel::kernel::pattern::AskError;
pub use fraktor_actor_kernel::kernel::pattern::AskFuture;
pub use fraktor_actor_kernel::kernel::pattern::ErrorMessage;
pub use fraktor_actor_kernel::kernel::pattern::StatusAskError;
pub use fraktor_actor_kernel::kernel::pattern::StatusAskFuture;
pub use fraktor_actor_kernel::kernel::pattern::StatusReply;
pub use fraktor_actor_kernel::kernel::pattern::StatusReplyAck;

pub use channel_boundary::ChannelBoundary;
#[cfg(feature = "tracing")]
pub use tracing_logger::TracingLogger;
pub use wait_driver::attach_wait_driver;

#[cfg(feature = "tokio")]
type SystemTaskResult = Result<Result<Terminated, TerminationFailure>, JoinError>;

/// Owns the task driving a system on Tokio.
#[cfg(feature = "tokio")]
pub struct SpawnedActorSystem {
  control: Arc<DriveControl<TokioSignal>>,
  terminated: TerminationFuture,
  task: JoinHandle<SystemTaskResult>,
}

#[cfg(feature = "tokio")]
impl SpawnedActorSystem {
  /// Returns a handle that completes when the system terminates.
  pub fn when_terminated(&self) -> TerminationFuture {
    self.terminated.clone()
  }

  /// Requests termination and waits for the driver to finish on its runtime.
  ///
  /// # Errors
  ///
  /// Returns a join error if the runtime cancelled the driver or it panicked.
  /// A reported root guardian failure is the inner termination result.
  pub async fn shutdown(mut self) -> Result<Result<Terminated, TerminationFailure>, JoinError> {
    self.control.request_shutdown();
    (&mut self.task).await?
  }
}

#[cfg(feature = "tokio")]
impl Drop for SpawnedActorSystem {
  fn drop(&mut self) {
    self.control.request_shutdown();
  }
}

/// Creates a system, runs `initialize` with sole access to it, then starts
/// its driver on `handle`. Initialization can return actor references for
/// use after the driver takes ownership. `handle` must have a timer enabled.
///
/// # Panics
///
/// Propagates the startup errors of [`ActorSystem::with_setup`] as panics.
#[cfg(feature = "tokio")]
pub fn spawn_system<T>(
  handle: &Handle,
  name: &str,
  setup: ActorSystemSetup,
  initialize: impl FnOnce(&mut ActorSystem) -> T,
) -> (SpawnedActorSystem, T) {
  let boundary = Arc::new(tokio_boundary::TokioBoundary::new());
  let control = Arc::new(DriveControl::new(boundary.signal()));
  let mut system = ActorSystem::with_setup(name, boundary, setup);
  system.set_clock(Arc::new(TokioClock::new(handle)));
  let initialized = initialize(&mut system);
  let terminated = system.when_terminated();
  let tasks = TokioSpawner::new(handle);
  let task = tasks.spawn(system.drive_async(Arc::clone(&control), tasks.clone()));
  (SpawnedActorSystem { control, terminated, task }, initialized)
}
