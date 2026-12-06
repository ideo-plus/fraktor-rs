//! Programmatic setups an actor system is created with.

mod actor_system_setup;
mod bootstrap_setup;
mod setup_trait;

pub use actor_system_setup::ActorSystemSetup;
pub use bootstrap_setup::BootstrapSetup;
pub use setup_trait::Setup;
