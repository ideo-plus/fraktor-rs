//! The port for the ids of DNS requests: the generator, its policy, and the
//! error it reports.

mod id_generation_error;
mod id_generator;
mod id_generator_policy;

pub use id_generation_error::IdGenerationError;
pub use id_generator::IdGenerator;
pub use id_generator_policy::IdGeneratorPolicy;
