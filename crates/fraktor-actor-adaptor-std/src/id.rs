//! The standard library's generator of DNS request ids, and the policy it
//! does not support.

mod random_id_generator;
mod unsupported_id_generator_policy_error;

pub use random_id_generator::RandomIdGenerator;
pub use unsupported_id_generator_policy_error::UnsupportedIdGeneratorPolicyError;
