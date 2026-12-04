//! The host's DNS configuration as the standard library reads it, and the
//! platforms it cannot read it on.

mod system_host_dns_configuration;
mod unsupported_host_dns_platform_error;
mod windows_adapter;
mod windows_ip_helper;

pub use system_host_dns_configuration::SystemHostDnsConfiguration;
pub use unsupported_host_dns_platform_error::UnsupportedHostDnsPlatformError;
