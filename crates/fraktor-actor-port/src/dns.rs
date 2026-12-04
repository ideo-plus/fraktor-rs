//! The port for the host's DNS configuration, and the parsing of
//! `resolv.conf` and of a name server's address.

mod host_dns_configuration;
mod nameserver_address_error;
mod nameserver_address_parser;
mod resolv_conf;
mod resolv_conf_parse_error;
mod resolv_conf_parser;

pub use host_dns_configuration::HostDnsConfiguration;
pub use nameserver_address_error::NameserverAddressError;
pub use nameserver_address_parser::parse_nameserver_address;
pub use resolv_conf::ResolvConf;
pub use resolv_conf_parse_error::ResolvConfParseError;
pub use resolv_conf_parser::ResolvConfParser;
