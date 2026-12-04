// SPDX-License-Identifier: Apache-2.0

//! Compatibility of the published DNS types with the port contract.

use core::net::SocketAddr;

use fraktor_actor::kernel::io::dns::{
  DnsSettings, HostDnsConfiguration, NameserverAddressError::InvalidPort, ResolvConf,
  ResolvConfParseError::InvalidNdots, ResolvConfParser,
};

struct StaticDnsConfiguration;

impl HostDnsConfiguration for StaticDnsConfiguration {
  fn name_servers(&self) -> Option<Vec<SocketAddr>> {
    None
  }

  fn resolv_conf(&self) -> Option<ResolvConf> {
    Some(ResolvConf::new(Vec::new(), 2))
  }
}

#[test]
fn a_host_implementing_the_legacy_trait_supplies_the_port_type() {
  let host: &dyn fraktor_actor_port::dns::HostDnsConfiguration = &StaticDnsConfiguration;
  let conf: fraktor_actor_port::dns::ResolvConf = host.resolv_conf().expect("host supplies a configuration");
  assert_eq!(conf.ndots(), 2);
}

#[test]
fn the_legacy_parser_and_error_paths_name_the_port_types() {
  let parser: fraktor_actor_port::dns::ResolvConfParser = ResolvConfParser;
  let ResolvConfParser = parser;

  let ndots_error: fraktor_actor_port::dns::ResolvConfParseError = InvalidNdots;
  assert_eq!(ResolvConfParser::parse_lines(["options ndots:x"]), Err(ndots_error));

  let address_error: fraktor_actor_port::dns::NameserverAddressError = InvalidPort;
  assert_eq!(DnsSettings::parse_nameserver_address("192.0.2.53:65536"), Err(address_error));
}
