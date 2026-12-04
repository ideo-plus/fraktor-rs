//! Parsers for the DNS name server and resolver configuration, and for DNS
//! messages in their wire format.

mod cache_policy;
mod dns_settings;
mod dns_settings_config;
mod dns_settings_error;
mod dns_settings_values;
mod domain_name;
mod message;
mod message_flags;
mod nameservers_setting;
mod ndots_setting;
mod non_positive_ttl_error;
mod question;
mod record_class;
mod record_class_code;
mod record_type;
mod record_type_code;
mod resource_record;
mod search_domains_setting;
mod ttl;
mod ttl_setting;
mod wire_format_error;
mod wire_reader;

pub use fraktor_actor_port::dns::HostDnsConfiguration;
pub use fraktor_actor_port::dns::NameserverAddressError;
pub use fraktor_actor_port::dns::ResolvConf;
pub use fraktor_actor_port::dns::ResolvConfParseError;
pub use fraktor_actor_port::dns::ResolvConfParser;
pub use fraktor_actor_port::id::IdGenerationError;
pub use fraktor_actor_port::id::IdGenerator;
pub use fraktor_actor_port::id::IdGeneratorPolicy;

pub use cache_policy::CachePolicy;
pub use dns_settings::DnsSettings;
pub use dns_settings_config::DnsSettingsConfig;
pub use dns_settings_error::DnsSettingsError;
pub use dns_settings_values::DnsSettingsValues;
pub use domain_name::DomainName;
pub use message::Message;
pub use message_flags::MessageFlags;
pub use nameservers_setting::NameserversSetting;
pub use ndots_setting::NdotsSetting;
pub use non_positive_ttl_error::NonPositiveTtlError;
pub use question::Question;
pub use record_class::RecordClass;
pub use record_class_code::RecordClassCode;
pub use record_type::RecordType;
pub use record_type_code::RecordTypeCode;
pub use resource_record::ResourceRecord;
pub use search_domains_setting::SearchDomainsSetting;
pub use ttl::Ttl;
pub use ttl_setting::TtlSetting;
pub use wire_format_error::WireFormatError;
pub use wire_reader::WireReader;
