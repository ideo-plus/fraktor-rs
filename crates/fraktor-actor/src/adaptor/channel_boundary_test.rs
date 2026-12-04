//! Unit tests for [`ChannelBoundary`](super::ChannelBoundary).

use core::time::Duration;

use super::ChannelBoundary;
use crate::kernel::executor::ShardBoundary;

#[test]
fn polling_an_idle_boundary_returns_none() {
  let boundary = ChannelBoundary::new();

  assert!(boundary.poll().is_none());
}

#[test]
fn polling_within_returns_none_when_nothing_arrives() {
  let boundary = ChannelBoundary::new();

  assert!(boundary.poll_within(Duration::from_millis(10)).is_none());
}
