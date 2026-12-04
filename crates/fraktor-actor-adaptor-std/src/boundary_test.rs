//! Unit tests for [`ChannelBoundary`](super::ChannelBoundary).

use core::time::Duration;

use fraktor_actor_port::Transport;

use super::ChannelBoundary;

#[test]
fn polling_an_idle_boundary_returns_none() {
  let boundary = ChannelBoundary::<u32>::new();

  assert!(boundary.poll().is_none());
}

#[test]
fn polling_within_returns_none_when_nothing_arrives() {
  let boundary = ChannelBoundary::<u32>::new();

  assert!(boundary.poll_within(Duration::from_millis(10)).is_none());
}

#[test]
fn a_posted_value_is_polled_once_and_clears_the_pending_count() {
  let boundary = ChannelBoundary::<u32>::new();

  boundary.post(7);
  assert!(boundary.has_pending());
  assert_eq!(boundary.poll(), Some(7));
  assert!(!boundary.has_pending());
  assert!(boundary.poll().is_none());
}

#[test]
fn a_closed_boundary_drops_what_is_posted_after_it_closed() {
  let boundary = ChannelBoundary::<u32>::new();

  boundary.post(1);
  boundary.close();
  boundary.post(2);
  assert_eq!(boundary.poll(), Some(1));
  assert!(boundary.poll().is_none());
  assert!(!boundary.has_pending());
}
