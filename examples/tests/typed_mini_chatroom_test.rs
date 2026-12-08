// SPDX-License-Identifier: Apache-2.0

//! `BehaviorTestKit` and `ActorTestKit` / `TestProbe` tests for the typed chat room mini-app.
//!
//! Run:
//! `cargo test -p fraktor-examples --test typed_mini_chatroom_test`

use std::sync::{Arc, Mutex};

use fraktor_actor_typed::behavior::{Behavior, Behaviors};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit,
  behavior_test_kit::{BehaviorTestKit, TestInbox},
};

mod chat_room {
  use std::fmt::Write as _;

  use fraktor_actor_typed::{
    actor_ref::ActorRef,
    behavior::{Behavior, Behaviors},
  };

  #[derive(Debug)]
  pub(super) enum RoomCommand {
    GetSession { screen_name: String, reply_to: ActorRef<SessionEvent> },
    PublishSessionMessage(PublishPayload),
  }

  #[derive(Debug)]
  pub(super) struct PublishPayload {
    screen_name: String,
    message: String,
  }

  #[derive(Clone, Debug, PartialEq)]
  pub(super) enum SessionEvent {
    SessionGranted { handle: ActorRef<SessionCommand> },
    SessionDenied { reason: String },
    MessagePosted { screen_name: String, message: String },
  }

  #[derive(Clone, Debug, PartialEq)]
  pub(super) enum SessionCommand {
    PostMessage { message: String },
    NotifyClient(NotifyPayload),
  }

  #[derive(Clone, Debug, PartialEq)]
  pub(super) struct NotifyPayload {
    screen_name: String,
    message: String,
  }

  pub(super) fn behavior() -> Behavior<RoomCommand> {
    chat_room(Vec::new())
  }

  fn chat_room(sessions: Vec<ActorRef<SessionCommand>>) -> Behavior<RoomCommand> {
    Behaviors::receive(move |ctx, command| match command {
      | RoomCommand::GetSession { screen_name, reply_to } => {
        if screen_name.trim().is_empty() {
          reply_to.tell(SessionEvent::SessionDenied { reason: String::from("screen name must not be empty") });
          return Behaviors::same();
        }
        let encoded_name = encode_actor_name(&screen_name);
        let session_ref = ctx.spawn(session(ctx.self_ref(), screen_name, reply_to.clone()), &encoded_name);
        reply_to.tell(SessionEvent::SessionGranted { handle: session_ref.clone() });
        let mut next_sessions = sessions.clone();
        next_sessions.push(session_ref);
        chat_room(next_sessions)
      },
      | RoomCommand::PublishSessionMessage(payload) => {
        let notification =
          SessionCommand::NotifyClient(NotifyPayload { screen_name: payload.screen_name, message: payload.message });
        for session_ref in &sessions {
          session_ref.tell(notification.clone());
        }
        Behaviors::same()
      },
    })
  }

  fn session(
    room: ActorRef<RoomCommand>,
    screen_name: String,
    client: ActorRef<SessionEvent>,
  ) -> Behavior<SessionCommand> {
    Behaviors::receive_message(move |command| match command {
      | SessionCommand::PostMessage { message } => {
        room.tell(RoomCommand::PublishSessionMessage(PublishPayload { screen_name: screen_name.clone(), message }));
        Behaviors::same()
      },
      | SessionCommand::NotifyClient(payload) => {
        client.tell(SessionEvent::MessagePosted { screen_name: payload.screen_name, message: payload.message });
        Behaviors::same()
      },
    })
  }

  fn encode_actor_name(screen_name: &str) -> String {
    let mut encoded = String::with_capacity(screen_name.len());
    for byte in screen_name.as_bytes() {
      match byte {
        | b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'*' => encoded.push(*byte as char),
        | b' ' => encoded.push('+'),
        | other => {
          let _written = write!(&mut encoded, "%{other:02X}");
        },
      }
    }
    encoded
  }
}

use chat_room::{RoomCommand, SessionCommand, SessionEvent};

fn record_line(log: &Arc<Mutex<Vec<String>>>, line: String) {
  if let Ok(mut lines) = log.lock() {
    lines.push(line);
  }
}

fn gabbler(log: Arc<Mutex<Vec<String>>>) -> Behavior<SessionEvent> {
  Behaviors::receive_message(move |event| match event {
    | SessionEvent::SessionDenied { reason } => {
      record_line(&log, format!("cannot start chat room session: {reason}"));
      Behaviors::stopped()
    },
    | SessionEvent::SessionGranted { handle } => {
      handle.tell(SessionCommand::PostMessage { message: String::from("Hello World!") });
      Behaviors::same()
    },
    | SessionEvent::MessagePosted { screen_name, message } => {
      record_line(&log, format!("message has been posted by '{screen_name}': {message}"));
      Behaviors::stopped()
    },
  })
}

#[test]
fn gabbler_posts_on_grant_and_stops_after_message_posted() {
  let log = Arc::new(Mutex::new(Vec::new()));
  let mut kit = BehaviorTestKit::new(gabbler(Arc::clone(&log)));
  let session_inbox = TestInbox::<SessionCommand>::new();

  kit.run(SessionEvent::SessionGranted { handle: session_inbox.actor_ref().clone() });
  assert_eq!(session_inbox.receive_all(), vec![SessionCommand::PostMessage { message: String::from("Hello World!") }]);
  assert!(kit.is_alive());

  kit.run(SessionEvent::MessagePosted {
    screen_name: String::from("ol' Gabbler"),
    message: String::from("Hello World!"),
  });
  assert!(!kit.is_alive());
  assert_eq!(log.lock().expect("log lock").as_slice(), &["message has been posted by 'ol' Gabbler': Hello World!"]);
}

#[test]
fn gabbler_stops_when_session_is_denied() {
  let log = Arc::new(Mutex::new(Vec::new()));
  let mut kit = BehaviorTestKit::new(gabbler(Arc::clone(&log)));

  kit.run(SessionEvent::SessionDenied { reason: String::from("room is full") });
  assert!(!kit.is_alive());
  assert_eq!(log.lock().expect("log lock").as_slice(), &["cannot start chat room session: room is full"]);
}

#[test]
fn chat_room_broadcasts_posted_message_to_all_sessions() {
  let kit = ActorTestKit::new("ChatRoomMiniAppTest");
  let room = kit.spawn(chat_room::behavior());
  let alice = kit.create_test_probe::<SessionEvent>();
  let bob = kit.create_test_probe::<SessionEvent>();

  room.tell(RoomCommand::GetSession { screen_name: String::from("alice"), reply_to: alice.actor_ref().clone() });
  room.tell(RoomCommand::GetSession { screen_name: String::from("bob"), reply_to: bob.actor_ref().clone() });

  let alice_handle = match alice.receive_message() {
    | SessionEvent::SessionGranted { handle } => handle,
    | other => panic!("expected SessionGranted for alice, got {other:?}"),
  };
  assert!(matches!(bob.receive_message(), SessionEvent::SessionGranted { .. }));

  alice_handle.tell(SessionCommand::PostMessage { message: String::from("hello from alice") });

  let expected =
    SessionEvent::MessagePosted { screen_name: String::from("alice"), message: String::from("hello from alice") };
  alice.expect_message(expected.clone());
  bob.expect_message(expected);
}
