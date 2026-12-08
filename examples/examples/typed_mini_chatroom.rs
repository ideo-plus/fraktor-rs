// SPDX-License-Identifier: Apache-2.0

//! Typed chat room mini-application (`ChatRoom`, `Session`, `Gabbler`, `Main`).
//!
//! Teaches:
//! - Separating public protocol commands from internal actor commands
//! - Spawning per-session child actors and broadcasting posted messages
//! - Watching a child actor and shutting down the system on `Signal::Terminated`
//! - Verifying behaviors with `BehaviorTestKit` and `ActorTestKit` / `TestProbe`
//!
//! Origin:
//! Pekko v2.0.0 `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/IntroSpec.scala`
//! (`#chatroom-protocol`, `#chatroom-behavior`, `#chatroom-gabbler`, `#chatroom-main`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example typed_mini_chatroom`

use std::{
  io::{self, Write},
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{logging::LogLevel, setup::ActorSystemSetup, LoggingSettings};
use fraktor_actor_typed::{
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors, Signal},
};
use fraktor_examples::run_example;

mod chat_room {
  use std::fmt::Write as _;

  use fraktor_actor_typed::{
    actor_ref::ActorRef,
    behavior::{Behavior, Behaviors},
  };

  /// Commands accepted by the chat room actor.
  #[derive(Debug)]
  pub(super) enum RoomCommand {
    /// Requests a new session handle for `screen_name`.
    GetSession { screen_name: String, reply_to: ActorRef<SessionEvent> },
    /// Internal broadcast command sent only by session child actors.
    PublishSessionMessage(PublishPayload),
  }

  /// Private payload preventing external callers from constructing `PublishSessionMessage`.
  #[derive(Debug)]
  pub(super) struct PublishPayload {
    screen_name: String,
    message: String,
  }

  /// Events sent from the chat room and session actors to a client.
  #[derive(Clone, Debug, PartialEq)]
  pub(super) enum SessionEvent {
    /// Grants a session handle the client can use to post messages.
    SessionGranted { handle: ActorRef<SessionCommand> },
    /// Reports that the chat room denied the session request.
    SessionDenied { reason: String },
    /// Delivers a message published by `screen_name`.
    MessagePosted { screen_name: String, message: String },
  }

  /// Commands accepted by a per-client session child actor.
  #[derive(Clone, Debug, PartialEq)]
  pub(super) enum SessionCommand {
    /// Posts a chat message through this session.
    PostMessage { message: String },
    /// Internal notification sent only by the chat room actor.
    NotifyClient(NotifyPayload),
  }

  /// Private payload preventing external callers from constructing `NotifyClient`.
  #[derive(Clone, Debug, PartialEq)]
  pub(super) struct NotifyPayload {
    screen_name: String,
    message: String,
  }

  /// Starts an empty chat room behavior.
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

fn main_behavior(log: Arc<Mutex<Vec<String>>>) -> Behavior<()> {
  Behaviors::setup(move |ctx| {
    let room = ctx.spawn(chat_room::behavior(), "chatroom");
    let gabbler_ref = ctx.spawn(gabbler(Arc::clone(&log)), "gabbler");
    ctx.watch(&gabbler_ref);
    room.tell(RoomCommand::GetSession { screen_name: String::from("ol' Gabbler"), reply_to: gabbler_ref });

    Behaviors::receive_signal(|_, signal| match signal {
      | Signal::Terminated(_) => Behaviors::stopped(),
      | _ => Behaviors::unhandled(),
    })
  })
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let log = Arc::new(Mutex::new(Vec::new()));
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let system =
    ActorSystem::with_setup(main_behavior(Arc::clone(&log)), "ChatRoomDemo", Arc::new(ChannelBoundary::new()), setup);
  system.classic().downgrade().run_until_idle();
  system
    .when_terminated()
    .await_result(Duration::from_secs(5))
    .map_err(|err| io::Error::other(format!("chat room system termination failed: {err:?}")))?;

  let lines = log.lock().map_err(|_| io::Error::other("chat room log lock poisoned"))?;
  for line in lines.iter() {
    writeln!(out, "{line}")?;
  }
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
