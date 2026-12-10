// #1810: aab6865a02f843981c051c18c12d0009ab303fd4
// crates/fraktor-actor-kernel/src/kernel/event/event_stream_bus.rs:177
fn publish_through(recipients: Vec<ActorRef>, message: Message) {
  for recipient in recipients {
    recipient.tell(message.clone(), recipient.clone());
  }
}

// #1844: 115fd32e042da24112c5b80358d54c682a464cfa
// crates/fraktor-actor-kernel/src/kernel/event/event_stream.rs:425
fn start_default_loggers(&self, loggers: &[ActorRef]) {
  for logger in loggers {
    logger.tell(InitializeLogger::new(self.bus.clone()), logger.clone());
  }
}

// #1927: e0d2a6d053e223b0210a50fc91178ba3bb023c8a
// crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs:7058
fn flush_deferred_replies(cell: &mut ActorCell) {
  let ready = cell.take_deferred_replies();
  for DeferredReply { reply_to, message } in ready {
    let sender = reply_to.clone();
    reply_to.send_message(message, sender);
  }
}

fn by_reference(target: &ActorRef) {
  target.tell("ping", target);
}
