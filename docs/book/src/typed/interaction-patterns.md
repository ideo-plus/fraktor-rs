# Interaction Patterns

> This page is adapted from the Apache Pekko documentation,
> [`docs/src/main/paradox/typed/interaction-patterns.md`](https://github.com/apache/pekko/blob/v2.0.0/docs/src/main/paradox/typed/interaction-patterns.md)
> at the tag `v2.0.0`, and its examples from
> `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala`.
> It has been modified from the original: the examples are rewritten in Rust and the text describes fraktor-rs.
> Licensed under the Apache License, Version 2.0. See `LICENSE-APACHE` and `NOTICE` at the root of the repository.

This prototype has only the two `ask` sections of the Pekko chapter.
The other sections (Fire and Forget, Request-Response, Adapted Response, and the rest) are not written yet.

> **fraktor-rs uses the classic `ask` here.**
> Pekko's typed API has `ActorContext.ask` and `AskPattern.ask`.
> fraktor-rs's typed crate has no `ask` yet,
> so the examples below use the classic [`ActorRef::ask_with_timeout`][ask_with_timeout],
> which returns an [`AskFuture`][AskFuture].
> The messages are therefore untyped: the replying actor answers the sender of the question,
> and the asking side reads the reply with `Message::downcast_ref`.

## Request-Response with ask between two actors

In an interaction where there is a 1:1 mapping between a request and a response,
an actor can `ask` another actor and have the answer delivered back to itself as a message.

Pekko's typed `ActorContext.ask` takes a function that turns the response or the failure into a message of the asking actor's protocol.
fraktor-rs does not have it.
The classic way, which this example uses, is to `ask` and then [`pipe_to`][pipe_to] the asking actor itself:
the reply arrives as an ordinary message,
and a failed ask arrives as a failed [`Status`][Status].

> **Known gap:** when the ask times out, `pipe_to` currently sends nothing,
> where Pekko's `pipeTo` sends `Status.Failure` with the timeout
> ([#1455](https://github.com/ideo-plus/fraktor-rs/issues/1455)).
> Until it is fixed, the `"Request failed"` branch of the example runs only for asks that fail in other ways.

**Example:**

```rust,ignore
{{#include ../../../../crates/fraktor-actor/tests/docs_interaction_patterns_test.rs:actor_ask}}
```

The reply is handled in `receive` of the asking actor, so it can safely use the actor's state.

**Useful when:**

* Single response queries
* An actor needs to know that the message was processed before continuing
* To allow an actor to resend if a timely response is not produced
* To keep track of outstanding requests and not overwhelm a recipient with messages ("backpressure")

**Problems:**

* There can only be a single response to one `ask`
* When `ask` times out, the receiving actor does not know and may still process it to completion, or even start processing it after the fact
* Finding a good value for the timeout, especially when `ask` triggers chained `ask`s in the receiving actor. You want a short timeout to be responsive and answer back to the requester, but at the same time you do not want to have many false positives
* Unlike Pekko's `ActorContext.ask`, `pipe_to` cannot attach request context (a request id, what query the response was for) to the reply. The reply has to carry it

<a id="outside-ask"></a>

## Request-Response with ask from outside an Actor

Sometimes you need to interact with actors from outside the actor system.
This can be done with fire-and-forget, or with `ask`,
which returns an [`AskFuture`][AskFuture].
[`try_await_result`][try_await_result] waits for it and returns either the reply
or an [`AskError`][AskError]:
`AskError::AskTimedOut` if there was no response within the timeout of the ask,
which plays the part of Pekko's `TimeoutException`.

**Example:**

```rust,ignore
{{#include ../../../../crates/fraktor-actor/tests/docs_interaction_patterns_test.rs:standalone_ask_protocol}}
```

```rust,ignore
{{#include ../../../../crates/fraktor-actor/tests/docs_interaction_patterns_test.rs:standalone_ask}}
```

Note that validation errors are also explicit in the message protocol.
The `GiveMeCookies` request can reply with `Cookies` or `InvalidRequest`.
The requester has to decide how to handle an `InvalidRequest` reply.
Sometimes it should be treated as a failure, and for that the reply can be mapped on the requester side
to the `Err` of a `Result`:

```rust,ignore
{{#include ../../../../crates/fraktor-actor/tests/docs_interaction_patterns_test.rs:standalone_ask_fail_future}}
```

**Useful when:**

* Querying an actor from outside of the actor system

**Problems:**

* `try_await_result` blocks the calling thread until the reply arrives or the wait limit passes
* There can only be a single response to one `ask`
* When `ask` times out, the receiving actor does not know and may still process it to completion, or even start processing it after the fact

[ask_with_timeout]: ../api/fraktor_actor_kernel/kernel/actor_ref/struct.ActorRef.html#method.ask_with_timeout
[AskFuture]: ../api/fraktor_actor_kernel/kernel/pattern/struct.AskFuture.html
[pipe_to]: ../api/fraktor_actor_kernel/kernel/pattern/struct.AskFuture.html#method.pipe_to
[try_await_result]: ../api/fraktor_actor_kernel/kernel/pattern/struct.AskFuture.html#method.try_await_result
[AskError]: ../api/fraktor_actor_kernel/kernel/pattern/enum.AskError.html
[Status]: ../api/fraktor_actor_kernel/kernel/actor/struct.Status.html
