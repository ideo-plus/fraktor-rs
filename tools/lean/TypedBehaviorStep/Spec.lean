import HeavyQueueGuard
import TypedBehaviorStep.Generated
/-
Specification of how a typed actor moves on to the behavior an input returned
(`crates/fraktor-actor-typed-domain/src/behavior/`, Issue #2321), from Pekko v2.0.0:
- `ActorAdapter.next` (`actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:168-184`):
  `UnhandledBehavior` reports the input unhandled, `FailedBehavior` fails the actor,
  `StoppedBehavior` stops it, and any other behavior goes through `Behavior.canonicalize`.
- `Behavior.canonicalize` (`actor-typed/src/main/scala/org/apache/pekko/actor/typed/Behavior.scala:194-202`):
  `SameBehavior` and `UnhandledBehavior` return `current`, `DeferredBehavior` is built and
  canonicalized again, and any other behavior is returned as it is.
-/

namespace TypedBehaviorStep.Spec

open fraktor_actor_typed_domain
open behavior.behavior_tag behavior.canonical_step behavior.next_behavior_step

/-- One match of `Behavior.canonicalize`. -/
def canonicalStep : BehaviorTag → CanonicalStep
  | .Same | .Unhandled => .ReturnCurrent
  | .Deferred => .Expand
  | _ => .ReturnSelf

/-- `ActorAdapter.next`, with the `canonicalize` of its default case folded in. -/
def nextStep (tag : BehaviorTag) : NextBehaviorStep :=
  match tag with
  | .Unhandled => .Unhandled
  | .Failed => .Fail
  | .Stopped => .Stop
  | _ =>
    match canonicalStep tag with
    | .ReturnCurrent => .KeepCurrent
    | .Expand => .Resolve
    | .ReturnSelf => .Replace

/-- The behavior an actor runs after a step: whether it is still the current one. -/
def keepsCurrent : NextBehaviorStep → Bool
  | .KeepCurrent | .Unhandled => true
  | _ => false

end TypedBehaviorStep.Spec
