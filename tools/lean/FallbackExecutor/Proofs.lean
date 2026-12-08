import HeavyQueueGuard
/-
Proofs about `FallbackExecutorChoice::decide` and `FallbackThroughputChoice::decide`
(`crates/fraktor-actor-kernel-domain/src/executor/fallback_executor_choice.rs`,
`crates/fraktor-actor-kernel-domain/src/executor/fallback_throughput_choice.rs`, #2025).
-/
import RestartHistory.Funs
import FallbackExecutor.Spec

namespace FallbackExecutor.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain

/-- Abstraction map from Aeneas-extracted `FallbackExecutorChoice` to `Spec.ExecutorChoice`. -/
def absExecutor :
    executor.fallback_executor_choice.FallbackExecutorChoice → FallbackExecutor.Spec.ExecutorChoice
  | .ExistingPool              => .existingPool
  | .Pinned                    => .pinned
  | .OwnConfigOnPoolFactory    => .ownConfigOnPoolFactory
  | .OwnConfigOnDefaultFactory => .ownConfigOnDefaultFactory
  | .DefaultFactory            => .defaultFactory
  | .Manual                    => .manual

/-- Abstraction map from Aeneas-extracted `FallbackThroughputChoice` to `Spec.ThroughputChoice`. -/
def absThroughput :
    executor.fallback_throughput_choice.FallbackThroughputChoice → FallbackExecutor.Spec.ThroughputChoice
  | .ExistingPool      => .existingPool
  | .PinnedMax         => .pinnedMax
  | .OwnThroughput     => .ownThroughput
  | .DefaultThroughput => .defaultThroughput
  | .ManualDefault     => .manualDefault

theorem executor_decide_refines
    (hasExistingPool hasPinned inheritsDefault hasDefaultFallback hasOwnExecutor hasPoolFactory : Bool) :
    ∃ c,
      executor.fallback_executor_choice.FallbackExecutorChoice.decide
        hasExistingPool hasPinned inheritsDefault hasDefaultFallback hasOwnExecutor hasPoolFactory = ok c ∧
      absExecutor c =
        FallbackExecutor.Spec.decideExecutor
          hasExistingPool hasPinned inheritsDefault hasDefaultFallback hasOwnExecutor hasPoolFactory := by
  cases hasExistingPool <;> cases hasPinned <;> cases inheritsDefault <;>
    cases hasDefaultFallback <;> cases hasOwnExecutor <;> cases hasPoolFactory <;>
    exact ⟨_, rfl, rfl⟩

theorem throughput_decide_refines
    (hasExistingPool hasPinned inheritsDefault hasDefaultFallback hasOwnThroughput : Bool) :
    ∃ c,
      executor.fallback_throughput_choice.FallbackThroughputChoice.decide
        hasExistingPool hasPinned inheritsDefault hasDefaultFallback hasOwnThroughput = ok c ∧
      absThroughput c =
        FallbackExecutor.Spec.decideThroughput
          hasExistingPool hasPinned inheritsDefault hasDefaultFallback hasOwnThroughput := by
  cases hasExistingPool <;> cases hasPinned <;> cases inheritsDefault <;>
    cases hasDefaultFallback <;> cases hasOwnThroughput <;>
    exact ⟨_, rfl, rfl⟩

/-- An explicit pool slot always takes precedence over fallback or own config. -/
theorem existing_pool_always_wins
    (hasPinned inheritsDefault hasDefaultFallback hasOwnExecutor hasPoolFactory hasOwnThroughput : Bool) :
    FallbackExecutor.Spec.decideExecutor true hasPinned inheritsDefault hasDefaultFallback hasOwnExecutor hasPoolFactory = .existingPool ∧
    FallbackExecutor.Spec.decideThroughput true hasPinned inheritsDefault hasDefaultFallback hasOwnThroughput = .existingPool := by
  exact ⟨rfl, rfl⟩

/-- When a config-only dispatcher specifies its own executor parameters and inherits default,
it never silently falls back to `defaultFactory`. -/
theorem own_executor_precedes_default
    (hasPoolFactory : Bool) :
    FallbackExecutor.Spec.decideExecutor false false true true true hasPoolFactory ≠ .defaultFactory := by
  cases hasPoolFactory <;> decide

/-- When a config-only dispatcher specifies its own throughput and inherits default,
it always selects `ownThroughput` before `defaultThroughput`. -/
theorem own_throughput_precedes_default
    (hasDefaultFallback : Bool) :
    FallbackExecutor.Spec.decideThroughput false false true hasDefaultFallback true = .ownThroughput := by
  cases hasDefaultFallback <;> rfl

/-- When neither executor nor throughput is overridden on a config-only dispatcher,
it inherits both the default executor factory and default throughput. -/
theorem unset_params_fall_back_to_default
    (hasPoolFactory : Bool) :
    FallbackExecutor.Spec.decideExecutor false false true true false hasPoolFactory = .defaultFactory ∧
    FallbackExecutor.Spec.decideThroughput false false true true false = .defaultThroughput := by
  cases hasPoolFactory <;> exact ⟨rfl, rfl⟩

/-- Non-inheriting dispatchers (`Manual`, `CallingThread`) never inherit a background pool. -/
theorem non_inheriting_never_gets_pool
    (hasDefaultFallback hasOwnExecutor hasPoolFactory hasOwnThroughput : Bool) :
    FallbackExecutor.Spec.decideExecutor false false false hasDefaultFallback hasOwnExecutor hasPoolFactory = .manual ∧
    FallbackExecutor.Spec.decideThroughput false false false hasDefaultFallback hasOwnThroughput = .manualDefault := by
  cases hasDefaultFallback <;> cases hasOwnExecutor <;> cases hasPoolFactory <;> cases hasOwnThroughput <;> exact ⟨rfl, rfl⟩

end FallbackExecutor.Proofs
