import HeavyQueueGuard
/-
Specification of fallback executor and throughput precedence for config-only
dispatchers and deployment `pool-dispatcher` sections (#2025), matching
Pekko v2.0.0 `Dispatchers.config` (`appConfig.withFallback(defaultDispatcherConfig)`).
-/

namespace FallbackExecutor.Spec

/-- The six outcomes of `FallbackExecutorChoice::decide`. -/
inductive ExecutorChoice where
  | existingPool
  | pinned
  | ownConfigOnPoolFactory
  | ownConfigOnDefaultFactory
  | defaultFactory
  | manual
  deriving DecidableEq, Repr

/-- The five outcomes of `FallbackThroughputChoice::decide`. -/
inductive ThroughputChoice where
  | existingPool
  | pinnedMax
  | ownThroughput
  | defaultThroughput
  | manualDefault
  deriving DecidableEq, Repr

/-- Reference decision for selecting a configured dispatcher's executor source. -/
def decideExecutor
    (hasExistingPool hasPinned inheritsDefault hasDefaultFallback hasOwnExecutor hasPoolFactory : Bool) :
    ExecutorChoice :=
  if hasExistingPool then .existingPool
  else if hasPinned then .pinned
  else if inheritsDefault && hasDefaultFallback then
    if hasOwnExecutor then
      if hasPoolFactory then .ownConfigOnPoolFactory
      else .ownConfigOnDefaultFactory
    else .defaultFactory
  else .manual

/-- Reference decision for selecting a configured dispatcher's throughput source. -/
def decideThroughput
    (hasExistingPool hasPinned inheritsDefault hasDefaultFallback hasOwnThroughput : Bool) :
    ThroughputChoice :=
  if hasExistingPool then .existingPool
  else if hasPinned then .pinnedMax
  else if inheritsDefault then
    if hasOwnThroughput then .ownThroughput
    else if hasDefaultFallback then .defaultThroughput
    else .manualDefault
  else .manualDefault

end FallbackExecutor.Spec
