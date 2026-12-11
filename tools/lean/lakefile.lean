import Lake
open Lake DSL

require aeneas from ".aeneas/backends/lean"

package «fraktor_lean_verification» where
  -- Built before anything else, so a `lake build` outside heavy-queue stops before any job starts.
  extraDepTargets := #[`heavyQueueGuard]

/-- The check of `HeavyQueueGuard.lean` for `lake build` (#1697): `heavy-queue run --kind lean` or
`heavy-queue run --exclusive` runs this build (`HEAVY_QUEUE_HELD` names its ticket, which says
`"kind": "lean"` or `"exclusive": true` and has its `.started` marker), or it is GitHub Actions. -/
target heavyQueueGuard : Unit := do
  if (← IO.getEnv "GITHUB_ACTIONS") == some "true" then return .pure ()
  if let some ticket := ← IO.getEnv "HEAVY_QUEUE_HELD" then
    if (← System.FilePath.pathExists ticket) && (← System.FilePath.pathExists (ticket ++ ".started")) then
      let text ← IO.FS.readFile ticket
      if ["\"kind\": \"lean\"", "\"exclusive\": true"].any (fun mark => (text.splitOn mark).length > 1) then
        return .pure ()
  error "heavy-queue run --kind lean（か --exclusive）の札の外で lake build を流そうとしました（#1697）。tools/lean/scripts/build.sh lake build … で流してください。"

lean_lib «HeavyQueueGuard» {}

lean_lib «CoreTime» {}

@[default_target] lean_lib «ChildSelection» {}

@[default_target] lean_lib «FraktorBits» {}

@[default_target] lean_lib «RoundUp» {}

@[default_target] lean_lib «TokenBucket» {}

@[default_target] lean_lib «RestartHistory» {}

@[default_target] lean_lib «FsmTransition» {}

@[default_target] lean_lib «PermitAcquire» {}

@[default_target] lean_lib «StartWait» {}

@[default_target] lean_lib «TimerIntercept» {}

@[default_target] lean_lib «TimerFloor» {}

@[default_target] lean_lib «ReceiveTimeout» {}

@[default_target] lean_lib «ResizerBounds» {}

@[default_target] lean_lib «RouterDelivery» {}

@[default_target] lean_lib «OptimalSizeExploringResizer» {}
@[default_target] lean_lib «LoggerInit» {}

@[default_target] lean_lib «UtcTimeOfDay» {}

@[default_target] lean_lib «DispatcherResolution» {}
@[default_target] lean_lib «TerminationSettle» {}

@[default_target] lean_lib «FatalDelivery» {}

@[default_target] lean_lib «CallingThreadLock» {}

@[default_target] lean_lib «PoolDrain» {}

@[default_target] lean_lib «DispatcherLifecycle» {}

@[default_target] lean_lib «HookOutcomeResolution» {}

@[default_target] lean_lib «StreamDomain» {}

@[default_target] lean_lib «StreamStage6» {}

@[default_target] lean_lib «TypedSupervise» {}

@[default_target] lean_lib «TypedLogLevel» {}

@[default_target] lean_lib «BoundedPushWait» where
  roots := #[`BoundedPushWait, `BoundedPushWait.Axioms]

@[default_target] lean_lib «TypedInterceptor» {}

@[default_target] lean_lib «TypedBehaviorStep» {}

@[default_target] lean_lib «StreamStage5» {}

@[default_target] lean_lib «TypedProps» {}

lean_lib «RoundUpModel» {}

lean_exe «round_up_cases» where
  root := `RoundUpModel

-- The judge of syn-check's lock-callback (a) (`tools/syn-check/judge`, #1591).
@[default_target] lean_lib «SynCheck» where
  srcDir := "syn-check"

-- The completion accounting of the ledger (`tools/ledger-domain`, item 2292, #1609).
@[default_target] lean_lib «LedgerDomain» where
  srcDir := "ledger-domain"
