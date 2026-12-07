module

/-! Stops Lean outside a heavy-queue ticket (#1697).

Every hand-written file imports this module (`public meta import` in a `module` file, `import`
otherwise; `scripts/check_guard_imports.py` checks it), so its initializer runs whenever `lean`
loads one of them: under `lake build`, and under a direct `lake env lean <file>`. Lean may run
when one of these holds:
- `HEAVY_QUEUE_HELD` names a ticket that heavy-queue is running (the ticket and its `.started`
  marker exist; heavy-queue removes both when the command ends),
- `FRAKTOR_LEAN_SINGLE_FILE` names the lock that a running `scripts/build.sh single-file` holds
  after it checked the load,
- `GITHUB_ACTIONS` is `true` (the runners have no heavy-queue).

`lakefile.lean` checks the same ticket before `lake build` starts any job. -/

private def heavyQueueMessage : String :=
  "heavy-queue の札の外で Lean を流そうとしました（#1697）。tools/lean/scripts/build.sh lake build …、" ++
  "ファイル1つの検査は tools/lean/scripts/build.sh single-file <ファイル> で流してください。"

/-- The lock file of `scripts/build.sh single-file`, while a run holds its flock. The file stays
after the run, so its presence is not enough: a shared lock taken here fails only while the run
holds the exclusive one. -/
private def singleFileLock : IO Bool := do
  let some lock := ← IO.getEnv "FRAKTOR_LEAN_SINGLE_FILE" | return false
  if !lock.endsWith "single-file.lock" then return false
  try
    let handle ← IO.FS.Handle.mk lock .readWrite
    if ← handle.tryLock (exclusive := false) then
      handle.unlock
      return false
    return true
  catch _ => return false

initialize heavyQueueGuard : Unit ← do
  if (← IO.getEnv "GITHUB_ACTIONS") == some "true" then return
  if let some ticket := ← IO.getEnv "HEAVY_QUEUE_HELD" then
    if (← System.FilePath.pathExists ticket) && (← System.FilePath.pathExists (ticket ++ ".started")) then
      return
  if ← singleFileLock then return
  throw (IO.userError heavyQueueMessage)
