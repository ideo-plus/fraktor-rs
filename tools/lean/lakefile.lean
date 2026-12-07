import Lake
open Lake DSL

require aeneas from ".aeneas/backends/lean"

package «fraktor_lean_verification» where

lean_lib «CoreTime» {}

@[default_target] lean_lib «ChildSelection» {}

@[default_target] lean_lib «FraktorBits» {}

@[default_target] lean_lib «RoundUp» {}

@[default_target] lean_lib «TokenBucket» {}

@[default_target] lean_lib «RestartHistory» {}

lean_lib «RoundUpModel» {}

lean_exe «round_up_cases» where
  root := `RoundUpModel

-- The judge of syn-check's lock-callback (a) (`tools/syn-check/judge`, #1591).
@[default_target] lean_lib «SynCheck» where
  srcDir := "syn-check"

-- The completion accounting of the ledger (`tools/ledger-domain`, item 2292, #1609).
@[default_target] lean_lib «LedgerDomain» where
  srcDir := "ledger-domain"
