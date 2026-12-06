import Lake
open Lake DSL

require aeneas from ".aeneas/backends/lean"

package «fraktor_lean_verification» where

lean_lib «CoreTime» {}

@[default_target] lean_lib «ChildSelection» {}

@[default_target] lean_lib «FraktorBits» {}

@[default_target] lean_lib «RoundUp» {}

@[default_target] lean_lib «TokenBucket» {}

lean_lib «RoundUpModel» {}

lean_exe «round_up_cases» where
  root := `RoundUpModel
