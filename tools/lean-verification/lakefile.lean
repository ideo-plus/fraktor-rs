import Lake
open Lake DSL

require aeneas from ".aeneas/backends/lean"

package «fraktor_lean_verification» where

@[default_target] lean_lib «FraktorBits» {}

@[default_target] lean_lib «RoundUp» {}

lean_lib «RoundUpModel» {}

lean_exe «round_up_cases» where
  root := `RoundUpModel
