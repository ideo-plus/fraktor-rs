import Lake
open Lake DSL

-- The Aeneas library and Mathlib come from the Aeneas pilot's build, so they are not built again.
require aeneas from "/Users/j5ik2o/lean-pilot-20261206/tools/aeneas/backends/lean"

package «syncheck» where
  packagesDir := "/Users/j5ik2o/lean-pilot-20261206/lean/.lake/packages"

@[default_target] lean_lib «SynCheck» {}
