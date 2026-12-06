import Lake
open Lake DSL

-- `.aeneas` holds the Aeneas release (charon, aeneas and the Lean backend), as in
-- tools/lean-verification and .github/workflows/lean-verify.yml.
require aeneas from ".aeneas/backends/lean"

package «syncheck» where

@[default_target] lean_lib «SynCheck» {}
