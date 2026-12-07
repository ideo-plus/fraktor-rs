/-
Rule gaps the ledger tools still have, each shown by a concrete node (#1610,
#1611). These are theorems about the tools as they are, not properties they should have.
-/
import HeavyQueueGuard
import LedgerDomain.CountSpec
open Aeneas Aeneas.Std Result

namespace ledger_domain
open domain

/-- A green node with no `cases.not_built` field: ported 3, passing 0, total 3. -/
def greenWithoutNotBuilt : node_facts.NodeFacts :=
  ⟨status.Status.Green, none,
    some ⟨count.Count.Value 3#i64, count.Count.Value 3#i64, count.Count.Value 0#i64,
      record_list.RecordList.Missing, record_list.RecordList.Missing, false⟩, 0#u32, false, 0#u32⟩

/-- Gap 1 (#1610). `rollup.is_done`, the only check `rollup.py --goal` and
`goal_complete_gate.py` run, counts a green node as done without reading its
counts unless it lists not_built cases. `_check_counts` rejects the same node. -/
theorem rollup_done_but_counts_reject :
    rollup_problems.is_done greenWithoutNotBuilt ⦃ b => b = true ⦄
    ∧ count_problems.CountProblems.of greenWithoutNotBuilt (some 3#i64) false
      ⦃ p => p.green_passing_differs = true ⦄ := by
  refine ⟨?_, ?_⟩
  · unfold rollup_problems.is_done rollup_problems.RollupProblems.of
      rollup_problems.RollupProblems.of_mixed greenWithoutNotBuilt
    step with counts_as_done_spec as ⟨b0, hb0⟩
    simp only [hb0.mpr (by simp), ↓reduceIte, clean_eq]
    step*
    simp [*, RollupClean] at *
  unfold count_problems.CountProblems.of greenWithoutNotBuilt
  simp only
  step with green_problems_flags as ⟨g, hg⟩
  step*
  all_goals (try split)
  all_goals step*
  all_goals (try split)
  all_goals step*
  all_goals simpa [intCounts] using (hg 3#i64 3#i64 0#i64 rfl).1

/-- A mixed green node with one excluded record that has a human approval but
no reason (`{name: a, approved_by: .., approved_at: ..}`). -/
def excludedWithoutReason : node_facts.NodeFacts :=
  ⟨status.Status.Green, none,
    some ⟨count.Count.Value 1#i64, count.Count.Value 0#i64, count.Count.Value 0#i64,
      record_list.RecordList.List ⟨1#u32, 0#u32, 1#u32, false⟩,
      record_list.RecordList.List ⟨0#u32, 0#u32, 0#u32, false⟩, false⟩, 0#u32, false, 0#u32⟩

/-- Gap 3 (#1611). `rollup.py` asks an excluded record only for an approval, while
`ledger_case_fields._approved_names` also asks for a reason. The goal gate
accepts an excluded case without a reason that the ledger check rejects. -/
theorem excluded_without_reason :
    rollup_problems.is_done excludedWithoutReason ⦃ b => b = true ⦄
    ∧ count_problems.CountProblems.of excludedWithoutReason (some 0#i64) false
      ⦃ p => p.excluded_unapproved = true ⦄ := by
  refine ⟨?_, ?_⟩
  · unfold rollup_problems.is_done rollup_problems.RollupProblems.of
      rollup_problems.RollupProblems.of_mixed excludedWithoutReason
    step with counts_as_done_spec as ⟨b0, hb0⟩
    simp only [hb0.mpr (by simp), ↓reduceIte, clean_eq]
    step*
    simp [*, RollupClean, intCounts, listed] at *
  · unfold count_problems.CountProblems.of excludedWithoutReason
    simp only
    step with green_problems_flags as ⟨g, hg⟩
    step*
    all_goals (try split)
    all_goals step*
    all_goals (try split)
    all_goals step*
    all_goals simpa [intCounts, approvedOpt] using (hg 1#i64 0#i64 0#i64 rfl).2

end ledger_domain
