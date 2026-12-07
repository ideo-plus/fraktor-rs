/-
Concrete nodes for the rule gaps of the ledger tools: the one #1610 closed, and
the one #1611 still leaves open. The second is a theorem about the tools as they
are, not a property they should have.
-/
import HeavyQueueGuard
import LedgerDomain.Done
open Aeneas Aeneas.Std Result

namespace ledger_domain
open domain

/-- A green node with no `cases.not_built` field: ported 3, passing 0, total 3. -/
def greenWithoutNotBuilt : node_facts.NodeFacts :=
  ⟨status.Status.Green, none,
    some ⟨count.Count.Value 3#i64, count.Count.Value 3#i64, count.Count.Value 0#i64,
      record_list.RecordList.Missing, record_list.RecordList.Missing, false⟩, 0#u32, false, 0#u32⟩

/-- #1610, closed. Before the fix `rollup.is_done` counted this node as done without
reading its counts; now `green_done_counts` rules it out because passing differs from ported. -/
theorem green_with_mismatched_counts_is_not_done :
    rollup_problems.is_done greenWithoutNotBuilt ⦃ b => b = false ⦄ := by
  apply WP.spec_mono (green_done_counts greenWithoutNotBuilt _ rfl rfl)
  intro b h
  cases b
  · rfl
  · obtain ⟨_, _, _, hall⟩ := h rfl
    exact absurd (hall 3#i64 3#i64 0#i64 rfl).1 (by decide)

/-- The not_built record of `paddedNotBuilt`: one record, which `rollup.py` rejects for the
white space around its name (`is_case_name`) and `ledger_case_fields._approved_names` accepts
(it strips the name). -/
def paddedRecords : record_tally.RecordTally := ⟨1#u32, 1#u32, 0#u32, false⟩

def paddedCases : case_facts.CaseFacts :=
  ⟨count.Count.Value 1#i64, count.Count.Value 0#i64, count.Count.Value 0#i64,
    record_list.RecordList.Missing, record_list.RecordList.List paddedRecords, false⟩

/-- A green node whose one case is a not_built record named `" a"`. -/
def paddedNotBuilt : node_facts.NodeFacts :=
  ⟨status.Status.Green, none, some paddedCases, 0#u32, false, 0#u32⟩

/-- Gap (#1611). The ledger check approves the padded not_built record, so its count rules
hold (one approved record makes the total), but the goal gate never counts the node as done. -/
theorem padded_not_built_name :
    approvedOpt paddedCases.not_built = some 1#u32
    ∧ rollup_problems.is_done paddedNotBuilt ⦃ b => b = false ⦄ := by
  refine ⟨rfl, ?_⟩
  apply WP.spec_mono (mixed_done paddedNotBuilt paddedCases paddedRecords rfl rfl rfl)
  intro b h
  cases b
  · rfl
  · obtain ⟨⟨_, _, _, _, _, _, _, _, _, _, hi, _⟩, _⟩ := h rfl
    exact absurd hi (by decide)

end ledger_domain
