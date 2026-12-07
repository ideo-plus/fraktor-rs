-- Prints the axioms of each theorem; check.sh fails on any beyond the standard three.
import HeavyQueueGuard
import LedgerDomain
open ledger_domain
#print axioms not_built_done
#print axioms mixed_done
#print axioms green_done_has_no_ignored_tests
#print axioms green_counts_clean
#print axioms goal_complete_iff
#print axioms rollup_done_but_counts_reject
#print axioms excluded_without_reason
