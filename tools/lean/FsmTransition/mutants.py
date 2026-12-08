"""Break the pure FSM termination/transition judgments (crate fraktor-actor-kernel-domain)
or the translated Spec one way at a time and check that the proofs no longer build (#1705).

usage: python3 mutants.py [name ...]   (run from tools/lean/FsmTransition; it enters
heavy-queue through ../scripts/build.sh, #1697)

A code mutant edits the Rust source in the working tree, translates it with
RestartHistory/extract.sh, and puts the source back before anything else runs, also when
the translation fails. A Spec mutant edits the copy of Spec.lean only. Each mutant is then
built with lake in a scratch copy of the tools/lean project that reuses the Aeneas release
and the built packages.
"""
import os
import shutil
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
LEAN = os.path.dirname(HERE)
REPO = os.path.dirname(os.path.dirname(LEAN))
FSM = os.path.join(REPO, "crates/fraktor-actor-kernel-domain/src/fsm")
TERM_DECISION = os.path.join(FSM, "fsm_termination_decision.rs")
TRANS_DECISION = os.path.join(FSM, "fsm_transition_decision.rs")
MACHINE = os.path.join(FSM, "fsm_machine_state.rs")
EXTRACT = os.path.join(LEAN, "RestartHistory", "extract.sh")
SPEC = "Spec"

MUTANTS = {
    # The control: nothing changes, so it must survive.
    "control": (
        TRANS_DECISION,
        "let reported = is_goto || state_changed;",
        "let reported = is_goto || state_changed;",
    ),
    # fsm_termination.qnt stopExternallyBugIgnoresGuard: terminate ignores an already recorded reason.
    "terminate-ignores-guard": (
        TERM_DECISION,
        "if stop_reason_recorded {",
        "if false && stop_reason_recorded {",
    ),
    # fsm_termination.qnt stopWithDataBugOldData: handler sees stale data instead of installed stopping data.
    "terminate-old-data": (
        MACHINE,
        "self.last_handler_data = self.data;",
        "self.last_handler_data = 0;",
    ),
    # fsm_termination.qnt bumpBugKeepsReason: transition leaves stop_reason recorded.
    "stay-keeps-reason": (
        TRANS_DECISION,
        "clears_stop_reason: true,",
        "clears_stop_reason: false,",
    ),
    # fsm_transition.qnt stayBugNotifies: stay notifies listeners as well.
    "stay-notifies": (
        TRANS_DECISION,
        "let reported = is_goto || state_changed;",
        "let reported = true;",
    ),
    # fsm_transition.qnt gotoSameStateBugOmitsNotice (#1856): goto(currentState) skips notifying listeners.
    "goto-same-state-omits-notice": (
        TRANS_DECISION,
        "let reported = is_goto || state_changed;",
        "let reported = state_changed;",
    ),
    # fsm_transition.qnt tickBugLeaksNextData (#1546): transition leaks next_state_data.
    "leaks-next-state-data": (
        TRANS_DECISION,
        "clears_next_state_data: true",
        "clears_next_state_data: false",
    ),
    # fsm_termination.qnt gotoMissing: transition accepts an unregistered target state.
    "missing-target-moves": (
        TRANS_DECISION,
        "if !has_current || !target_exists {",
        "if !has_current {",
    ),
    # Spec mutant: stay reports transitions.
    "spec-stay-notifies": (
        SPEC,
        "reported := isGoto || stateChanged",
        "reported := true",
    ),
    # Spec mutant: terminate ignores stopReasonRecorded guard.
    "spec-terminate-ignores-guard": (
        SPEC,
        "if stopReasonRecorded then",
        "if false && stopReasonRecorded then",
    ),
}


def project(work):
    """A copy of tools/lean with only what FsmTransition needs."""
    root = os.path.join(work, "lean")
    os.makedirs(root)
    for name in (
        "lakefile.lean",
        "lean-toolchain",
        "lake-manifest.json",
        "CoreTime.lean",
        "RestartHistory.lean",
        "FsmTransition.lean",
        "HeavyQueueGuard.lean",
    ):
        shutil.copy(os.path.join(LEAN, name), root)
    os.makedirs(os.path.join(root, "scripts"))
    shutil.copy(os.path.join(LEAN, "scripts", "build.sh"), os.path.join(root, "scripts"))
    shutil.copytree(
        os.path.join(LEAN, "RestartHistory"),
        os.path.join(root, "RestartHistory"),
        ignore=shutil.ignore_patterns(".extract", "__pycache__"),
    )
    shutil.copytree(
        HERE,
        os.path.join(root, "FsmTransition"),
        ignore=shutil.ignore_patterns(".extract", "__pycache__"),
    )
    packages = os.path.realpath(os.path.join(LEAN, ".lake", "packages"))
    if not os.path.isdir(os.path.join(packages, "mathlib", ".lake", "build")):
        sys.exit(f"no built Mathlib under {packages}; link .lake/packages first (syn-check/README.md)")
    os.makedirs(os.path.join(root, ".lake"))
    os.symlink(packages, os.path.join(root, ".lake", "packages"))
    os.symlink(os.path.realpath(os.path.join(LEAN, ".aeneas")), os.path.join(root, ".aeneas"))
    return root


def replace_once(path, old, new, name):
    text = open(path, encoding="utf-8").read()
    assert text.count(old) == 1, f"{name}: pattern not found once in {path}"
    open(path, "w", encoding="utf-8").write(text.replace(old, new))
    return text


def run(name, target, old, new):
    work = tempfile.mkdtemp(prefix=f"fsm-mutant-{name}-")
    root = project(work)
    if target == SPEC:
        replace_once(os.path.join(root, "FsmTransition", "Spec.lean"), old, new, name)
    else:
        original = replace_once(target, old, new, name)
        try:
            ex = subprocess.run(
                ["bash", EXTRACT],
                capture_output=True,
                text=True,
                env=dict(os.environ, OUT=os.path.join(work, "extract")),
            )
        finally:
            open(target, "w", encoding="utf-8").write(original)
        if ex.returncode != 0:
            return f"EXTRACT-FAILED\n{ex.stdout[-2000:]}"
        for f in ("Types.lean", "Funs.lean"):
            shutil.copy(os.path.join(work, "extract", f), os.path.join(root, "RestartHistory", f))
    env = dict(os.environ, LEAN_NUM_THREADS=os.environ.get("LEAN_NUM_THREADS", "4"))
    b = subprocess.run(["lake", "build", "FsmTransition"], cwd=root, env=env, capture_output=True, text=True)
    out = b.stdout + b.stderr
    errors = [l for l in out.splitlines() if l.startswith("error: FsmTransition/")]
    shutil.rmtree(work, ignore_errors=True)
    if b.returncode == 0:
        return "SURVIVED"
    proof = [l for l in errors if l.startswith("error: FsmTransition/Proofs.lean:") and "failed to open file" not in l]
    if not proof:
        return "BUILD-FAILED (no error in Proofs.lean)\n" + "\n".join(errors[:3] or [out[-500:]])
    if all("heartbeats" in l for l in proof):
        return "TIMEOUT (Proofs.lean ran out of heartbeats; not a proof failure)\n" + proof[0]
    return "KILLED " + next(l for l in proof if "heartbeats" not in l)


if __name__ == "__main__":
    build = os.path.join(LEAN, "scripts", "build.sh")
    if subprocess.run([build, "in-ticket"]).returncode != 0:
        os.execv(build, [build, "run", sys.executable, os.path.abspath(__file__), *sys.argv[1:]])
    for name in sys.argv[1:] or list(MUTANTS):
        print(f"{name}: {run(name, *MUTANTS[name])}", flush=True)
