#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Break the pure supervision judgments in fraktor-actor-kernel-domain or
SupervisionDecision/Spec.lean one way at a time and check that the proofs no
longer build (#1702).

usage: python3 mutants.py [name ...]   (run from tools/lean/SupervisionDecision;
it enters heavy-queue through ../scripts/build.sh, #1697)
"""
import os
import shutil
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
LEAN = os.path.dirname(HERE)
REPO = os.path.dirname(os.path.dirname(LEAN))
SUPERVISION = os.path.join(REPO, "crates/fraktor-actor-kernel-domain/src/supervision")

FAILURE_KIND = os.path.join(SUPERVISION, "failure_kind.rs")
POLICY_KIND = os.path.join(SUPERVISION, "policy_kind.rs")
DIRECTIVE = os.path.join(SUPERVISION, "supervision_directive.rs")
CAUSE_ORIGIN = os.path.join(SUPERVISION, "escalated_cause_origin.rs")
SELECTION = os.path.join(SUPERVISION, "strategy_selection.rs")
RESUME = os.path.join(SUPERVISION, "resume_action.rs")
INLINE_PANIC = os.path.join(SUPERVISION, "inline_panic_action.rs")
HOOK_PLAN = os.path.join(SUPERVISION, "restart_hook_plan.rs")
SPEC = "Spec"

MUTANTS = {
    # Control: nothing changes, so it must survive.
    "control": (
        FAILURE_KIND,
        "| Self::MessageHandling => SupervisionDirective::Restart,",
        "| Self::MessageHandling => SupervisionDirective::Restart,",
    ),
    # death_pact_supervision.qnt: default decider restarts DeathPact instead of stopping.
    "death-pact-restarts": (
        FAILURE_KIND,
        "| Self::Initialization | Self::Killed | Self::DeathPact | Self::PostRestart => SupervisionDirective::Stop,",
        "| Self::DeathPact => SupervisionDirective::Restart,\n"
        "      | Self::Initialization | Self::Killed | Self::PostRestart => SupervisionDirective::Stop,",
    ),
    # post_restart_supervision.qnt: default decider restarts PostRestart.
    "post-restart-restarts": (
        FAILURE_KIND,
        "| Self::Initialization | Self::Killed | Self::DeathPact | Self::PostRestart => SupervisionDirective::Stop,",
        "| Self::PostRestart => SupervisionDirective::Restart,\n"
        "      | Self::Initialization | Self::Killed | Self::DeathPact => SupervisionDirective::Stop,",
    ),
    # post_restart_supervision.qnt: OneForOne restarts PostRestart instead of stopping.
    "policy-one-for-one-restarts-post-restart": (
        POLICY_KIND,
        "| Self::OneForOne { restart_initialization_failures } => match failure {\n"
        "        | FailureKind::PostRestart => SupervisionDirective::Stop,",
        "| Self::OneForOne { restart_initialization_failures } => match failure {\n"
        "        | FailureKind::PostRestart => SupervisionDirective::Restart,",
    ),
    # escalate_supervision.qnt (#395): Escalate publishes an Error instead of None.
    "escalate-publishes-error": (
        DIRECTIVE,
        "| Self::Escalate => FailureLogAction::None,",
        "| Self::Escalate => FailureLogAction::Error,",
    ),
    # escalate_supervision.qnt: Resume logs Error instead of Warning.
    "resume-logs-error": (
        DIRECTIVE,
        "FailureLogAction::Warning",
        "FailureLogAction::Error",
    ),
    # escalate_supervision.qnt (#398) / failure_cause.qnt: Escalate drops child's cause.
    "escalate-drops-child-cause": (
        CAUSE_ORIGIN,
        "| Some(SupervisionDirective::Escalate) => Self::ChildOriginal,",
        "| Some(SupervisionDirective::Escalate) => Self::DeciderPanic,",
    ),
    # post_restart_supervision.qnt: PostRestart keeps spawn_strategy instead of ignoring it.
    "post-restart-uses-spawn-strategy": (
        SELECTION,
        "| FailureKind::PostRestart => None,",
        "| FailureKind::PostRestart => spawn_strategy,",
    ),
    # pool_routee_supervision.qnt: pool routee falls back to Default instead of Governing.
    "pool-routee-falls-back-to-default": (
        SELECTION,
        "        | Some(_) => {\n"
        "          Self { source: StrategySource::Governing, invoke_decider: false, all_for_one: AllForOneScope::None }\n"
        "        },",
        "        | Some(_) => {\n"
        "          Self { source: StrategySource::Default, invoke_decider: false, all_for_one: AllForOneScope::None }\n"
        "        },",
    ),
    # post_restart_supervision.qnt (ResumesFatalWithoutRestart): fatal Resume only unsuspends.
    "resume-fatal-unsuspends": (
        RESUME,
        "      Self::Recreate",
        "      Self::Unsuspend",
    ),
    # post_restart_supervision.qnt (RestartsWithoutCause): causeless Resume recreates fatal cell.
    "resume-causeless-recreates": (
        RESUME,
        "    } else if is_failed_fatally && has_cause {",
        "    } else if is_failed_fatally {",
    ),
    # post_restart_supervision.qnt: inline panic resumes uncreated child.
    "inline-panic-resumes-uncreated": (
        INLINE_PANIC,
        "      Self::LeaveSuspended",
        "      Self::ResumeWithChildCause",
    ),
    # post_restart_supervision.qnt (ClearsFatalOnSuccess): fatal cleared on successful restart.
    "fatal-cleared-on-success": (
        HOOK_PLAN,
        "      | (true, true) => Self {\n"
        "        run_pre_restart: false,\n"
        "        next_fatal: true,\n"
        "        report_post_restart_failure: false,\n"
        "        wraps_original_cause: false,\n"
        "      },",
        "      | (true, true) => Self {\n"
        "        run_pre_restart: false,\n"
        "        next_fatal: false,\n"
        "        report_post_restart_failure: false,\n"
        "        wraps_original_cause: false,\n"
        "      },",
    ),
    # failure_cause.qnt (DropsOriginal): failed postRestart drops original cause.
    "post-restart-drops-original": (
        HOOK_PLAN,
        "      | (false, false) => {\n"
        "        Self { run_pre_restart: true, next_fatal: true, report_post_restart_failure: true, wraps_original_cause: true }\n"
        "      },",
        "      | (false, false) => {\n"
        "        Self { run_pre_restart: true, next_fatal: true, report_post_restart_failure: true, wraps_original_cause: false }\n"
        "      },",
    ),
    # Spec mutant: defaultDirective restarts DeathPact.
    "spec-death-pact-restarts": (
        SPEC,
        "  | .initialization | .killed | .deathPact | .postRestart => .stop",
        "  | .deathPact => .restart\n  | .initialization | .killed | .postRestart => .stop",
    ),
    # Spec mutant: logAction logs Error for Escalate.
    "spec-escalate-logs": (
        SPEC,
        "  | .escalate => .none",
        "  | .escalate => .error",
    ),
}


def project(work):
    """A copy of tools/lean with only what SupervisionDecision needs."""
    root = os.path.join(work, "lean")
    os.makedirs(root)
    for name in ("lakefile.lean", "lean-toolchain", "lake-manifest.json", "SupervisionDecision.lean",
                 "HeavyQueueGuard.lean"):
        shutil.copy(os.path.join(LEAN, name), root)
    os.makedirs(os.path.join(root, "scripts"))
    shutil.copy(os.path.join(LEAN, "scripts", "build.sh"), os.path.join(root, "scripts"))
    shutil.copytree(HERE, os.path.join(root, "SupervisionDecision"),
                    ignore=shutil.ignore_patterns(".extract", "__pycache__"))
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
    work = tempfile.mkdtemp(prefix=f"mutant-{name}-")
    root = project(work)
    if target == SPEC:
        replace_once(os.path.join(root, "SupervisionDecision", "Spec.lean"), old, new, name)
    else:
        original = replace_once(target, old, new, name)
        try:
            ex = subprocess.run(
                ["bash", os.path.join(HERE, "extract.sh")],
                capture_output=True,
                text=True,
                env=dict(os.environ, OUT=os.path.join(work, "extract")),
            )
        finally:
            open(target, "w", encoding="utf-8").write(original)
        if ex.returncode != 0:
            shutil.rmtree(work, ignore_errors=True)
            return f"EXTRACT-FAILED\n{ex.stdout[-2000:]}"
        shutil.copy(
            os.path.join(work, "extract", "SupervisionDecision.lean"),
            os.path.join(root, "SupervisionDecision", "Generated.lean"),
        )
    env = dict(os.environ, LEAN_NUM_THREADS=os.environ.get("LEAN_NUM_THREADS", "4"))
    b = subprocess.run(["lake", "build", "SupervisionDecision"], cwd=root, env=env, capture_output=True, text=True)
    out = b.stdout + b.stderr
    errors = [l for l in out.splitlines() if l.startswith("error: SupervisionDecision/")]
    shutil.rmtree(work, ignore_errors=True)
    if b.returncode == 0:
        return "SURVIVED"
    proof = [l for l in errors if l.startswith("error: SupervisionDecision/Proofs.lean:") and "failed to open file" not in l]
    if not proof:
        return "BUILD-FAILED (no error in Proofs.lean)\n" + "\n".join(errors[:3] or [out[-500:]])
    if all("heartbeats" in l for l in proof):
        return "TIMEOUT (Proofs.lean ran out of heartbeats; not a proof failure)\n" + proof[0]
    return "KILLED " + next(l for l in proof if "heartbeats" not in l)


if __name__ == "__main__":
    build = os.path.join(LEAN, "scripts", "build.sh")
    if subprocess.run([build, "in-ticket"]).returncode != 0:
        os.execv(build, [build, "run", sys.executable, os.path.abspath(__file__), *sys.argv[1:]])
    failed = False
    for name in sys.argv[1:] or list(MUTANTS):
        res = run(name, *MUTANTS[name])
        print(f"{name}: {res}", flush=True)
        if name == "control":
            if res != "SURVIVED":
                failed = True
        else:
            if not res.startswith("KILLED "):
                failed = True
    sys.exit(1 if failed else 0)
