# SPDX-License-Identifier: Apache-2.0
"""Break MailboxRouting (crate fraktor-actor-kernel-domain::mailbox) or Spec.lean
one way at a time and check that the proofs no longer build (#1706).

usage: python3 mutants.py [name ...]   (run from tools/lean/MailboxRouting; it enters
heavy-queue through ../scripts/build.sh, #1697)

A code mutant edits the Rust source in the working tree, translates it with extract.sh,
and puts the source back before anything else runs, also when the translation fails.
A Spec mutant edits the copy of Spec.lean only. Each mutant is then built with lake in
a scratch copy of the tools/lean project that reuses the Aeneas release and built
packages.
"""
import os
import shutil
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
LEAN = os.path.dirname(HERE)
REPO = os.path.dirname(os.path.dirname(LEAN))
MAILBOX = os.path.join(REPO, "crates/fraktor-actor-kernel-domain/src/mailbox")
STATUS = os.path.join(MAILBOX, "mailbox_status_word.rs")
CLOSED_ROUTE = os.path.join(MAILBOX, "closed_system_route.rs")
OFFER_ROUTE = os.path.join(MAILBOX, "normal_offer_route.rs")
SPEC = "Spec"

MUTANTS = {
    # The control: nothing changes, so it must survive.
    "control": (
        CLOSED_ROUTE,
        "Self::ReplyDeathWatchNotification { existence_confirmed: false, address_terminated: false }",
        "Self::ReplyDeathWatchNotification { existence_confirmed: false, address_terminated: false }",
    ),
    # Closed Watch drops instead of replying (DropClosedSend).
    "watch-drops": (
        CLOSED_ROUTE,
        "Self::ReplyDeathWatchNotification { existence_confirmed: false, address_terminated: false }",
        "Self::Drop",
    ),
    # Closed Watch reports existence_confirmed = true.
    "watch-existence-confirmed": (
        CLOSED_ROUTE,
        "existence_confirmed: false, address_terminated: false",
        "existence_confirmed: true, address_terminated: false",
    ),
    # Resent Terminate drops instead of SuppressedDeadLetter (DropResentStop).
    "terminate-drops": (
        CLOSED_ROUTE,
        "| ClosedSystemMessageKind::Terminate => Self::PublishSuppressedDeadLetter,",
        "| ClosedSystemMessageKind::Terminate => Self::Drop,",
    ),
    # Resent Terminate publishes plain DeadLetter instead of SuppressedDeadLetter.
    "terminate-plain-dead-letter": (
        CLOSED_ROUTE,
        "| ClosedSystemMessageKind::Terminate => Self::PublishSuppressedDeadLetter,",
        "| ClosedSystemMessageKind::Terminate => Self::PublishDeadLetter,",
    ),
    # Overflow publishes off-sender instead of inline on sender thread.
    "overflow-deferred": (
        OFFER_ROUTE,
        "Self::DeadLetterOverflow { on_sender: true }",
        "Self::DeadLetterOverflow { on_sender: false }",
    ),
    # Stopped/closed offer defers instead of publishing on sender thread (DeferStopped).
    "closed-deferred": (
        OFFER_ROUTE,
        "Self::DeadLetterClosed { on_sender: true }",
        "Self::DeadLetterClosed { on_sender: false }",
    ),
    # Bounded queue accepts when queued == capacity.
    "bounded-inclusive": (
        OFFER_ROUTE,
        "Self::decide(status, queued < capacity)",
        "Self::decide(status, queued <= capacity)",
    ),
    # become_closed fails to set CLOSED bit.
    "become-closed-noop": (
        STATUS,
        "let next = Self(self.0 | Self::CLOSED);",
        "let next = Self(self.0);",
    ),
    # Closed mailbox claims it can still be scheduled.
    "closed-can-schedule": (
        STATUS,
        "if self.is_closed() {\n      false\n",
        "if self.is_closed() {\n      true\n",
    ),
    # Spec mutant: watchClosed drops instead of replying.
    "spec-watch-drops": (
        SPEC,
        "if involvesDeadLetters then .drop else .replyDwn false false",
        "if involvesDeadLetters then .drop else .drop",
    ),
    # Spec mutant: overflow marks onSender = false.
    "spec-overflow-deferred": (
        SPEC,
        "else .deadLetterOverflow true",
        "else .deadLetterOverflow false",
    ),
}


def project(work):
    """A copy of tools/lean with only what MailboxRouting needs."""
    root = os.path.join(work, "lean")
    os.makedirs(root)
    for name in (
        "lakefile.lean",
        "lean-toolchain",
        "lake-manifest.json",
        "MailboxRouting.lean",
        "HeavyQueueGuard.lean",
    ):
        shutil.copy(os.path.join(LEAN, name), root)
    os.makedirs(os.path.join(root, "scripts"))
    shutil.copy(os.path.join(LEAN, "scripts", "build.sh"), os.path.join(root, "scripts"))
    shutil.copytree(
        HERE,
        os.path.join(root, "MailboxRouting"),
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
    with open(path, encoding="utf-8") as fh:
        text = fh.read()
    assert text.count(old) == 1, f"{name}: pattern not found once in {path}"
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(text.replace(old, new))
    return text


def run(name, target, old, new):
    work = tempfile.mkdtemp(prefix=f"mutant-{name}-")
    root = project(work)
    if target == SPEC:
        replace_once(os.path.join(root, "MailboxRouting", "Spec.lean"), old, new, name)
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
            with open(target, "w", encoding="utf-8") as fh:
                fh.write(original)
        if ex.returncode != 0:
            shutil.rmtree(work, ignore_errors=True)
            return f"EXTRACT-FAILED\n{ex.stdout[-2000:]}"
        shutil.copy(
            os.path.join(work, "extract", "MailboxRouting.lean"),
            os.path.join(root, "MailboxRouting", "Generated.lean"),
        )
    env = dict(os.environ, LEAN_NUM_THREADS=os.environ.get("LEAN_NUM_THREADS", "4"))
    b = subprocess.run(
        ["lake", "build", "MailboxRouting"],
        cwd=root,
        env=env,
        capture_output=True,
        text=True,
    )
    out = b.stdout + b.stderr
    errors = [l for l in out.splitlines() if l.startswith("error: MailboxRouting/")]
    shutil.rmtree(work, ignore_errors=True)
    if b.returncode == 0:
        return "SURVIVED"
    proof = [
        l
        for l in errors
        if l.startswith("error: MailboxRouting/Proofs.lean:") and "failed to open file" not in l
    ]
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
        if name == "control" and res != "SURVIVED":
            failed = True
        elif name != "control" and not res.startswith("KILLED"):
            failed = True
    sys.exit(1 if failed else 0)
