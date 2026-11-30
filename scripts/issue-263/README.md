# #263 Mac acceptance tests

The design candidate `303c0902c66a3861f1b63b63c92958686a6af4bc` has
`99299b3417d8dd6a33f40564fbf763c2767aa2bf` as its only parent and changes only
`docs/design/issue-263-id-allocation.md`. The main reference for this check is
`96210eb484c4bda845202f29b39deab66afccc0b`. The local `main` ref resolved to
`1d3ad97c600d35e367f225813f9bc62a6b17788c` at verification time.

## Native controls

```sh
bash scripts/issue-263/native.sh 96210eb484c4bda845202f29b39deab66afccc0b
bash scripts/issue-263/native.sh
```

The second command defaults to the design candidate. The runner adds test modules
to a temporary archive of the specified revision. It calls the real production
entry points and seeds the three real statics only in the isolated, filtered test
process. Public entry tests run in a separate executable.

Both revisions passed all five tests on `aarch64-apple-darwin` with rustc 1.100.0.
Actor IDs and spawn names returned MAX−1, MAX, then 0. The list returned MAX−1,
panicked twice with the existing text and retained MAX after both panics. Each
counter passed the 32-bit carry and the four-thread test across the carry. An
actor at the same path in each of two systems received a distinct ref. Each list
rejected the other list's NodeId.

## Bind the assertions to the new allocator

The host critical-section assertions and IRQ model compile. Their product checks
require the private allocator and the read hook below. There is no behavioral
red or green for these cases on the two baseline revisions.

- In the allocator's host unit tests, compile the production critical-section
  backend under `cfg(test)` and enable `critical-section/std` as a dev-dependency.
  Bind `critical::assert_critical_section` once per purpose to an isolated,
  seedable instance, the corresponding production allocation and panic path,
  and a read-only state probe. Keep the three native assertions in `checks.rs`
  bound to seedable instances of the native production operations as well.
  The checked cases require two panics, exact MAX after each, the existing list
  panic text, carry, and an exact sorted sequence under contention. Retain the
  tests in `public.rs` through the normal library entry points.
- Use `irq.rs` in a separate host test executable with
  `critical-section/restore-state-bool` and the model provider as the sole
  implementation. Compile the same allocator source in this executable, for
  example via `#[path]` with the same `cfg(test)` backend. Expose a test-only
  callback immediately after the actual read and before the store in the
  common production update. For each purpose and each outer mask state, run
  `assert_irq_order` inside `within_deadline` on a fresh instance seeded to
  `irq::START`. Pass the instrumented normal take and an uninstrumented take
  from the same instance. The IRQ closure owns a handle to that instance so it
  can run during modeled release. The provider dispatches a pending IRQ as it
  restores the unmasked state. With an outer mask, the model requires the IRQ
  to stay pending until the outer release. Both cases require thread value n
  and IRQ value n+1. The five-second deadline bounds the test. In the same
  isolated provider executable, a panic hook can inspect the mask at panic
  onset to verify overflow is reported after inner release, before unwinding
  could restore the mask.

## ARM type check, final link and code generation

```sh
bash scripts/issue-263/arm.sh baseline
bash scripts/issue-263/arm.sh required
```

On both baselines, `cargo check` for `thumbv7em-none-eabihf` without default
features passed with existing warnings. The downstream fixture produced
statically linked 32-bit ARM EABI5 executable ELF files with and without
the Cortex-M provider. The disassembly of `entry` showed the `NEXT_LIST`
path using `portable_atomic::imp::fallback::lock::LOCKS` and `ldrex`/`strex`.
The provider symbols were absent from the linked baseline ELF. The `required`
check was red on the candidate because the provider-free executable still
linked.

After implementation, `required` checks for a valid ELF with the provider and
both undefined `_critical_section_1_0_acquire` and `_critical_section_1_0_release`
without it. Complete the code-generation check in `target/issue-263-arm/provider.dis`
and `provider.sym`. Trace `entry` to the actual `NEXT_LIST` read and store.
Check acquire before the read and release after the store, or their inlined
PRIMASK save, mask and restore sequence. On overflow, check that the
panic path follows release. Generated code for this new path is pending.
Cortex-M hardware progress and interrupt latency are outside this test scope.
