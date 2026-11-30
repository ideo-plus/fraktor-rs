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

## Integrated host tests

```sh
bash scripts/issue-263/native.sh HEAD
cargo test --locked -p fraktor-actor --lib kernel::tests::
cargo test --locked --manifest-path scripts/issue-263/irq-model/Cargo.toml
```

The host unit tests compile the production critical-section allocator under
`cfg(test)` and link the `critical-section/std` dev-dependency. Each of the
three purposes runs the fixed assertions against isolated counters created by
`IdAllocator::new` and allocated by the corresponding `next` or `next_list`
entry point. The assertions check two panics, MAX after each, the existing list
panic text, 32-bit carry and an exact sorted sequence under contention. A
separate test verifies that the one-shot read probe selects the intended counter.

The IRQ model compiles the same allocator source in a separate executable with
its own provider. A test-only hook runs immediately after the allocator reads
the counter. The model holds the IRQ pending and dispatches it when the mask
clears. The six cases cover all three purposes with and without an outer mask.
They require thread value n and IRQ value n+1 within five seconds. A seventh
test checks the mask at panic onset and after catching the panic for all three
purposes, with and without an outer mask. The two baseline revisions lack the
allocator and have no host behavioral result for these cases.

## ARM type check, final link and code generation

```sh
bash scripts/issue-263/arm.sh required
```

In `baseline` mode on the two original revisions, `cargo check` for
`thumbv7em-none-eabihf` without default
features passed with existing warnings. The downstream fixture produced
statically linked 32-bit ARM EABI5 executable ELF files with and without
the Cortex-M provider. The disassembly of `entry` showed the `NEXT_LIST`
path using `portable_atomic::imp::fallback::lock::LOCKS` and `ldrex`/`strex`.
The provider symbols were absent from the linked baseline ELF. The `required`
check was red on the candidate because the provider-free executable still
linked.

On the integrated revision, `required` produced a static ARM EABI5 executable
with the provider. Without the provider, the link failed on both
`_critical_section_1_0_acquire` and `_critical_section_1_0_release`. The listing
in `target/issue-263-arm/provider.dis` shows `entry` calling `IdAllocator::next_list`
on `NEXT_LIST`. The success path acquires, loads both words, checks and stores
the incremented value, then releases. The exhaustion path releases before
calling `panic_fmt`. The provider saves PRIMASK and masks IRQs on acquire,
then restores the saved PRIMASK on release.
Cortex-M hardware progress and interrupt latency are outside this test scope.
