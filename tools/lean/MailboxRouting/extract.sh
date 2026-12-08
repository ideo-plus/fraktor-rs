#!/bin/bash
# SPDX-License-Identifier: Apache-2.0
# Translate fraktor-actor-kernel-domain::mailbox (--lib) to $OUT/MailboxRouting.lean
# with Charon and Aeneas. The tools come from tools/lean/.aeneas, or from AENEAS_DIR.
set -eu
LEAN=$(cd "$(dirname "$0")/.." && pwd)
# This script runs inside a lean heavy-queue ticket (#1697, #1938).
"$LEAN/scripts/build.sh" in-ticket || exec "$LEAN/scripts/build.sh" run bash "$LEAN/MailboxRouting/extract.sh" "$@"
AENEAS_DIR=$(cd "${AENEAS_DIR:-$LEAN/.aeneas}" && pwd)
OUT=${OUT:-$LEAN/MailboxRouting/.extract}
rm -rf "$OUT" && mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
unset CARGO_TARGET_DIR
START_FROM="crate::mailbox::mailbox_status_word::MailboxStatusWord::new,crate::mailbox::mailbox_status_word::MailboxStatusWord::from_raw,crate::mailbox::mailbox_status_word::MailboxStatusWord::raw,crate::mailbox::mailbox_status_word::MailboxStatusWord::is_closed,crate::mailbox::mailbox_status_word::MailboxStatusWord::is_scheduled,crate::mailbox::mailbox_status_word::MailboxStatusWord::has_system_messages,crate::mailbox::mailbox_status_word::MailboxStatusWord::is_suspended,crate::mailbox::mailbox_status_word::MailboxStatusWord::suspend_count,crate::mailbox::mailbox_status_word::MailboxStatusWord::should_process_message,crate::mailbox::mailbox_status_word::MailboxStatusWord::can_be_scheduled,crate::mailbox::mailbox_status_word::MailboxStatusWord::set_as_scheduled,crate::mailbox::mailbox_status_word::MailboxStatusWord::set_as_idle,crate::mailbox::mailbox_status_word::MailboxStatusWord::raise_system_flag,crate::mailbox::mailbox_status_word::MailboxStatusWord::clear_system_flag,crate::mailbox::mailbox_status_word::MailboxStatusWord::try_suspend,crate::mailbox::mailbox_status_word::MailboxStatusWord::resume,crate::mailbox::mailbox_status_word::MailboxStatusWord::become_closed,crate::mailbox::closed_system_route::ClosedSystemRoute::decide,crate::mailbox::normal_offer_route::NormalOfferRoute::decide,crate::mailbox::normal_offer_route::NormalOfferRoute::decide_bounded"
cd "$LEAN/../../crates/fraktor-actor-kernel-domain"
"$AENEAS_DIR/charon" cargo --preset=aeneas \
  --start-from="$START_FROM" \
  --rustc-arg=--cap-lints=warn --dest-file "$OUT/MailboxRouting.llbc" -- --lib \
  > "$OUT/charon.log" 2>&1 || { cat "$OUT/charon.log"; exit 1; }
"$AENEAS_DIR/aeneas" -backend lean -no-progress-bar -loops-to-rec -dest "$OUT" "$OUT/MailboxRouting.llbc" \
  > "$OUT/aeneas.log" 2>&1 || { cat "$OUT/aeneas.log"; exit 1; }
ls "$OUT"
