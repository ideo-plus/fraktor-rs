// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Flow whose elements carry a context (`FlowWithContext`, `FlowWithContextOps.scala`).

use alloc::{boxed::Box, format, vec, vec::Vec};
use core::mem;

use super::{protocol_failure, ContextOutcome, ContextSignal};
use crate::kernel::{
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
};

type Pipeline<I, O, C> = Box<dyn FnMut(ContextSignal<I>) -> Result<ContextOutcome<O, C>, StreamError> + Send>;

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// A chain of context-preserving operators from the stage's input `I` to `(Out, Ctx)` pairs
/// (`FlowWithContext[In, CtxIn, Out, CtxOut, Mat]`, with `I = (In, CtxIn)`).
///
/// Each operator sees `(element, context)` pairs and keeps every context with the element
/// it came with: `map` and `filter` keep it, `mapConcat` copies it to every produced
/// element, `grouped` collects the contexts of a group, and `unsafeDataVia` zips a
/// one-to-one flow's output with the contexts in order. The chain runs inside one stage.
pub struct FlowWithContext<I, Out, Ctx> {
  pipeline: Pipeline<I, Out, Ctx>,
}

impl<O: Send + 'static, C: Send + 'static> FlowWithContext<(O, C), O, C> {
  /// The identity flow over `(element, context)` pairs (`FlowWithContext[In, Ctx]`,
  /// `SourceWithContext.fromTuples`).
  #[must_use]
  pub fn from_tuples() -> Self {
    Self {
      pipeline: Box::new(|signal| match signal {
        | ContextSignal::Element(pair) => Ok(ContextOutcome { pairs: vec![pair], done: false }),
        | ContextSignal::Finish => Ok(ContextOutcome { pairs: Vec::new(), done: false }),
        | ContextSignal::Failure(error) => Err(error),
      }),
    }
  }
}

impl<T: Send + 'static, C: Send + 'static> FlowWithContext<T, T, C> {
  /// Pairs every raw element with `extract_context(&element)` (`Source.asSourceWithContext`).
  #[must_use]
  pub fn as_source_with_context(mut extract_context: impl FnMut(&T) -> C + Send + 'static) -> Self {
    Self {
      pipeline: Box::new(move |signal| match signal {
        | ContextSignal::Element(element) => {
          let context = extract_context(&element);
          Ok(ContextOutcome { pairs: vec![(element, context)], done: false })
        },
        | ContextSignal::Finish => Ok(ContextOutcome { pairs: Vec::new(), done: false }),
        | ContextSignal::Failure(error) => Err(error),
      }),
    }
  }
}

impl<In: Send + 'static, CtxIn: Send + 'static, V: Send + 'static, CtxOut: Send + 'static>
  FlowWithContext<(In, CtxIn), V, CtxOut>
{
  /// Turns the one-to-one flow `flow` over `U` into a context flow: each input pair is
  /// collapsed into `U`, and the context of the output is extracted from it
  /// (`Flow.asFlowWithContext(collapseContext)(extractContext)`).
  #[must_use]
  pub fn as_flow_with_context<U>(
    mut flow: impl FnMut(U) -> V + Send + 'static,
    mut collapse_context: impl FnMut(In, CtxIn) -> U + Send + 'static,
    mut extract_context: impl FnMut(&V) -> CtxOut + Send + 'static,
  ) -> Self {
    Self {
      pipeline: Box::new(move |signal| match signal {
        | ContextSignal::Element((element, context)) => {
          let value = flow(collapse_context(element, context));
          let context = extract_context(&value);
          Ok(ContextOutcome { pairs: vec![(value, context)], done: false })
        },
        | ContextSignal::Finish => Ok(ContextOutcome { pairs: Vec::new(), done: false }),
        | ContextSignal::Failure(error) => Err(error),
      }),
    }
  }

  /// A context flow from a function over the pairs (`FlowWithContext.fromTuples(Flow.fromFunction)`).
  #[must_use]
  pub fn from_tuple_function(mut f: impl FnMut((In, CtxIn)) -> (V, CtxOut) + Send + 'static) -> Self {
    Self {
      pipeline: Box::new(move |signal| match signal {
        | ContextSignal::Element(pair) => Ok(ContextOutcome { pairs: vec![f(pair)], done: false }),
        | ContextSignal::Finish => Ok(ContextOutcome { pairs: Vec::new(), done: false }),
        | ContextSignal::Failure(error) => Err(error),
      }),
    }
  }
}

impl<I: Send + 'static, O: Send + 'static, C: Send + 'static> FlowWithContext<I, O, C> {
  /// Appends an operator: `on_pair` turns one pair into output pairs and answers whether it
  /// ends the stream; `on_finish` flushes what the operator buffered.
  fn then<O2: Send + 'static, C2: Send + 'static>(
    self,
    mut on_pair: impl FnMut(O, C, &mut Vec<(O2, C2)>) -> Result<bool, StreamError> + Send + 'static,
    mut on_finish: impl FnMut(&mut Vec<(O2, C2)>) + Send + 'static,
  ) -> FlowWithContext<I, O2, C2> {
    let mut prev = self.pipeline;
    FlowWithContext {
      pipeline: Box::new(move |signal| {
        let finishing = matches!(signal, ContextSignal::Finish);
        let outcome = prev(signal)?;
        let mut pairs = Vec::new();
        let mut done = false;
        for (element, context) in outcome.pairs {
          if on_pair(element, context, &mut pairs)? {
            done = true;
            break;
          }
        }
        if !done && (finishing || outcome.done) {
          on_finish(&mut pairs);
        }
        Ok(ContextOutcome { pairs, done: done || outcome.done })
      }),
    }
  }

  /// Transforms every element, keeping its context (`map`).
  #[must_use]
  pub fn map<O2: Send + 'static>(self, mut f: impl FnMut(O) -> O2 + Send + 'static) -> FlowWithContext<I, O2, C> {
    self.then(
      move |element, context, out| {
        out.push((f(element), context));
        Ok(false)
      },
      |_| {},
    )
  }

  /// Transforms every element with a function that may fail the stream, as an exception
  /// thrown from `map` does.
  #[must_use]
  pub fn try_map<O2: Send + 'static>(
    self,
    mut f: impl FnMut(O) -> Result<O2, StreamError> + Send + 'static,
  ) -> FlowWithContext<I, O2, C> {
    self.then(
      move |element, context, out| {
        out.push((f(element)?, context));
        Ok(false)
      },
      |_| {},
    )
  }

  /// Transforms every context (`mapContext`).
  #[must_use]
  pub fn map_context<C2: Send + 'static>(
    self,
    mut f: impl FnMut(C) -> C2 + Send + 'static,
  ) -> FlowWithContext<I, O, C2> {
    self.then(
      move |element, context, out| {
        out.push((element, f(context)));
        Ok(false)
      },
      |_| {},
    )
  }

  /// Keeps the pairs whose element satisfies `p` (`filter`).
  #[must_use]
  pub fn filter(self, mut p: impl FnMut(&O) -> bool + Send + 'static) -> Self {
    self.then(
      move |element, context, out| {
        if p(&element) {
          out.push((element, context));
        }
        Ok(false)
      },
      |_| {},
    )
  }

  /// Drops the pairs whose element satisfies `p` (`filterNot`).
  #[must_use]
  pub fn filter_not(self, mut p: impl FnMut(&O) -> bool + Send + 'static) -> Self {
    self.filter(move |element| !p(element))
  }

  /// Keeps and transforms the elements `f` answers `Some` for (`collect`, `mapOption`).
  #[must_use]
  pub fn collect<O2: Send + 'static>(
    self,
    mut f: impl FnMut(O) -> Option<O2> + Send + 'static,
  ) -> FlowWithContext<I, O2, C> {
    self.then(
      move |element, context, out| {
        if let Some(mapped) = f(element) {
          out.push((mapped, context));
        }
        Ok(false)
      },
      |_| {},
    )
  }

  /// Transforms elements while `f` answers `Some` and completes at the first `None`
  /// (`collectWhile`).
  #[must_use]
  pub fn collect_while<O2: Send + 'static>(
    self,
    mut f: impl FnMut(O) -> Option<O2> + Send + 'static,
  ) -> FlowWithContext<I, O2, C> {
    self.then(
      move |element, context, out| match f(element) {
        | Some(mapped) => {
          out.push((mapped, context));
          Ok(false)
        },
        | None => Ok(true),
      },
      |_| {},
    )
  }

  /// Emits the first element `f` answers `Some` for and completes (`collectFirst`).
  #[must_use]
  pub fn collect_first<O2: Send + 'static>(
    self,
    mut f: impl FnMut(O) -> Option<O2> + Send + 'static,
  ) -> FlowWithContext<I, O2, C> {
    self.then(
      move |element, context, out| match f(element) {
        | Some(mapped) => {
          out.push((mapped, context));
          Ok(true)
        },
        | None => Ok(false),
      },
      |_| {},
    )
  }

  /// Emits every element `f` produces from one element, each with that element's context
  /// (`mapConcat`).
  #[must_use]
  pub fn map_concat<O2: Send + 'static, It: IntoIterator<Item = O2>>(
    self,
    mut f: impl FnMut(O) -> It + Send + 'static,
  ) -> FlowWithContext<I, O2, C>
  where
    C: Clone,
  {
    self.then(
      move |element, context, out| {
        out.extend(f(element).into_iter().map(|mapped| (mapped, context.clone())));
        Ok(false)
      },
      |_| {},
    )
  }

  /// Emits groups of `n` elements with the contexts of the group; the last group may be
  /// shorter (`grouped`).
  ///
  /// # Panics
  ///
  /// Panics when `n` is zero (`require(n > 0)`).
  #[must_use]
  pub fn grouped(self, n: usize) -> FlowWithContext<I, Vec<O>, Vec<C>> {
    assert!(n > 0, "n must be greater than 0");
    let buffer: Arc<LockCell<(Vec<O>, Vec<C>)>> = Arc::new(LockCell::new((Vec::new(), Vec::new())));
    let flush = buffer.clone();
    self.then(
      move |element, context, out| {
        let full = buffer.with(|(elements, contexts)| {
          elements.push(element);
          contexts.push(context);
          if elements.len() == n {
            Some((mem::take(elements), mem::take(contexts)))
          } else {
            None
          }
        });
        out.extend(full);
        Ok(false)
      },
      move |out| {
        let rest =
          flush.with(
            |(elements, contexts)| {
              if elements.is_empty() {
                None
              } else {
                Some((mem::take(elements), mem::take(contexts)))
              }
            },
          );
        out.extend(rest);
      },
    )
  }

  /// Emits the first `n` pairs and completes (`take`).
  #[must_use]
  pub fn take(self, n: usize) -> Self {
    let mut left = n;
    self.then(
      move |element, context, out| {
        if left == 0 {
          return Ok(true);
        }
        out.push((element, context));
        left -= 1;
        Ok(left == 0)
      },
      |_| {},
    )
  }

  /// Skips the first `n` pairs (`drop`).
  #[must_use]
  pub fn drop(self, n: usize) -> Self {
    let mut left = n;
    self.then(
      move |element, context, out| {
        if left > 0 {
          left -= 1;
        } else {
          out.push((element, context));
        }
        Ok(false)
      },
      |_| {},
    )
  }

  /// Emits pairs while `p` holds and completes at the first that fails it, emitting that
  /// one too when `inclusive` (`takeWhile`).
  #[must_use]
  pub fn take_while(self, mut p: impl FnMut(&O) -> bool + Send + 'static, inclusive: bool) -> Self {
    self.then(
      move |element, context, out| {
        if p(&element) {
          out.push((element, context));
          Ok(false)
        } else {
          if inclusive {
            out.push((element, context));
          }
          Ok(true)
        }
      },
      |_| {},
    )
  }

  /// Emits pairs up to and including the first whose element satisfies `p`, then completes
  /// (`takeUntil`).
  #[must_use]
  pub fn take_until(self, mut p: impl FnMut(&O) -> bool + Send + 'static) -> Self {
    self.then(
      move |element, context, out| {
        let last = p(&element);
        out.push((element, context));
        Ok(last)
      },
      |_| {},
    )
  }

  /// Skips pairs while `p` holds (`dropWhile`).
  #[must_use]
  pub fn drop_while(self, mut p: impl FnMut(&O) -> bool + Send + 'static) -> Self {
    let mut dropping = true;
    self.then(
      move |element, context, out| {
        if dropping && p(&element) {
          return Ok(false);
        }
        dropping = false;
        out.push((element, context));
        Ok(false)
      },
      |_| {},
    )
  }

  /// Skips a pair whose element `same(previous, element)` repeats the last emitted one
  /// (`dropRepeated`).
  #[must_use]
  pub fn drop_repeated_with(self, mut same: impl FnMut(&O, &O) -> bool + Send + 'static) -> Self
  where
    O: Clone,
  {
    let mut last: Option<O> = None;
    self.then(
      move |element, context, out| {
        if last.as_ref().is_some_and(|previous| same(previous, &element)) {
          return Ok(false);
        }
        last = Some(element.clone());
        out.push((element, context));
        Ok(false)
      },
      |_| {},
    )
  }

  /// Skips a pair whose element equals the last emitted one (`dropRepeated()`).
  #[must_use]
  pub fn drop_repeated(self) -> Self
  where
    O: Clone + PartialEq,
  {
    self.drop_repeated_with(|previous, element| previous == element)
  }

  /// Fails the stream with a limit error when more than `max` pairs arrive (`limit`).
  #[must_use]
  pub fn limit(self, max: u64) -> Self {
    self.limit_weighted(max, |_| 1)
  }

  /// Fails the stream when the weights `cost(element)` add up to more than `max`
  /// (`limitWeighted`).
  #[must_use]
  pub fn limit_weighted(self, max: u64, mut cost: impl FnMut(&O) -> u64 + Send + 'static) -> Self {
    let mut left = max;
    self.then(
      move |element, context, out| {
        let weight = cost(&element);
        if weight > left {
          return Err(StreamError::from_message(format!("limit of {max} reached")));
        }
        left -= weight;
        out.push((element, context));
        Ok(false)
      },
      |_| {},
    )
  }

  /// Maps every failure that reaches this point, from upstream or an earlier operator
  /// (`mapError`).
  #[must_use]
  pub fn map_error(self, mut f: impl FnMut(StreamError) -> StreamError + Send + 'static) -> Self {
    let mut prev = self.pipeline;
    Self { pipeline: Box::new(move |signal| prev(signal).map_err(&mut f)) }
  }

  /// Runs the elements through the one-to-one flow `flow` and pairs its outputs with the
  /// contexts in order (`unsafeDataVia`); `flow` must emit exactly one element per element.
  #[must_use]
  pub fn unsafe_data_via<O2: Send + 'static>(
    self,
    flow: impl FnMut(O) -> O2 + Send + 'static,
  ) -> FlowWithContext<I, O2, C> {
    self.map(flow)
  }

  /// Runs the defined elements through `flow` and keeps `None` elements with their context
  /// (`FlowWithContext.unsafeOptionalDataVia`).
  #[must_use]
  pub fn unsafe_optional_data_via<V: Send + 'static, O2: Send + 'static>(
    self,
    mut flow: impl FnMut(V) -> O2 + Send + 'static,
  ) -> FlowWithContext<I, Option<O2>, C>
  where
    O: Into<Option<V>>,
  {
    self.map(move |element: O| element.into().map(&mut flow))
  }

  /// Appends the context flow `next` (`via`).
  #[must_use]
  pub fn via<O2: Send + 'static, C2: Send + 'static>(
    self,
    next: FlowWithContext<(O, C), O2, C2>,
  ) -> FlowWithContext<I, O2, C2> {
    let mut prev = self.pipeline;
    let mut next = next.pipeline;
    FlowWithContext {
      pipeline: Box::new(move |signal| {
        let finishing = matches!(signal, ContextSignal::Finish);
        let outcome = match prev(signal) {
          | Ok(outcome) => outcome,
          | Err(error) => return next(ContextSignal::Failure(error)),
        };
        let mut pairs = Vec::new();
        let mut done = false;
        for pair in outcome.pairs {
          let produced = next(ContextSignal::Element(pair))?;
          pairs.extend(produced.pairs);
          if produced.done {
            done = true;
            break;
          }
        }
        if !done && (finishing || outcome.done) {
          let flushed = next(ContextSignal::Finish)?;
          pairs.extend(flushed.pairs);
          done = flushed.done;
        }
        Ok(ContextOutcome { pairs, done: done || outcome.done })
      }),
    }
  }

  /// Builds the stage running the chain, wired to `in_conn` and `out_conn`; it emits
  /// `(Out, Ctx)` tuples (`asFlow`, `asSource`).
  #[must_use]
  pub fn build_stage_logic(self, in_conn: usize, out_conn: usize) -> StageLogic {
    let pipeline = Arc::new(LockCell::new(Some(self.pipeline)));
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("FlowWithContext");
    logic.set_in_handler(IN.index(), Box::new(ContextIn { pipeline }));
    logic.set_out_handler(OUT.index(), Box::new(ContextOut));
    logic
  }
}

struct ContextIn<I, O, C> {
  pipeline: Arc<LockCell<Option<Pipeline<I, O, C>>>>,
}

impl<I: Send + 'static, O: Send + 'static, C: Send + 'static> ContextIn<I, O, C> {
  /// Runs the pipeline outside the lock: it holds user functions.
  fn run(&self, signal: ContextSignal<I>) -> Result<ContextOutcome<O, C>, StreamError> {
    let Some(mut pipeline) = self.pipeline.with(Option::take) else {
      return Err(StreamError::from_message("context pipeline re-entered"));
    };
    let outcome = pipeline(signal);
    let previous = self.pipeline.with(|slot| slot.replace(pipeline));
    drop(previous);
    outcome
  }

  fn deliver(cx: &mut StageContext<'_>, outcome: ContextOutcome<O, C>, finished: bool) -> Result<(), StreamError> {
    let emitted = !outcome.pairs.is_empty();
    if emitted {
      cx.emit_multiple(OUT, outcome.pairs).map_err(protocol_failure)?;
    }
    if outcome.done || finished {
      cx.complete_stage();
    } else if !emitted && !cx.has_been_pulled(IN) && !cx.is_closed_in(IN) {
      cx.pull(IN).map_err(protocol_failure)?;
    }
    Ok(())
  }
}

impl<I: Send + 'static, O: Send + 'static, C: Send + 'static> InHandler for ContextIn<I, O, C> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element: I = cx.grab(IN)?;
    match self.run(ContextSignal::Element(element)) {
      | Ok(outcome) => Self::deliver(cx, outcome, false),
      | Err(error) => {
        cx.fail_stage(error);
        Ok(())
      },
    }
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    match self.run(ContextSignal::Finish) {
      | Ok(outcome) => Self::deliver(cx, outcome, true),
      | Err(error) => {
        cx.fail_stage(error);
        Ok(())
      },
    }
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    let mapped = match self.run(ContextSignal::Failure(error)) {
      | Err(mapped) => mapped,
      | Ok(_) => StreamError::from_message("context pipeline swallowed an upstream failure"),
    };
    cx.fail_stage(mapped);
    Ok(())
  }
}

struct ContextOut;

impl OutHandler for ContextOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if !cx.has_been_pulled(IN) && !cx.is_closed_in(IN) {
      cx.pull(IN).map_err(protocol_failure)?;
    }
    Ok(())
  }
}
