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
use core::{iter::Peekable, mem};

use super::{protocol_failure, ContextPoll, ContextSource};
use crate::kernel::{
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
};

type Pipeline<I, O, C> = Box<dyn FnMut(&mut dyn ContextSource<I>) -> ContextPoll<(O, C)> + Send>;

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// What a one-pair operator does with the pair it was given.
enum Step<O, C> {
  /// Emit this pair.
  Emit((O, C)),
  /// Drop the pair and pull the next one.
  Skip,
  /// Emit this pair and end the stream.
  EmitAndFinish((O, C)),
  /// End the stream without emitting.
  Finish,
  /// Fail the stream.
  Fail(StreamError),
}

/// A chain of context-preserving operators from the stage's input `I` to `(Out, Ctx)` pairs
/// (`FlowWithContext[In, CtxIn, Out, CtxOut, Mat]`, with `I = (In, CtxIn)`).
///
/// Each operator sees `(element, context)` pairs and keeps every context with the element
/// it came with: `map` and `filter` keep it, `mapConcat` copies it to every produced
/// element, `grouped` collects the contexts of a group, and `unsafeDataVia` zips a
/// one-to-one flow's output with the contexts in order. The chain runs inside one stage and
/// is pulled one pair per downstream demand, as the original's chain of stages is.
pub struct FlowWithContext<I, Out, Ctx> {
  pipeline: Pipeline<I, Out, Ctx>,
}

impl<O: Send + 'static, C: Send + 'static> FlowWithContext<(O, C), O, C> {
  /// The identity flow over `(element, context)` pairs (`FlowWithContext[In, Ctx]`,
  /// `SourceWithContext.fromTuples`).
  #[must_use]
  pub fn from_tuples() -> Self {
    Self { pipeline: Box::new(|source| source.poll()) }
  }
}

impl<T: Send + 'static, C: Send + 'static> FlowWithContext<T, T, C> {
  /// Pairs every raw element with `extract_context(&element)` (`Source.asSourceWithContext`).
  #[must_use]
  pub fn as_source_with_context(mut extract_context: impl FnMut(&T) -> C + Send + 'static) -> Self {
    Self {
      pipeline: Box::new(move |source| {
        source.poll().map(|element| {
          let context = extract_context(&element);
          (element, context)
        })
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
      pipeline: Box::new(move |source| {
        source.poll().map(|(element, context)| {
          let value = flow(collapse_context(element, context));
          let context = extract_context(&value);
          (value, context)
        })
      }),
    }
  }

  /// A context flow from a function over the pairs (`FlowWithContext.fromTuples(Flow.fromFunction)`).
  #[must_use]
  pub fn from_tuple_function(mut f: impl FnMut((In, CtxIn)) -> (V, CtxOut) + Send + 'static) -> Self {
    Self { pipeline: Box::new(move |source| source.poll().map(&mut f)) }
  }
}

impl<I: Send + 'static, O: Send + 'static, C: Send + 'static> FlowWithContext<I, O, C> {
  /// Appends an operator that turns one pair at a time into a [`Step`]; after a finishing
  /// step it ends without pulling again.
  fn then<O2: Send + 'static, C2: Send + 'static>(
    self,
    mut step: impl FnMut(O, C) -> Step<O2, C2> + Send + 'static,
  ) -> FlowWithContext<I, O2, C2> {
    let mut prev = self.pipeline;
    let mut finished = false;
    FlowWithContext {
      pipeline: Box::new(move |source| {
        if finished {
          return ContextPoll::Finished;
        }
        loop {
          let ((element, context), last) = match prev(source) {
            | ContextPoll::Ready(pair) => (pair, false),
            | ContextPoll::ReadyLast(pair) => (pair, true),
            | ContextPoll::Pending => return ContextPoll::Pending,
            | ContextPoll::Finished => return ContextPoll::Finished,
            | ContextPoll::Failed(error) => return ContextPoll::Failed(error),
          };
          finished = last;
          match step(element, context) {
            | Step::Emit(pair) if last => return ContextPoll::ReadyLast(pair),
            | Step::Emit(pair) => return ContextPoll::Ready(pair),
            | Step::Skip if last => return ContextPoll::Finished,
            | Step::Skip => {},
            | Step::EmitAndFinish(pair) => {
              finished = true;
              return ContextPoll::ReadyLast(pair);
            },
            | Step::Finish => {
              finished = true;
              return ContextPoll::Finished;
            },
            | Step::Fail(error) => return ContextPoll::Failed(error),
          }
        }
      }),
    }
  }

  /// Transforms every element, keeping its context (`map`).
  #[must_use]
  pub fn map<O2: Send + 'static>(self, mut f: impl FnMut(O) -> O2 + Send + 'static) -> FlowWithContext<I, O2, C> {
    self.then(move |element, context| Step::Emit((f(element), context)))
  }

  /// Transforms every element with a function that may fail the stream, as an exception
  /// thrown from `map` does.
  #[must_use]
  pub fn try_map<O2: Send + 'static>(
    self,
    mut f: impl FnMut(O) -> Result<O2, StreamError> + Send + 'static,
  ) -> FlowWithContext<I, O2, C> {
    self.then(move |element, context| match f(element) {
      | Ok(mapped) => Step::Emit((mapped, context)),
      | Err(error) => Step::Fail(error),
    })
  }

  /// Transforms every context (`mapContext`).
  #[must_use]
  pub fn map_context<C2: Send + 'static>(
    self,
    mut f: impl FnMut(C) -> C2 + Send + 'static,
  ) -> FlowWithContext<I, O, C2> {
    self.then(move |element, context| Step::Emit((element, f(context))))
  }

  /// Keeps the pairs whose element satisfies `p` (`filter`).
  #[must_use]
  pub fn filter(self, mut p: impl FnMut(&O) -> bool + Send + 'static) -> Self {
    self.then(move |element, context| if p(&element) { Step::Emit((element, context)) } else { Step::Skip })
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
    self.then(move |element, context| match f(element) {
      | Some(mapped) => Step::Emit((mapped, context)),
      | None => Step::Skip,
    })
  }

  /// Transforms elements while `f` answers `Some` and completes at the first `None`
  /// (`collectWhile`).
  #[must_use]
  pub fn collect_while<O2: Send + 'static>(
    self,
    mut f: impl FnMut(O) -> Option<O2> + Send + 'static,
  ) -> FlowWithContext<I, O2, C> {
    self.then(move |element, context| match f(element) {
      | Some(mapped) => Step::Emit((mapped, context)),
      | None => Step::Finish,
    })
  }

  /// Emits the first element `f` answers `Some` for and completes (`collectFirst`).
  #[must_use]
  pub fn collect_first<O2: Send + 'static>(
    self,
    mut f: impl FnMut(O) -> Option<O2> + Send + 'static,
  ) -> FlowWithContext<I, O2, C> {
    self.then(move |element, context| match f(element) {
      | Some(mapped) => Step::EmitAndFinish((mapped, context)),
      | None => Step::Skip,
    })
  }

  /// Emits every element `f` produces from one element, each with that element's context,
  /// one per downstream demand (`mapConcat`).
  #[must_use]
  pub fn map_concat<O2: Send + 'static, It>(
    self,
    mut f: impl FnMut(O) -> It + Send + 'static,
  ) -> FlowWithContext<I, O2, C>
  where
    It: IntoIterator<Item = O2>,
    It::IntoIter: Send + 'static,
    C: Clone,
  {
    let mut prev = self.pipeline;
    let mut current: Option<(Peekable<It::IntoIter>, C)> = None;
    let mut upstream_done = false;
    FlowWithContext {
      pipeline: Box::new(move |source| {
        if source.is_failing() {
          current = None;
        }
        loop {
          if let Some((iterator, context)) = current.as_mut() {
            if let Some(element) = iterator.next() {
              let pair = (element, context.clone());
              return if upstream_done && iterator.peek().is_none() {
                current = None;
                ContextPoll::ReadyLast(pair)
              } else {
                ContextPoll::Ready(pair)
              };
            }
            current = None;
          }
          if upstream_done {
            return ContextPoll::Finished;
          }
          match prev(source) {
            | ContextPoll::Ready((element, context)) => current = Some((f(element).into_iter().peekable(), context)),
            | ContextPoll::ReadyLast((element, context)) => {
              upstream_done = true;
              current = Some((f(element).into_iter().peekable(), context));
            },
            | ContextPoll::Pending => return ContextPoll::Pending,
            | ContextPoll::Finished => return ContextPoll::Finished,
            | ContextPoll::Failed(error) => return ContextPoll::Failed(error),
          }
        }
      }),
    }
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
    let mut prev = self.pipeline;
    let mut elements: Vec<O> = Vec::new();
    let mut contexts: Vec<C> = Vec::new();
    FlowWithContext {
      pipeline: Box::new(move |source| {
        if source.is_failing() {
          elements.clear();
          contexts.clear();
        }
        loop {
          match prev(source) {
            | ContextPoll::Ready((element, context)) => {
              elements.push(element);
              contexts.push(context);
              if elements.len() == n {
                return ContextPoll::Ready((mem::take(&mut elements), mem::take(&mut contexts)));
              }
            },
            | ContextPoll::ReadyLast((element, context)) => {
              elements.push(element);
              contexts.push(context);
              return ContextPoll::ReadyLast((mem::take(&mut elements), mem::take(&mut contexts)));
            },
            | ContextPoll::Pending => return ContextPoll::Pending,
            | ContextPoll::Finished if elements.is_empty() => return ContextPoll::Finished,
            | ContextPoll::Finished => return ContextPoll::Ready((mem::take(&mut elements), mem::take(&mut contexts))),
            | ContextPoll::Failed(error) => return ContextPoll::Failed(error),
          }
        }
      }),
    }
  }

  /// Emits the first `n` pairs and completes; with nothing left it completes on demand
  /// without pulling upstream (`take`).
  #[must_use]
  pub fn take(self, n: usize) -> Self {
    let mut prev = self.pipeline;
    let mut left = n;
    FlowWithContext {
      pipeline: Box::new(move |source| {
        if left == 0 {
          return ContextPoll::Finished;
        }
        match prev(source) {
          | ContextPoll::Ready(pair) => {
            left -= 1;
            if left == 0 {
              ContextPoll::ReadyLast(pair)
            } else {
              ContextPoll::Ready(pair)
            }
          },
          | ContextPoll::ReadyLast(pair) => {
            left = 0;
            ContextPoll::ReadyLast(pair)
          },
          | other => other,
        }
      }),
    }
  }

  /// Skips the first `n` pairs (`drop`).
  #[must_use]
  pub fn drop(self, n: usize) -> Self {
    let mut left = n;
    self.then(move |element, context| {
      if left > 0 {
        left -= 1;
        Step::Skip
      } else {
        Step::Emit((element, context))
      }
    })
  }

  /// Emits pairs while `p` holds and completes at the first that fails it, emitting that
  /// one too when `inclusive` (`takeWhile`).
  #[must_use]
  pub fn take_while(self, mut p: impl FnMut(&O) -> bool + Send + 'static, inclusive: bool) -> Self {
    self.then(move |element, context| {
      if p(&element) {
        Step::Emit((element, context))
      } else if inclusive {
        Step::EmitAndFinish((element, context))
      } else {
        Step::Finish
      }
    })
  }

  /// Emits pairs up to and including the first whose element satisfies `p`, then completes
  /// (`takeUntil`).
  #[must_use]
  pub fn take_until(self, mut p: impl FnMut(&O) -> bool + Send + 'static) -> Self {
    self.then(
      move |element, context| {
        if p(&element) {
          Step::EmitAndFinish((element, context))
        } else {
          Step::Emit((element, context))
        }
      },
    )
  }

  /// Skips pairs while `p` holds (`dropWhile`).
  #[must_use]
  pub fn drop_while(self, mut p: impl FnMut(&O) -> bool + Send + 'static) -> Self {
    let mut dropping = true;
    self.then(move |element, context| {
      if dropping && p(&element) {
        return Step::Skip;
      }
      dropping = false;
      Step::Emit((element, context))
    })
  }

  /// Skips a pair whose element `same(previous, element)` repeats the last emitted one
  /// (`dropRepeated`).
  #[must_use]
  pub fn drop_repeated_with(self, mut same: impl FnMut(&O, &O) -> bool + Send + 'static) -> Self
  where
    O: Clone,
  {
    let mut last: Option<O> = None;
    self.then(move |element, context| {
      if last.as_ref().is_some_and(|previous| same(previous, &element)) {
        return Step::Skip;
      }
      last = Some(element.clone());
      Step::Emit((element, context))
    })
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

  /// Fails the stream when the weights `cost(element)` add up to more than `max`; the pairs
  /// within the budget are emitted first (`limitWeighted`).
  #[must_use]
  pub fn limit_weighted(self, max: u64, mut cost: impl FnMut(&O) -> u64 + Send + 'static) -> Self {
    let mut left = max;
    self.then(move |element, context| {
      let weight = cost(&element);
      if weight > left {
        return Step::Fail(StreamError::from_message(format!("limit of {max} reached")));
      }
      left -= weight;
      Step::Emit((element, context))
    })
  }

  /// Maps every failure that reaches this point, from upstream or an earlier operator
  /// (`mapError`).
  #[must_use]
  pub fn map_error(self, mut f: impl FnMut(StreamError) -> StreamError + Send + 'static) -> Self {
    let mut prev = self.pipeline;
    Self {
      pipeline: Box::new(move |source| match prev(source) {
        | ContextPoll::Failed(error) => ContextPoll::Failed(f(error)),
        | other => other,
      }),
    }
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
      pipeline: Box::new(move |source| {
        let mut chained = Chained { prev: &mut prev, source };
        next(&mut chained)
      }),
    }
  }

  /// Builds the stage running the chain, wired to `in_conn` and `out_conn`; it emits
  /// `(Out, Ctx)` tuples (`asFlow`, `asSource`).
  #[must_use]
  pub fn build_stage_logic(self, in_conn: usize, out_conn: usize) -> StageLogic {
    let driver = Arc::new(LockCell::new(Some(Driver {
      pipeline: self.pipeline,
      input: StageInput { pending: None, finished: false, failure: None },
      stash: None,
    })));
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("FlowWithContext");
    logic.set_in_handler(IN.index(), Box::new(ContextHandler { driver: driver.clone() }));
    logic.set_out_handler(OUT.index(), Box::new(ContextHandler { driver }));
    logic
  }
}

/// The pipeline in front of a `via`, seen as the next pipeline's source.
struct Chained<'a, I, O, C> {
  prev: &'a mut Pipeline<I, O, C>,
  source: &'a mut dyn ContextSource<I>,
}

impl<I, O, C> ContextSource<(O, C)> for Chained<'_, I, O, C> {
  fn poll(&mut self) -> ContextPoll<(O, C)> {
    (self.prev)(self.source)
  }

  fn is_failing(&self) -> bool {
    self.source.is_failing()
  }
}

/// The stage's inlet as the pipeline's source: the grabbed element waiting to be pulled,
/// and how upstream ended.
struct StageInput<I> {
  pending: Option<I>,
  finished: bool,
  failure: Option<StreamError>,
}

impl<I> ContextSource<I> for StageInput<I> {
  fn poll(&mut self) -> ContextPoll<I> {
    if let Some(error) = self.failure.take() {
      return ContextPoll::Failed(error);
    }
    match self.pending.take() {
      | Some(element) => ContextPoll::Ready(element),
      | None if self.finished => ContextPoll::Finished,
      | None => ContextPoll::Pending,
    }
  }

  fn is_failing(&self) -> bool {
    self.failure.is_some()
  }
}

struct Driver<I, O, C> {
  pipeline: Pipeline<I, O, C>,
  input: StageInput<I>,
  // A pair produced when upstream finished without demand, emitted on the next pull.
  stash: Option<(O, C)>,
}

impl<I: Send + 'static, O: Send + 'static, C: Send + 'static> Driver<I, O, C> {
  fn poll(&mut self) -> ContextPoll<(O, C)> {
    if let Some(pair) = self.stash.take() {
      return ContextPoll::Ready(pair);
    }
    (self.pipeline)(&mut self.input)
  }

  /// Answers the downstream demand: pushes the next pair, pulls upstream, or ends the stage.
  fn drive(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if !cx.is_available_out(OUT) {
      return Ok(());
    }
    match self.poll() {
      | ContextPoll::Ready(pair) => {
        cx.push(OUT, pair).map_err(protocol_failure)?;
        if self.input.finished {
          self.finish_without_demand(cx);
        }
        Ok(())
      },
      | ContextPoll::ReadyLast(pair) => {
        cx.push(OUT, pair).map_err(protocol_failure)?;
        cx.complete_stage();
        Ok(())
      },
      | ContextPoll::Pending => {
        if !cx.has_been_pulled(IN) && !cx.is_closed_in(IN) {
          cx.pull(IN).map_err(protocol_failure)?;
        }
        Ok(())
      },
      | ContextPoll::Finished => {
        cx.complete_stage();
        Ok(())
      },
      | ContextPoll::Failed(error) => {
        cx.fail_stage(error);
        Ok(())
      },
    }
  }

  /// Ends the stage now when upstream finished and nothing is buffered; a buffered pair
  /// waits for the next pull.
  fn finish_without_demand(&mut self, cx: &mut StageContext<'_>) {
    match self.poll() {
      | ContextPoll::Ready(pair) | ContextPoll::ReadyLast(pair) => self.stash = Some(pair),
      | ContextPoll::Failed(error) => cx.fail_stage(error),
      | ContextPoll::Finished | ContextPoll::Pending => cx.complete_stage(),
    }
  }
}

/// Both handlers of the stage; the driver holds user functions, so it runs outside the lock.
struct ContextHandler<I, O, C> {
  driver: Arc<LockCell<Option<Driver<I, O, C>>>>,
}

impl<I: Send + 'static, O: Send + 'static, C: Send + 'static> ContextHandler<I, O, C> {
  fn with_driver(
    &self,
    cx: &mut StageContext<'_>,
    action: impl FnOnce(&mut Driver<I, O, C>, &mut StageContext<'_>) -> Result<(), StreamError>,
  ) -> Result<(), StreamError> {
    let Some(mut driver) = self.driver.with(Option::take) else {
      return Err(StreamError::from_message("context pipeline re-entered"));
    };
    let outcome = action(&mut driver, cx);
    let previous = self.driver.with(|slot| slot.replace(driver));
    drop(previous);
    outcome
  }
}

impl<I: Send + 'static, O: Send + 'static, C: Send + 'static> InHandler for ContextHandler<I, O, C> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element: I = cx.grab(IN)?;
    self.with_driver(cx, |driver, cx| {
      let displaced = driver.input.pending.replace(element);
      drop(displaced);
      driver.drive(cx)
    })
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.with_driver(cx, |driver, cx| {
      driver.input.finished = true;
      if cx.is_available_out(OUT) {
        driver.drive(cx)
      } else {
        driver.finish_without_demand(cx);
        Ok(())
      }
    })
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.with_driver(cx, |driver, cx| {
      driver.stash = None;
      driver.input.failure = Some(error);
      let mapped = match (driver.pipeline)(&mut driver.input) {
        | ContextPoll::Failed(mapped) => mapped,
        | _ => StreamError::from_message("context pipeline swallowed an upstream failure"),
      };
      cx.fail_stage(mapped);
      Ok(())
    })
  }
}

impl<I: Send + 'static, O: Send + 'static, C: Send + 'static> OutHandler for ContextHandler<I, O, C> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.with_driver(cx, Driver::drive)
  }
}
