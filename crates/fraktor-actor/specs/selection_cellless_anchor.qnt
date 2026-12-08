// SPDX-License-Identifier: Apache-2.0
//
// selection_cellless_anchor: where a selection goes when the walk meets a
// reference without a cell (Issue #1919, Pekko v2.0.0
// actor/ActorSelection.scala:208-267, pattern/AskSupport.scala:615-630).
//
// `deliverSelection` walks the cells of `ActorRefWithCell`s. A reference
// without one (`case _`), such as an ask reply address or a function
// reference, gets the selection of the elements not walked yet as a message
// of its own: a pending reply address completes its ask with it, and a
// function reference hands it to its function, whether it is the anchor
// (`"x"`, `".."`) or a step of the walk (`"$$a/y"` from its parent). Dead
// letters and a path that resolved to no actor take it as a dead letter, and
// a cell anchor walks to its child, as before.
//
// `reply` is the ask reply address: 0 before any ask, 1 while its ask is
// pending, 2 once it completed. `function` is 1 once the parent created a
// function reference. `delivered` is where the last selection went:
// "reply", "function", "parent", "child", "deadLetters", "dropped" when it
// reached no one, and "none" when the last action sent nothing.
//
// Out of scope: the scatter-gather handle (`ActorRef::for_scatter_gather`).
// Pekko's `ScatterGatherFirstCompletedRoutees` is a `Routee`, not a
// reference (routing/ScatterGatherFirstCompleted.scala:54-57), so a selection
// cannot start from it there; this spec and its replay do not cover it
// (#2033).
//
// Broken shape before the fix: no `case _`. A reply address had no system
// tables, so its selection was dropped, and a function reference was walked
// as a cell: its `..` reached its parent and a name below it went to dead
// letters.
module selection_cellless_anchor {
  var reply: int
  var function: int
  var delivered: str
  var lastAction: str

  action init = all {
    reply' = 0,
    function' = 0,
    delivered' = "none",
    lastAction' = "init",
  }

  action quiet(name: str): bool = all {
    delivered' = "none",
    lastAction' = name,
  }

  // A new ask, whose reply address the askee sees as the sender.
  action ask = all {
    reply != 1,
    reply' = 1,
    function' = function,
    quiet("ask"),
  }

  // The askee answers the pending ask.
  action answer = all {
    reply == 1,
    reply' = 2,
    function' = function,
    quiet("answer"),
  }

  // The parent creates a function reference.
  action addFunction = all {
    function == 0,
    reply' = reply,
    function' = 1,
    quiet("addFunction"),
  }

  action sendTo(target: str, nextReply: int, name: str): bool = all {
    reply' = nextReply,
    function' = function,
    delivered' = target,
    lastAction' = name,
  }

  // `ActorSelection(<reply address>, "x/y")` completes the pending ask.
  action selectFromReply = all {
    reply == 1,
    sendTo("reply", 2, "selectFromReply"),
  }

  // `ActorSelection(<function reference>, "x")`.
  action selectFromFunction = all {
    function == 1,
    sendTo("function", reply, "selectFromFunction"),
  }

  // `ActorSelection(<function reference>, "..")`.
  action selectUpFromFunction = all {
    function == 1,
    sendTo("function", reply, "selectUpFromFunction"),
  }

  // `ActorSelection(<parent>, "$$a/y")`, through the function reference.
  action selectThroughFunction = all {
    function == 1,
    sendTo("function", reply, "selectThroughFunction"),
  }

  // `ActorSelection(<dead letters>, "x")`.
  action selectFromDeadLetters = sendTo("deadLetters", reply, "selectFromDeadLetters")

  // `ActorSelection(<resolved /user/p/missing>, "x")`.
  action selectFromEmpty = sendTo("deadLetters", reply, "selectFromEmpty")

  // `ActorSelection(<parent>, "c")`.
  action selectChildOfCell = sendTo("child", reply, "selectChildOfCell")

  action bugSelectFromReply = all {
    reply == 1,
    sendTo("dropped", reply, "bugSelectFromReply"),
  }

  action bugSelectFromFunction = all {
    function == 1,
    sendTo("deadLetters", reply, "bugSelectFromFunction"),
  }

  action bugSelectUpFromFunction = all {
    function == 1,
    sendTo("parent", reply, "bugSelectUpFromFunction"),
  }

  action bugSelectThroughFunction = all {
    function == 1,
    sendTo("deadLetters", reply, "bugSelectThroughFunction"),
  }

  action step = any {
    ask, answer, addFunction, selectFromReply, selectFromFunction, selectUpFromFunction, selectThroughFunction,
    selectFromDeadLetters, selectFromEmpty, selectChildOfCell,
  }

  // Each broken step keeps to the references it breaks, so that the walk
  // before the fix replays it exactly.
  action stepBugReply = any {
    ask, answer, bugSelectFromReply, selectFromDeadLetters, selectFromEmpty, selectChildOfCell,
  }

  action stepBugFunction = any {
    addFunction, bugSelectFromFunction, bugSelectUpFromFunction, bugSelectThroughFunction, selectFromDeadLetters,
    selectFromEmpty, selectChildOfCell,
  }

  // A selection always reaches someone, if only dead letters.
  val noSelectionIsDropped = delivered != "dropped"

  // A pending reply address takes the selection made from it.
  val aReplyAddressTakesItsSelection =
    (lastAction == "selectFromReply" or lastAction == "bugSelectFromReply") implies delivered == "reply"

  // A function reference takes the selection that meets it.
  val aFunctionReferenceTakesItsSelection =
    Set("selectFromFunction", "selectUpFromFunction", "selectThroughFunction", "bugSelectFromFunction",
        "bugSelectUpFromFunction", "bugSelectThroughFunction").contains(lastAction)
      implies delivered == "function"

  // Dead letters, an empty reference and a cell anchor keep their walk.
  val othersKeepTheirWalk = all {
    (lastAction == "selectFromDeadLetters" or lastAction == "selectFromEmpty") implies delivered == "deadLetters",
    lastAction == "selectChildOfCell" implies delivered == "child",
  }

  val invariant = all {
    noSelectionIsDropped,
    aReplyAddressTakesItsSelection,
    aFunctionReferenceTakesItsSelection,
    othersKeepTheirWalk,
  }

  run aCellLessAnchorTakesTheSelectionTest =
    init
      .then(ask)
      .then(selectFromReply)
      .expect(delivered == "reply" and reply == 2 and invariant)
      .then(ask)
      .then(answer)
      .expect(reply == 2 and invariant)
      .then(addFunction)
      .then(selectFromFunction)
      .expect(delivered == "function" and invariant)
      .then(selectUpFromFunction)
      .expect(delivered == "function" and invariant)
      .then(selectThroughFunction)
      .expect(delivered == "function" and invariant)
      .then(selectFromDeadLetters)
      .expect(delivered == "deadLetters" and invariant)
      .then(selectFromEmpty)
      .expect(delivered == "deadLetters" and invariant)
      .then(selectChildOfCell)
      .expect(delivered == "child" and invariant)

  run bugReplySelectionIsDroppedTest =
    init
      .then(ask)
      .then(bugSelectFromReply)
      .expect(delivered == "dropped" and not(noSelectionIsDropped))

  run bugFunctionIsWalkedAsACellTest =
    init
      .then(addFunction)
      .then(bugSelectUpFromFunction)
      .expect(delivered == "parent" and not(aFunctionReferenceTakesItsSelection))
}
