// SPDX-License-Identifier: Apache-2.0
// Creating an actor whose mailbox type throws when it makes the queue
// (#722; Pekko v2.0.0 SupervisorSpec.scala:109-127, :510-546).
//
// A child is created synchronously: LocalActorRefProvider.actorOf makes the
// cell inside one try and throws ConfigurationException with the thrown value
// as its cause (ActorRefProvider.scala:711-725), so `context.actorOf` fails
// and no child is registered.
//
// A top-level actor is created asynchronously: actorOf returns the ref, and
// the cell is made only when /user handles Supervise
// (RepointableActorRef.scala:93-120). Making it throws, so the cell gets an
// unbounded mailbox and a Create that carries
// ActorInitializationException("failure while creating ActorCell")
// (dungeon/Dispatch.scala:114-121). Create throws it before the recipe runs
// (ActorCell.scala:661-668), /user's default strategy stops the actor and
// logs the failure once, and a watcher sees Terminated.
//
// `log` is what an observer sees, in order: what the creation returned, the
// recipe starting, the Error events, and Terminated.
module mailbox_creation_failure {
  var phase: str
  var failurePending: bool
  var log: List[str]

  action init = all { phase' = "idle", failurePending' = false, log' = [] }

  action spawnChild = all {
    phase == "idle",
    phase' = "done", failurePending' = false,
    log' = log.append("child:refused:configuration"),
  }

  action spawnTopLevel = all {
    phase == "idle",
    phase' = "supervising", failurePending' = false,
    log' = log.append("top:created"),
  }

  // /user makes the cell; making the queue throws, so the failure waits in
  // the cell's Create.
  action makeCell = all {
    phase == "supervising",
    phase' = "creating", failurePending' = true,
    log' = log,
  }

  // Create throws the waiting failure instead of running the recipe.
  action create = all {
    phase == "creating",
    phase' = "failed", failurePending' = false,
    log' = if (failurePending) log else log.append("started"),
  }

  action decideStop = all {
    phase == "failed",
    phase' = "stopping", failurePending' = false,
    log' = log.append("error:ActorInitializationException:failure while creating ActorCell"),
  }

  action terminate = all {
    phase == "stopping",
    phase' = "done", failurePending' = false,
    log' = log.append("terminated"),
  }

  action step = any { spawnChild, spawnTopLevel, makeCell, create, decideStop, terminate }

  def seen(e: str): bool = log.indices().exists(i => log[i] == e)

  def count(e: str): int = log.indices().filter(i => log[i] == e).size()

  val invariant = all {
    not(seen("started")),
    count("error:ActorInitializationException:failure while creating ActorCell") <= 1,
    seen("terminated") implies seen("error:ActorInitializationException:failure while creating ActorCell"),
  }

  run childTest = init.then(spawnChild)
    .expect(log == ["child:refused:configuration"] and invariant)

  run topLevelTest = init.then(spawnTopLevel).then(makeCell).then(create).then(decideStop).then(terminate)
    .expect(log == [
      "top:created",
      "error:ActorInitializationException:failure while creating ActorCell",
      "terminated",
    ] and invariant)
}
