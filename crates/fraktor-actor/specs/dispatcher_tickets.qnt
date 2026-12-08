// SPDX-License-Identifier: Apache-2.0
// The tickets an executor of a dispatcher is handed for the work of its slot,
// and what a refusal of one does (#1564; #256 stage 5a-2b;
// crates/fraktor-actor-kernel/src/kernel/dispatch/manual_executor.rs,
// `ManualExecutor::hand_over`).
//
// Pekko submits a mailbox itself to the executor service
// (`Dispatcher.registerForExecution`, Dispatcher.scala:146-172). When the
// service refuses it twice, that mailbox is set idle, so that a later message
// can schedule it again, and the refusal is published as an Error (I15).
//
// fraktor keeps the work of a slot in one list, in order, and hands the
// executor a ticket per task; a ticket runs the first task of its slot,
// whichever it is. A reservation first puts its run in the list and then
// hands the ticket over (`hand`); a refusal (`refuse`) comes after the run is
// in the list. Between the two another ticket of the slot may run that very
// run, and the mailbox may reserve again. The refusal must then take back no
// newer reservation, and the slot, which has one ticket fewer than tasks,
// keeps the ticket it is owed (`parked`). A ticket for work of no mailbox (a
// failed child's notice to its guardian, `g`) has no reservation to take back,
// and while the termination of the system drives the work by hand
// (`terminating`) a refused run stays for it.
//
// Two mailboxes, a and b, share the slot with the notice g. A mailbox has at
// most one run in the list (its scheduled bit), and so has g, so the list is
// `queued`: the number of the reservation each has waiting, or 0. The numbers
// grow with each reservation, so the list's order is theirs. A run takes
// every message its mailbox holds, and reserves again when one arrived while
// it ran. Every variable is an integer, a flag, or a map of them.
module dispatcher_tickets {
  pure val OWNERS = Set("a", "b", "g")
  pure val MAILBOXES = Set("a", "b")
  pure val MAX_WORK = 2

  var queued: str -> int
  var sched: str -> bool
  var work: str -> int
  // The reservations whose tickets callers are handing over, or 0. Two
  // senders of one mailbox may hand over at once (`handing` the newer,
  // `handingOlder` the older); `hand` and `refuse` decide the newer first.
  var handing: str -> int
  var handingOlder: str -> int
  var tickets: int
  var parked: int
  var running: str
  var open: bool
  var terminating: bool
  var nextId: int
  var reported: int
  // Ghosts: the mailbox's own refused reservation was taken back (Pekko's
  // idle mailbox), and a run was taken back while the termination drives the
  // work by hand.
  var withdrawn: str -> bool
  var lostWhileTerminating: bool

  def waiting: int = OWNERS.filter(m => queued.get(m) != 0).size()
  def inFlight: int =
    OWNERS.filter(m => handing.get(m) != 0).size() + OWNERS.filter(m => handingOlder.get(m) != 0).size()
  // The owner of the first task of the list: the smallest number waiting.
  def first: str = OWNERS.filter(m => queued.get(m) != 0 and OWNERS.forall(o =>
    queued.get(o) == 0 or queued.get(o) >= queued.get(m))).fold("", (_, m) => m)
  // The refused reservation `id` of `m` is what waits for `m`.
  def stillWaits(m: str, id: int): bool = queued.get(m) == id

  action init = all {
    queued' = OWNERS.mapBy(_ => 0), sched' = MAILBOXES.mapBy(_ => false), work' = MAILBOXES.mapBy(_ => 0),
    handing' = OWNERS.mapBy(_ => 0), handingOlder' = OWNERS.mapBy(_ => 0), tickets' = 0, parked' = 0,
    running' = "", open' = true, terminating' = false, nextId' = 1, reported' = 0,
    withdrawn' = MAILBOXES.mapBy(_ => false), lostWhileTerminating' = false,
  }

  // A message to `m`; it reserves the mailbox when the scheduled bit is down.
  action send(m: str): bool = all {
    work.get(m) < MAX_WORK,
    sched.get(m) or handingOlder.get(m) == 0,
    work' = work.set(m, work.get(m) + 1),
    withdrawn' = withdrawn.set(m, false),
    if (not(sched.get(m))) all {
      sched' = sched.set(m, true),
      queued' = queued.set(m, nextId),
      handing' = handing.set(m, nextId),
      handingOlder' = handingOlder.set(m, handing.get(m)),
      nextId' = nextId + 1,
    } else all {
      sched' = sched, queued' = queued, handing' = handing, handingOlder' = handingOlder, nextId' = nextId,
    },
    tickets' = tickets, parked' = parked, running' = running, open' = open, terminating' = terminating,
    reported' = reported, lostWhileTerminating' = lostWhileTerminating,
  }

  action sendA = send("a")
  action sendB = send("b")

  // A failed child's notice to its guardian: work of no mailbox.
  action notice = all {
    queued.get("g") == 0, handing.get("g") == 0, running != "g",
    queued' = queued.set("g", nextId),
    handing' = handing.set("g", nextId),
    nextId' = nextId + 1,
    handingOlder' = handingOlder, sched' = sched, work' = work, tickets' = tickets, parked' = parked,
    running' = running, open' = open, terminating' = terminating, reported' = reported, withdrawn' = withdrawn,
    lostWhileTerminating' = lostWhileTerminating,
  }

  // The executor takes the ticket.
  action hand(m: str): bool = all {
    handing.get(m) != 0, open,
    tickets' = tickets + 1,
    handing' = handing.set(m, handingOlder.get(m)), handingOlder' = handingOlder.set(m, 0),
    queued' = queued, sched' = sched, work' = work, parked' = parked, running' = running, open' = open,
    terminating' = terminating, nextId' = nextId, reported' = reported, withdrawn' = withdrawn,
    lostWhileTerminating' = lostWhileTerminating,
  }

  action handA = hand("a")
  action handB = hand("b")
  action handG = hand("g")

  // The executor refuses the ticket twice. The refusal is reported. The
  // refused reservation is taken back, and its mailbox set idle, only when it
  // still waits and the termination does not drive the work by hand; else the
  // slot keeps the ticket it is owed.
  action refuse(m: str): bool = {
    val id = handing.get(m)
    val takeBack = m != "g" and not(terminating) and queued.get(m) == id
    all {
      id != 0, not(open),
      if (takeBack) all {
        queued' = queued.set(m, 0), sched' = sched.set(m, false),
        parked' = parked,
      } else all {
        queued' = queued, sched' = sched,
        parked' = parked + 1,
      },
      withdrawn' = if (takeBack) withdrawn.set(m, stillWaits(m, id)) else withdrawn,
      lostWhileTerminating' = (lostWhileTerminating or (terminating and takeBack)),
      handing' = handing.set(m, handingOlder.get(m)), handingOlder' = handingOlder.set(m, 0),
      reported' = reported + 1,
      work' = work, tickets' = tickets, running' = running, open' = open, terminating' = terminating,
      nextId' = nextId,
    }
  }

  action refuseA = refuse("a")
  action refuseB = refuse("b")
  action refuseG = refuse("g")

  // A ticket runs the first task of the list.
  action take = all {
    running == "", tickets > 0, waiting > 0,
    val m = first
    all {
      queued' = queued.set(m, 0),
      tickets' = tickets - 1,
      running' = m,
      work' = if (m == "g") work else work.set(m, 0),
    },
    sched' = sched, handing' = handing, handingOlder' = handingOlder, parked' = parked, open' = open,
    terminating' = terminating, nextId' = nextId, reported' = reported, withdrawn' = withdrawn,
    lostWhileTerminating' = lostWhileTerminating,
  }

  // The run ends. A mailbox that got a message while it ran reserves again;
  // the end of a run hands its ticket over in one step.
  action finish = all {
    running != "",
    val m = running
    val again = m != "g" and work.get(m) > 0
    all {
      running' = "",
      if (again and open) all {
        queued' = queued.set(m, nextId), tickets' = tickets + 1, nextId' = nextId + 1,
        sched' = sched, parked' = parked, reported' = reported, withdrawn' = withdrawn,
      } else if (again and terminating) all {
        queued' = queued.set(m, nextId), tickets' = tickets, nextId' = nextId + 1,
        sched' = sched, parked' = parked + 1, reported' = reported + 1, withdrawn' = withdrawn,
      } else if (again) all {
        queued' = queued, tickets' = tickets, nextId' = nextId + 1,
        sched' = sched.set(m, false), parked' = parked, reported' = reported + 1, withdrawn' = withdrawn.set(m, true),
      } else all {
        queued' = queued, tickets' = tickets, nextId' = nextId,
        sched' = if (m == "g") sched else sched.set(m, false), parked' = parked, reported' = reported,
        withdrawn' = withdrawn,
      },
    },
    work' = work, handing' = handing, handingOlder' = handingOlder, open' = open, terminating' = terminating,
    lostWhileTerminating' = lostWhileTerminating,
  }

  // A kept ticket is handed over again once the list holds more tasks than
  // tickets.
  action unpark = all {
    parked > 0, open, waiting > tickets,
    parked' = parked - 1, tickets' = tickets + 1,
    queued' = queued, sched' = sched, work' = work, handing' = handing, handingOlder' = handingOlder,
    running' = running, open' = open, terminating' = terminating, nextId' = nextId, reported' = reported,
    withdrawn' = withdrawn, lostWhileTerminating' = lostWhileTerminating,
  }

  action setOpen(o: bool): bool = all {
    open != o,
    open' = o,
    queued' = queued, sched' = sched, work' = work, handing' = handing, handingOlder' = handingOlder,
    tickets' = tickets, parked' = parked, running' = running, terminating' = terminating, nextId' = nextId,
    reported' = reported, withdrawn' = withdrawn, lostWhileTerminating' = lostWhileTerminating,
  }

  action closeExecutor = setOpen(false)
  action reopenExecutor = setOpen(true)

  action terminate = all {
    not(terminating),
    terminating' = true,
    queued' = queued, sched' = sched, work' = work, handing' = handing, handingOlder' = handingOlder,
    tickets' = tickets, parked' = parked, running' = running, open' = open, nextId' = nextId,
    reported' = reported, withdrawn' = withdrawn, lostWhileTerminating' = lostWhileTerminating,
  }

  action idle = all {
    queued' = queued, sched' = sched, work' = work, handing' = handing, handingOlder' = handingOlder,
    tickets' = tickets, parked' = parked, running' = running, open' = open, terminating' = terminating,
    nextId' = nextId, reported' = reported, withdrawn' = withdrawn, lostWhileTerminating' = lostWhileTerminating,
  }

  // The notice's actions run only in refusedNoticeKeepsATicketTest: a
  // ticket of no reservation is the case of a mailbox ticket whose run has
  // gone, which the exploration reaches through a and b.
  action step = any {
    sendA, sendB, handA, handB, refuseA, refuseB, take, finish, unpark, closeExecutor, reopenExecutor, terminate,
    idle,
  }

  // Every task that waits has a ticket in the executor, a ticket the slot
  // keeps, or a ticket being handed over.
  val everyTaskHasATicket = waiting <= tickets + parked + inFlight
  // A mailbox with messages and its scheduled bit down is one whose own
  // refused reservation was taken back, as Pekko sets it idle (I15).
  val noStrandedMessage = MAILBOXES.forall(m => (work.get(m) > 0 and not(sched.get(m))) implies withdrawn.get(m))
  // A scheduled mailbox has its run waiting or running.
  val scheduledHasItsRun = MAILBOXES.forall(m => sched.get(m) implies (queued.get(m) != 0 or running == m))
  // The termination of the system finds every run it drives by hand.
  val nothingLostWhileTerminating = not(lostWhileTerminating)

  val invariant = all {
    everyTaskHasATicket, noStrandedMessage, scheduledHasItsRun, nothingLostWhileTerminating,
    tickets >= 0, parked >= 0,
  }

  // The refused reservation of a ran already on b's ticket, and a reserved
  // again: the refusal takes nothing back, and the slot keeps a ticket for b.
  run takenReservationKeepsATicketTest = init.then(sendA).then(sendB).then(handB).then(take).then(sendA).then(finish)
    .then(closeExecutor).then(refuseA)
    .expect(parked == 1 and sched.get("a") and waiting == 2 and invariant)

  // The refused reservation still waits: it is taken back and its mailbox set
  // idle, and a later message reserves it again (I15).
  run refusedReservationIsTakenBackTest = init.then(closeExecutor).then(sendA).then(refuseA).then(reopenExecutor)
    .then(sendA).then(handA)
    .expect(tickets == 1 and sched.get("a") and waiting == 1 and reported == 1 and invariant)

  // A refused ticket for a guardian's notice is kept, handed over again, and
  // runs the notice.
  run refusedNoticeKeepsATicketTest = init.then(closeExecutor).then(notice).then(refuseG).then(reopenExecutor)
    .then(unpark).then(take).then(finish)
    .expect(parked == 0 and tickets == 0 and waiting == 0 and invariant)

  // While the termination drives the work by hand, a refused run stays.
  run refusalWhileTerminatingKeepsTheRunTest = init.then(terminate).then(closeExecutor).then(sendA).then(refuseA)
    .expect(waiting == 1 and sched.get("a") and parked == 1 and invariant)
}
