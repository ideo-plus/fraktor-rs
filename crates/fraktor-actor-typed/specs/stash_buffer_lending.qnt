// How the typed StashBuffer lends a message out while it is read (#1312).
//
// Pekko v2.0.0's `StashBufferImpl` (`head`, `foreach`, `exists`) reads the
// value of a node in place on the actor's single thread, and the reader may
// use the same buffer. fraktor's buffer is shared by handles and a message
// only has to be `Send`, so a reader takes the message out of the buffer under
// the buffer's lock, reads it with no lock held, and puts it back. This model
// keeps only that loan; the order and the counts of `unstash` are the model
// `stash_buffer.qnt`.
//
// A read walks the buffer from the head, lending each message in turn, as
// `exists` does, so reading the message at position `i` fails when any
// message at a position up to `i` is lent out. Taking the head fails when the
// head is lent out. A failed read or take changes nothing; the reader gets a
// panic that names the position. A read nested in another read returns first,
// so the loans form a stack. `clear` removes the lent messages too; a message
// whose entry is gone when it comes back is dropped, as the clear meant.
module stash_buffer_lending {
  pure val Capacity = 3
  pure val MaxId = 5

  type Entry = { id: int, lent: bool }

  var entries: List[Entry]
  // The ids lent out, the innermost read last.
  var loans: List[int]
  var delivered: List[int]
  var cleared: Set[int]
  var nextId: int
  var failures: int

  pure def ids(list: List[Entry]): List[int] = list.foldl([], (acc, entry) => acc.append(entry.id))
  pure def setOf(list: List[int]): Set[int] = list.foldl(Set(), (acc, id) => acc.union(Set(id)))
  pure def anyLentUpTo(list: List[Entry], position: int): bool =
    0.to(Capacity - 1).exists(i => i <= position and i < list.length() and list[i].lent)
  pure def withLent(list: List[Entry], id: int, lent: bool): List[Entry] =
    list.foldl([], (acc, entry) => acc.append(if (entry.id == id) { ...entry, lent: lent } else entry))

  action keepRest = all { delivered' = delivered, cleared' = cleared, nextId' = nextId }

  action init = all {
    entries' = [],
    loans' = [],
    delivered' = [],
    cleared' = Set(),
    nextId' = 1,
    failures' = 0,
  }

  action stash = all {
    nextId <= MaxId,
    entries.length() < Capacity,
    entries' = entries.append({ id: nextId, lent: false }),
    nextId' = nextId + 1,
    loans' = loans,
    delivered' = delivered,
    cleared' = cleared,
    failures' = failures,
  }

  // Reads the message at `position` and keeps it lent out until `giveBack`.
  action lend(position: int): bool = all {
    position < entries.length(),
    if (anyLentUpTo(entries, position)) all {
      entries' = entries,
      loans' = loans,
      failures' = failures + 1,
    } else all {
      entries' = withLent(entries, entries[position].id, true),
      loans' = loans.append(entries[position].id),
      failures' = failures,
    },
    keepRest,
  }

  // The innermost read returns its message.
  action giveBack = all {
    loans.length() > 0,
    val id = loans[loans.length() - 1]
    all {
      entries' = withLent(entries, id, false),
      loans' = loans.slice(0, loans.length() - 1),
    },
    failures' = failures,
    keepRest,
  }

  // Takes the head as `unstash` does.
  action takeHead = all {
    entries.length() > 0,
    if (entries[0].lent) all {
      entries' = entries,
      delivered' = delivered,
      failures' = failures + 1,
    } else all {
      entries' = entries.slice(1, entries.length()),
      delivered' = delivered.append(entries[0].id),
      failures' = failures,
    },
    loans' = loans,
    cleared' = cleared,
    nextId' = nextId,
  }

  action clear = all {
    entries' = [],
    cleared' = cleared.union(setOf(ids(entries))),
    loans' = loans,
    delivered' = delivered,
    nextId' = nextId,
    failures' = failures,
  }

  // Negative-control bug actions (#1885).
  action takeHeadBugRemovesLentHead = all {
    entries.length() > 0,
    entries[0].lent,
    entries' = entries.slice(1, entries.length()),
    delivered' = delivered,
    failures' = failures + 1,
    loans' = loans,
    cleared' = cleared,
    nextId' = nextId,
  }

  action lendBugWithoutMarking(position: int): bool = all {
    position < entries.length(),
    not(anyLentUpTo(entries, position)),
    entries' = entries,
    loans' = loans.append(entries[position].id),
    failures' = failures,
    keepRest,
  }

  action takeHeadBugDeliversLentHead = all {
    entries.length() > 0,
    entries[0].lent,
    entries' = entries.slice(1, entries.length()),
    delivered' = delivered.append(entries[0].id),
    failures' = failures,
    loans' = loans,
    cleared' = cleared,
    nextId' = nextId,
  }

  action step = any {
    stash,
    nondet position = 0.to(Capacity - 1).oneOf()
    lend(position),
    giveBack,
    takeHead,
    clear,
  }

  // Every message stashed is in the buffer, was taken, or was cleared.
  val noMessageLost = 1.to(MaxId).forall(id =>
    id >= nextId or setOf(ids(entries)).contains(id) or setOf(delivered).contains(id) or cleared.contains(id))
  // A message is marked lent exactly while a read holds it.
  val lentWhileLoaned = entries.foldl(true, (ok, entry) => ok and (entry.lent == setOf(loans).contains(entry.id)))
  val takenNeverLent = delivered.foldl(true, (ok, id) => ok and not(setOf(loans).contains(id)))
  val invariant = noMessageLost and lentWhileLoaned and takenNeverLent

  // Taking the head while it is read fails and keeps it; it is taken after
  // the read returns.
  run takeLentHeadTest =
    init
      .then(stash).then(stash)
      .then(lend(0))
      .then(takeHead)
      .then(giveBack)
      .then(takeHead)
      .expect(ids(entries) == [2] and delivered == [1] and failures == 1)

  // Reading the same message again while it is read fails.
  run lendAgainTest =
    init
      .then(stash)
      .then(lend(0))
      .then(lend(0))
      .then(giveBack)
      .expect(ids(entries) == [1] and loans == [] and failures == 1)

  // A read of a later message walks past the lent head and fails; a read of
  // an earlier message while a later one is lent succeeds, and the earlier
  // message can be read again as soon as that read returns.
  run nestedReadsTest =
    init
      .then(stash).then(stash)
      .then(lend(0))
      .then(lend(1))
      .then(giveBack)
      .then(lend(1))
      .then(lend(0))
      .then(giveBack)
      .then(lend(0))
      .then(giveBack)
      .then(giveBack)
      .expect(ids(entries) == [1, 2] and loans == [] and failures == 1)

  // A clear during a read removes the lent message, and it is dropped when it
  // comes back.
  run clearWhileLentTest =
    init
      .then(stash).then(stash)
      .then(lend(0))
      .then(clear)
      .then(giveBack)
      .expect(entries == [] and cleared == Set(1, 2) and failures == 0)

  // The head is taken while a later message is read, and the later message
  // comes back in place.
  run takeHeadWhileLaterLentTest =
    init
      .then(stash).then(stash)
      .then(lend(1))
      .then(takeHead)
      .then(stash)
      .then(giveBack)
      .expect(ids(entries) == [2, 3] and delivered == [1] and failures == 0)

  // Negative control: removing a lent head before refusing loses the message.
  run bugTakeHeadRemovesLentHeadTest =
    init
      .then(stash).then(stash)
      .then(lend(0))
      .then(takeHeadBugRemovesLentHead)
      .expect(not(noMessageLost) and not(invariant))

  // Negative control: lending without marking breaks lentWhileLoaned.
  run bugLendWithoutMarkingTest =
    init
      .then(stash)
      .then(lendBugWithoutMarking(0))
      .expect(not(lentWhileLoaned) and not(invariant))

  // Negative control: delivering a lent head while loaned breaks takenNeverLent.
  run bugTakeHeadDeliversLentHeadTest =
    init
      .then(stash).then(stash)
      .then(lend(0))
      .then(takeHeadBugDeliversLentHead)
      .expect(not(takenNeverLent) and not(invariant))
}
