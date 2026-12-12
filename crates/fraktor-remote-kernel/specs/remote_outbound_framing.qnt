// SPDX-License-Identifier: Apache-2.0
module remote_outbound_framing {
  // Codecs.scala:153-175,189-209; ArteryTcpTransport.scala:184-192.
  // A write is either the connection header or a frame whose size excludes its length prefix.
  type Write = Header(int) | Frame(int)
  type Connection = { lane: int, attempts: int, dropped: int, writes: List[Write] }
  var outbound: Connection

  // Small configured limits exercise the same inclusive boundaries as the transport defaults.
  pure def limit(lane: int): int = if (lane == 3) 39 else 37
  action openLane(lane: int): bool = outbound' = { lane: lane, attempts: 0, dropped: 0, writes: List() }
  action init = openLane(2)

  action pushWith(frameBytes: int, checkLimit: bool): bool = {
    val a = { ...outbound, attempts: outbound.attempts + 1 }
    val prefix = if (a.writes.length() == 0) List(Header(a.lane)) else a.writes
    outbound' = if (checkLimit and frameBytes > limit(a.lane)) { ...a, dropped: a.dropped + 1 }
      else { ...a, writes: prefix.append(Frame(frameBytes)) }
  }

  action push(frameBytes: int): bool = pushWith(frameBytes, true)
  action step = {
    nondet lane = Set(1, 2, 3).oneOf()
    nondet frameBytes = Set(35, 37, 38, 39, 40).oneOf()
    any { openLane(lane), push(frameBytes) }
  }

  val headerPrecedesFrames =
    outbound.writes.length() == 0 or (
      outbound.writes.length() >= 2 and outbound.writes.indices().forall(i =>
        match outbound.writes.nth(i) {
          | Header(lane) => i == 0 and lane == outbound.lane
          | Frame(_) => i > 0
        })
    )
  val framesFitLane = outbound.writes.indices().forall(i =>
    match outbound.writes.nth(i) {
      | Header(_) => true
      | Frame(frameBytes) => frameBytes <= limit(outbound.lane)
    })
  val oneResultPerMessage = outbound.attempts == outbound.dropped +
    (if (outbound.writes.length() == 0) 0 else outbound.writes.length() - 1)
  val invariant = and { headerPrecedesFrames, framesFitLane, oneResultPerMessage }
  action mutantOversizeStep = any { step, pushWith(40, false) }

  run outboundLimitAndContinuationTest =
    init.then(push(38)).expect(outbound.dropped == 1 and outbound.writes == List())
      .then(push(37)).then(push(38)).then(push(35))
      .expect(outbound.dropped == 2 and outbound.writes == List(Header(2), Frame(37), Frame(35)))
      .then(openLane(1)).then(push(38)).then(push(37))
      .expect(outbound.dropped == 1 and outbound.writes == List(Header(1), Frame(37)))
      .then(openLane(3)).then(push(40)).then(push(39)).then(push(38))
      .expect(outbound.dropped == 1 and outbound.writes == List(Header(3), Frame(39), Frame(38)))

  run bugWriteOversizeFrameTest =
    init.then(pushWith(38, false)).expect(not(framesFitLane) and outbound.dropped == 0)
}
