// Two mailbox identities share the dispatch FIFO and completion gate.
// physical counts reservation Arc fields, outstanding counts unfinished retirements.
module integrated_retirement {
  var s: {phase: str, owner: int -> str, fifo: List[int], slot: int -> str,
    physical: int, outstanding: int, pending: int, active: bool, failures: int, done: int}
  pure val ids = Set(0, 1)
  action init = s' = {phase:"open", owner:ids.mapBy(_=>"idle"), fifo:[],
    slot:ids.mapBy(_=>"slot"), physical:0, outstanding:0, pending:0, active:false, failures:0, done:0}
  val running = s.phase == "open" or s.phase == "drain"
  action reserve(i) = all {running, s.owner.get(i) == "idle",
    s' = {...s, owner:s.owner.set(i,"hand"), physical:s.physical+1, outstanding:s.outstanding+1}}
  action submit(i) = all {s.owner.get(i) == "hand",
    s' = if(running) {...s, fifo:s.fifo.append(i), owner:s.owner.set(i,"queue")}
         else s.with("owner",s.owner.set(i,"retire"))}
  action pop = all {s.fifo.length()>0, s' = {...s, fifo:s.fifo.tail(),
    owner:s.owner.set(s.fifo.head(),if(running) "pop" else "retire")}}
  action take(i) = all {running, s.owner.get(i)=="pop", s.slot.get(i)=="slot",
    s' = {...s, owner:s.owner.set(i,"run"), slot:s.slot.set(i,"lent")}}
  action cancel(i) = all {not(running), s.owner.get(i)=="pop", s'=s.with("owner",s.owner.set(i,"retire"))}
  action give(i, again) = all {s.owner.get(i)=="run",
    s' = {...s, owner:s.owner.set(i,if(again and running) "hand" else "retire"),
    slot:s.slot.set(i,if(running) "slot" else "held")}}
  action dropArc(i) = all {s.owner.get(i)=="retire", s'= {...s,
    owner:s.owner.set(i,"ack"), physical:s.physical-1}}
  action ack(i) = all {s.owner.get(i)=="ack", s'= {...s,
    owner:s.owner.set(i,"idle"), outstanding:s.outstanding-1}}
  action drain = all {s.phase=="open", s'=s.with("phase","drain")}
  action closeGate = all {running,s'=s.with("phase","closing")}
  action detach(i) = all {s.phase=="closing", s.slot.get(i)=="slot", s'=s.with("slot",s.slot.set(i,"held"))}
  action seal = all {s.phase=="closing", ids.forall(i=>s.slot.get(i)!="slot"),
    s'={...s,phase:"sealed",pending:2}}
  action dispose(i) = all {s.phase=="sealed", s.slot.get(i)=="held", s'=s.with("slot",s.slot.set(i,"gone"))}
  action claim = all {s.pending>0, not(s.active),s'={...s,pending:s.pending-1,active:true}}
  action settle = all {s.active,s'=s.with("active",false)}
  // On callback unwind the active work is consumed once, leaving its peer pending.
  action unwindCallback = all {s.active,s'= {...s,active:false,failures:s.failures+1}}
  action reenter = all {s.active,s'=s}
  action finish = all {s.phase=="sealed",s.pending==0,not(s.active),s.outstanding==0,
    ids.forall(i=>s.slot.get(i)=="gone"),s.done==0,s'=s.with("done",1)}
  val invariant = and {s.physical==ids.filter(i=>not(Set("idle","ack").contains(s.owner.get(i)))).size(),
    s.outstanding==ids.filter(i=>s.owner.get(i)!="idle").size(),
    ids.forall(i=>(s.slot.get(i)=="lent")==(s.owner.get(i)=="run")),
    s.done==0 or (s.physical==0 and s.outstanding==0 and s.phase=="sealed" and not(s.active) and s.pending==0)}
  action step = {nondet i=ids.oneOf()
    any {reserve(i),submit(i),pop,take(i),cancel(i),give(i,true),give(i,false),dropArc(i),ack(i),
         drain,closeGate,detach(i),seal,dispose(i),claim,settle,unwindCallback,reenter,finish, all{s.done==1,s'=s}}}
  run fifoTest = init.then(reserve(0)).then(submit(0)).then(reserve(1)).then(submit(1)).then(pop)
    .then(take(0)).then(drain).then(give(0,true)).then(submit(0)).then(pop).then(take(1)).expect(s.physical==2)
  run rejectionTest = init.then(reserve(0)).then(closeGate).then(submit(0)).then(dropArc(0)).then(ack(0)).expect(invariant)
  run borrowed = init.then(reserve(0)).then(submit(0)).then(pop).then(take(0)).then(closeGate).then(detach(1)).then(seal)
  run closedReturnTest = borrowed.then(give(0,false)).expect(s.slot.get(0)=="held")
  run beforeAck = borrowed.then(give(0,false)).then(dispose(0)).then(dispose(1)).then(claim).then(reenter)
    .then(unwindCallback).then(claim).then(settle).expect(s.failures==1)
  run activeLast = borrowed.then(give(0,false)).then(dropArc(0)).then(ack(0)).then(dispose(0)).then(dispose(1)).then(claim).then(settle).then(claim)
  run activeFinishTest = activeLast.then(finish).fail()
  run earlyFinishTest = beforeAck.then(finish).fail()
  run callbackTest = beforeAck.then(dropArc(0)).then(ack(0)).then(finish).expect(s.done==1 and invariant)
}
