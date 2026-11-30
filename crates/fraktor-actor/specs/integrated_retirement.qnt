// Two mailbox identities share the dispatch FIFO and completion gate.
// physical counts reservation Arc fields, outstanding counts unfinished retirements.
module integrated_retirement {
  var s: {phase: str, owner: int -> str, fifo: List[int], slot: int -> str,
    physical: int, outstanding: int, pending: int, active: bool, permit: bool, ready: bool, work: str, reentries: int, failures: int, done: int}
  pure val ids = Set(0, 1)
  action init = s' = {phase:"open", owner:ids.mapBy(_=>"idle"), fifo:[],
    slot:ids.mapBy(_=>"slot"), physical:0, outstanding:0, pending:0, active:false, permit:false, ready:true, work:"idle", reentries:0, failures:0, done:0}
  val running = s.phase == "open" or s.phase == "drain"
  action enter = all {s.phase=="open",not(s.permit),s'=s.with("permit",true)}
  // A late sender transfers the refused value and requests a drive in the same section.
  action leave = all {s.permit,s'={...s,permit:false,ready:true,
    pending:if(s.phase=="closing") s.pending+1 else s.pending}}
  action pollWork = all {s.phase=="open",s.work=="idle",s'=s.with("work","poll")}
  action publishWork = all {s.work=="poll",s'=s.with("work",if(running) "fifo" else "retiring")}
  action popWork = all {s.work=="fifo",s'=s.with("work",if(running) "popped" else "retiring")}
  action settleWork = all {Set("popped","retiring").contains(s.work),s'=s.with("work","idle")}
  action internalInput = all {running,s.work=="idle",s'=s.with("work","fifo")}
  action direct(i) = all {running,s.slot.get(i)=="slot",s'=s.with("slot",s.slot.set(i,"direct"))}
  action park(i) = all {running,s.owner.get(i)=="pop",s.slot.get(i)=="direct",
    s'=s.with("owner",s.owner.set(i,"parked"))}
  action returnDirect(i) = all {s.slot.get(i)=="direct",
    s'={...s,slot:s.slot.set(i,if(running) "slot" else "held"),
    owner:s.owner.set(i,if(s.owner.get(i)=="parked") (if(running) "hand" else "retire") else s.owner.get(i))}}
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
  action closeGate = all {running,s'={...s,phase:"closing",ready:not(s.permit)}}
  action detach(i) = all {s.phase=="closing", s.slot.get(i)=="slot", s'=s.with("slot",s.slot.set(i,"held"))}
  action seal = all {s.phase=="closing", not(s.permit),s.ready, ids.forall(i=>s.slot.get(i)!="slot"),
    s'={...s,phase:"sealed",pending:s.pending+2}}
  action dispose(i) = all {s.phase=="sealed", s.slot.get(i)=="held", s'=s.with("slot",s.slot.set(i,"gone"))}
  action claim = all {s.phase=="sealed",s.pending>0, not(s.active),s'={...s,pending:s.pending-1,active:true}}
  action settle = all {s.active,s'=s.with("active",false)}
  // On callback unwind the active work is consumed once, leaving its peer pending.
  action unwindCallback = all {s.active,s'= {...s,active:false,failures:s.failures+1}}
  action reenter = all {s.active,s'=s.with("reentries",s.reentries+1)}
  action finish = all {s.phase=="sealed",s.pending==0,not(s.active),s.outstanding==0,s.work=="idle",
    ids.forall(i=>s.slot.get(i)=="gone"),s.done==0,s'=s.with("done",1)}
  val invariant = and {s.physical==ids.filter(i=>not(Set("idle","ack").contains(s.owner.get(i)))).size(),
    s.outstanding==ids.filter(i=>s.owner.get(i)!="idle").size(),
    ids.forall(i=>(s.slot.get(i)=="lent")==(s.owner.get(i)=="run")),
    s.phase!="sealed" or not(s.permit),
    s.done==0 or (s.work=="idle" and s.physical==0 and s.outstanding==0 and s.phase=="sealed" and not(s.active) and s.pending==0)}
  action step = {nondet i=ids.oneOf()
    any {enter,leave,pollWork,publishWork,popWork,settleWork,internalInput,direct(i),park(i),returnDirect(i),reserve(i),submit(i),pop,take(i),cancel(i),give(i,true),give(i,false),dropArc(i),ack(i),
         drain,closeGate,detach(i),seal,dispose(i),claim,settle,unwindCallback,reenter,finish, all{s.done==1,s'=s}}}
  run fifoTest = init.then(reserve(0)).then(submit(0)).then(reserve(1)).then(submit(1)).then(pop)
    .then(take(0)).then(drain).then(give(0,true)).then(submit(0)).then(pop).then(take(1)).expect(s.physical==2)
  run waitingPermit = init.then(enter).then(closeGate).then(detach(0)).then(detach(1))
  run oldPermitTest = waitingPermit.then(seal).fail()
  run lastSenderTest = waitingPermit.then(leave).then(seal).expect(s.pending==3 and s.ready)
    .then(dispose(0)).then(dispose(1)).then(claim).then(settle).then(claim).then(settle)
    .then(claim).then(settle).then(finish).expect(s.done==1)
  run externalDrainTest = init.then(drain).then(enter).fail()
  run internalDrainTest = init.then(drain).then(internalInput).then(popWork).expect(s.work=="popped")
  run busy = init.then(direct(0)).then(reserve(0)).then(submit(0)).then(pop).then(park(0))
  run busyReturnTest = busy.then(returnDirect(0)).then(submit(0)).then(pop).then(take(0)).expect(s.physical==1)
  run busyCloseTest = busy.then(closeGate).then(returnDirect(0)).then(dropArc(0)).then(ack(0)).expect(s.slot.get(0)=="held")
  run directOnly = init.then(direct(0)).then(closeGate).then(detach(1)).then(seal).then(dispose(1))
    .then(claim).then(settle).then(claim).then(settle)
  run directOnlyTest = directOnly.then(finish).fail()
  run pendingWork = init.then(pollWork).then(publishWork).then(popWork).then(closeGate).then(detach(0))
    .then(detach(1)).then(seal).then(dispose(0)).then(dispose(1)).then(claim).then(settle).then(claim).then(settle)
  run poppedWorkTest = pendingWork.then(finish).fail()
  run latePollTest = init.then(pollWork).then(closeGate).then(publishWork).expect(s.work=="retiring")
  run rejectionTest = init.then(reserve(0)).then(closeGate).then(submit(0)).then(dropArc(0)).then(ack(0)).expect(invariant)
  run borrowed = init.then(reserve(0)).then(submit(0)).then(pop).then(take(0)).then(closeGate).then(detach(1)).then(seal)
  run closedReturnTest = borrowed.then(give(0,false)).expect(s.slot.get(0)=="held")
  run beforeAck = borrowed.then(give(0,false)).then(dispose(0)).then(dispose(1)).then(claim).then(reenter)
    .then(unwindCallback).then(claim).then(settle).expect(s.failures==1 and s.reentries==1)
  run activeLast = borrowed.then(give(0,false)).then(dropArc(0)).then(ack(0)).then(dispose(0)).then(dispose(1)).then(claim).then(settle).then(claim)
  run activeFinishTest = activeLast.then(finish).fail()
  run earlyFinishTest = beforeAck.then(finish).fail()
  run callbackTest = beforeAck.then(dropArc(0)).then(ack(0)).then(finish).expect(s.done==1 and invariant)
}
