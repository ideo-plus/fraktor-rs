// One named child under a parent whose startup hook may reenter.
// Generation numbers distinguish stale cleanup and old timeout writers.
module integrated_hook {
  var s: {open:bool, name:int, next:int, hook:bool, locked:bool,
    caller:int, cellTimeout:int, handleTimeout:int, queued:bool, observed:int}
  action init = s'={open:true,name:0,next:1,hook:false,locked:false,
    caller:0,cellTimeout:0,handleTimeout:0,queued:false,observed:0}
  action beginHook = all {not(s.hook),not(s.locked),s'=s.with("hook",true)}
  action reserve = all {s.open,not(s.locked),s.name==0,
    s'={...s,name:s.next,next:s.next+1,cellTimeout:0,handleTimeout:0,queued:false,observed:0}}
  action release(g) = all {s.name==g,g>0,s.caller==0,s'=s.with("name",0)}
  action take(t) = all {s.name>0,s.caller==0,s.open,s'=s.with("caller",t)}
  action transfer = all {s.caller==1,s'=s.with("caller",2)}
  action write(t,v) = all {s.caller==t,t>0,s'={...s,cellTimeout:v,handleTimeout:v}}
  action give(t) = all {s.caller==t,t>0,s'=s.with("caller",0)}
  action enqueue23 = all {s.open,s.name>0,not(s.queued),s'=s.with("queued",true)}
  action deliver23 = all {s.queued,s.caller==0,s.open,
    s'={...s,queued:false,cellTimeout:23,handleTimeout:23}}
  action getter = all {s.name>0,s'=s.with("observed",s.handleTimeout)}
  action close = all {s.open,s'=s.with("open",false)}
  val invariant = s.cellTimeout==s.handleTimeout and (not(s.hook) or not(s.locked))
  action step = any {beginHook,reserve,release(1),release(2),take(1),transfer,write(2,41),
    write(2,0),give(1),give(2),enqueue23,deliver23,getter,close,s'=s}
  run hookTest = init.then(beginHook).then(reserve).expect(s.name==1)
  run sameNameTest = hookTest.then(reserve).fail()
  run staleReleaseTest = hookTest.then(release(1)).then(reserve).then(release(1)).fail()
  run timeoutTest = hookTest.then(take(1)).then(transfer).then(write(2,41))
    .expect(s.handleTimeout==41).then(write(2,0)).then(give(2)).expect(s.handleTimeout==0)
  run noProbeTest = hookTest.then(enqueue23).then(take(1)).then(write(1,41)).then(give(1))
    .then(getter).expect(s.observed==41 and s.queued).then(deliver23).then(getter).expect(s.observed==23)
  run oldThreadTest = hookTest.then(take(1)).then(transfer).then(write(1,41)).fail()
}
