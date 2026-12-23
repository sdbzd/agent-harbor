use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
#[derive(Debug,Clone,Copy,PartialEq,Eq)]
enum Mode { Serving, Draining(u64,Instant), Committed }
#[derive(Debug,Clone,Copy,PartialEq,Eq)] pub enum Finish { Busy, Stale, Committed }
struct State { mode:Mode, active:usize, last:u64 }
pub struct Gate(Mutex<State>);
pub struct Lease(Arc<Gate>);
impl Gate {
 pub fn new()->Arc<Self> {Arc::new(Self(Mutex::new(State{mode:Mode::Serving,active:0,last:0})))}
 fn normalize(s:&mut State, now:Instant) {
  if matches!(s.mode,Mode::Draining(_,until) if now>=until){s.mode=Mode::Serving}
 }
 pub fn enter(self:&Arc<Self>, now:Instant)->Option<Arc<Lease>> {
  let mut s=self.0.lock().unwrap();Self::normalize(&mut s,now);
  if s.mode!=Mode::Serving{return None}
  s.active=s.active.checked_add(1).unwrap();Some(Arc::new(Lease(self.clone())))
 }
 pub fn prepare(&self,now:Instant,timeout:Duration)->Option<u64>{
  let mut s=self.0.lock().unwrap();Self::normalize(&mut s,now);
  if s.mode!=Mode::Serving||timeout.is_zero(){return None}
  let expiry=now.checked_add(timeout)?;s.last=s.last.checked_add(1)?;
  let id=s.last;s.mode=Mode::Draining(id,expiry);Some(id)
 }
 pub fn cancel(&self,id:u64,now:Instant)->bool {
  let mut s=self.0.lock().unwrap();Self::normalize(&mut s,now);
  if matches!(s.mode,Mode::Draining(e,_) if e==id){s.mode=Mode::Serving;true}else{false}
 }
 pub fn commit(&self,id:u64,now:Instant)->Finish {
  let mut s=self.0.lock().unwrap();Self::normalize(&mut s,now);
  if !matches!(s.mode,Mode::Draining(e,_) if e==id){return Finish::Stale}
  if s.active!=0{return Finish::Busy}
  s.mode=Mode::Committed;Finish::Committed
 }
}
impl Drop for Lease {
 fn drop(&mut self){let mut s=self.0.0.lock().unwrap();s.active-=1;}
}
#[cfg(test)] mod tests{
use super::*;
use std::sync::Barrier;
fn ttl()->Duration{Duration::from_secs(5)}
#[test] fn drain_waits_for_response_owner(){
 let g=Gate::new();let n=Instant::now();let body=g.enter(n).unwrap();
 let id=g.prepare(n,ttl()).unwrap();assert!(g.enter(n).is_none());
 assert_eq!(g.commit(id,n),Finish::Busy);
 drop(body);assert_eq!(g.commit(id,n),Finish::Committed);
 assert!(g.enter(n).is_none());assert!(!g.cancel(id,n));
}
#[test] fn detached_relay_must_release_last_owner(){
 let g=Gate::new();let n=Instant::now();
 let response=g.enter(n).unwrap();let relay=response.clone();
 let id=g.prepare(n,ttl()).unwrap();
 drop(response);assert_eq!(g.commit(id,n),Finish::Busy);
 drop(relay);assert_eq!(g.commit(id,n),Finish::Committed);
}
#[test] fn cancel_and_rearm_rejects_stale_commands(){
 let g=Gate::new();let n=Instant::now();let id=g.prepare(n,ttl()).unwrap();
 assert!(g.cancel(id,n));let inflight=g.enter(n).unwrap();
 let current=g.prepare(n,ttl()).unwrap();assert_ne!(id,current);
 assert!(!g.cancel(id,n));assert_eq!(g.commit(id,n),Finish::Stale);
 assert_eq!(g.commit(current,n),Finish::Busy);
 drop(inflight);assert_eq!(g.commit(current,n),Finish::Committed);
}
#[test] fn deadline_reopens_without_controller_and_commit_cant_race_it(){
 let g=Gate::new();let n=Instant::now();let id=g.prepare(n,ttl()).unwrap();
 let later=n+ttl();assert_eq!(g.commit(id,later),Finish::Stale);
 let body=g.enter(later).unwrap();assert!(g.prepare(later,ttl()).is_some());drop(body);
}
#[test] fn zero_duration_is_noop(){
 let g=Gate::new();let n=Instant::now();assert!(g.prepare(n,Duration::ZERO).is_none()); assert!(g.enter(n).is_some());
}
#[test] fn prepare_races_admission_many_times(){
 for _ in 0..512 {
  let g=Gate::new();let barrier=Arc::new(Barrier::new(2));let t=barrier.clone();let other=g.clone();let n=Instant::now();
  let h=std::thread::spawn(move||{t.wait();other.enter(n)});
  barrier.wait();let id=g.prepare(n,ttl()).unwrap();let held=h.join().unwrap();
  assert!(g.enter(n).is_none());
  if held.is_some(){assert_eq!(g.commit(id,n),Finish::Busy)}
  drop(held);assert_eq!(g.commit(id,n),Finish::Committed);
 }
}
#[test] fn cancel_races_commit_many_times(){
 for _ in 0..512{
  let g=Gate::new();let n=Instant::now();let id=g.prepare(n,ttl()).unwrap();
  let barrier=Arc::new(Barrier::new(2));let t=barrier.clone();let other=g.clone();
  let h=std::thread::spawn(move||{t.wait();other.cancel(id,n)});
  barrier.wait();let terminal=g.commit(id,n);let canceled=h.join().unwrap();
  assert_eq!(terminal,if canceled{Finish::Stale}else{Finish::Committed});
  assert_eq!(g.enter(n).is_some(),canceled);
 }
}
}

