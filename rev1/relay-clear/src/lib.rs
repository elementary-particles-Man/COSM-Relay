#![forbid(unsafe_code)]
//! Logical CLEAR contract only. Production IPC wire/authentication remains external.
use relay_core::{valid_name, Error as CoreError};
use std::{collections::{BTreeMap, BTreeSet, VecDeque}, sync::Arc};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogId(Vec<u8>);
impl LogId {
    pub fn mcp(endpoint:&str)->Result<Self,CoreError>{
        if !valid_name(endpoint){return Err(CoreError::InvalidEndpoint)}
        let mut b=vec![1];b.extend((endpoint.len() as u32).to_be_bytes());b.extend(endpoint.as_bytes());Ok(Self(b))
    }
    pub fn bytes(&self)->&[u8]{&self.0}
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Status {pub instance:[u8;16],pub generation:u64,pub ready:bool}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Operation {
    pub instance:[u8;16],pub log:LogId,pub service:String,pub expected_generation:u64,
    pub operation_id:[u8;16],pub bytes:Arc<[u8]>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Receipt {
    pub instance:[u8;16],pub log:LogId,pub service:String,pub operation_id:[u8;16],
    pub expected_generation:u64,pub generation:u64,pub added_bytes:u64,pub durable:bool,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reply {
    Committed(Receipt), AlreadyCommitted(Receipt), UnknownCommit, Unknown,
    Stale, BusyNotExecuted, AuthFailure, IntegrityFailure, InstanceChanged,
}
/// Only an adapter that independently authenticates its CLEAR peer may implement
/// this production boundary. It must not invent durable receipts from network ACKs.
pub trait Clear {
    fn status(&mut self,log:&LogId)->std::result::Result<Status,Reply>;
    fn append(&mut self,op:&Operation)->Reply;
    fn receipt(&mut self,log:&LogId,operation:[u8;16])->Reply;
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase { Buffered, Prepared, InFlight, Uncertain, Blocked }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome { Idle, Waiting, Committed { bytes:usize, records:usize, new_append:bool }, Blocked }
struct Lane {
    id:LogId, endpoint:String, service:String, status:Option<Status>, phase:Phase,
    queue:VecDeque<Arc<[u8]>>, pending:Option<(Operation,usize)>,
    blocked:bool, last_retry:u64, used_operations:BTreeSet<[u8;16]>,
}
impl Lane {
    fn new(endpoint:&str,service:&str)->Result<Self,CoreError>{
        Ok(Self{id:LogId::mcp(endpoint)?,endpoint:endpoint.into(),service:service.into(),status:None,
            phase:Phase::Buffered,queue:VecDeque::new(),pending:None,blocked:false,last_retry:0,used_operations:BTreeSet::new()})
    }
    fn reply(&mut self,r:Reply)->Outcome {
        let Some((p,n))=self.pending.as_ref() else {self.blocked=true;self.phase=Phase::Blocked;return Outcome::Blocked};
        match r {
            Reply::Committed(ref receipt)|Reply::AlreadyCommitted(ref receipt) => {
                let matches = receipt.instance==p.instance && receipt.log==p.log && receipt.service==p.service
                    && receipt.operation_id==p.operation_id && receipt.expected_generation==p.expected_generation
                    && p.expected_generation.checked_add(1)==Some(receipt.generation)
                    && u64::try_from(p.bytes.len()).ok()==Some(receipt.added_bytes) && receipt.durable;
                if !matches {self.blocked=true;self.phase=Phase::Blocked;return Outcome::Blocked}
                let bytes=p.bytes.len();let n=*n;
                self.status=Some(Status{instance:p.instance,generation:receipt.generation,ready:true});
                self.pending=None;
                for _ in 0..n {self.queue.pop_front();}
                self.phase=Phase::Buffered;
                Outcome::Committed{bytes,records:n,new_append:matches!(r,Reply::Committed(_))}
            }
            Reply::UnknownCommit|Reply::Unknown => {self.phase=Phase::Uncertain;Outcome::Waiting}
            Reply::BusyNotExecuted if self.phase==Phase::InFlight => {self.phase=Phase::Prepared;Outcome::Waiting}
            Reply::BusyNotExecuted => {self.phase=Phase::Uncertain;Outcome::Waiting}
            _=>{self.blocked=true;self.phase=Phase::Blocked;Outcome::Blocked}
        }
    }
    fn step<C:Clear>(&mut self,clear:&mut C,operation_id:Option<[u8;16]>,now:u64,batch_bytes:usize,batch_count:usize)->Outcome{
        if self.blocked{return Outcome::Blocked}
        if self.queue.is_empty(){return Outcome::Idle}
        // One outstanding operation per log. Time is external input (milliseconds).
        if self.pending.is_some() {
            if now.saturating_sub(self.last_retry)<100{return Outcome::Waiting}
            self.last_retry=now;
            let op=&self.pending.as_ref().expect("pending").0;
            let r=if self.phase==Phase::Uncertain {
                match clear.status(&op.log) {
                    Ok(s) if s.instance!=op.instance=>Reply::InstanceChanged,
                    Ok(_) => clear.receipt(&op.log,op.operation_id),
                    Err(Reply::AuthFailure)=>Reply::AuthFailure,
                    Err(Reply::IntegrityFailure)=>Reply::IntegrityFailure,
                    Err(Reply::InstanceChanged)=>Reply::InstanceChanged,
                    Err(_)=>return Outcome::Waiting,
                }
            } else if self.phase==Phase::Prepared {
                // Revalidate the instance before retrying a definitively unexecuted operation.
                match clear.status(&op.log) {
                    Ok(s) if s.instance==op.instance && s.generation==op.expected_generation && s.ready=>{
                        self.phase=Phase::InFlight;clear.append(op)
                    }
                    Ok(s) if s.instance!=op.instance=>Reply::InstanceChanged,
                    Ok(s) if s.generation!=op.expected_generation=>Reply::Stale,
                    _=>return Outcome::Waiting,
                }
            } else {return Outcome::Waiting};
            return self.reply(r)
        }
        let status=match clear.status(&self.id) {
            Ok(s)=>s,
            Err(Reply::AuthFailure|Reply::IntegrityFailure|Reply::InstanceChanged|Reply::Stale)=>{
                self.blocked=true;self.phase=Phase::Blocked;return Outcome::Blocked
            }
            Err(_)=>return Outcome::Waiting,
        };
        if let Some(previous)=&self.status {
            if previous.instance!=status.instance||previous.generation!=status.generation {
                self.blocked=true;self.phase=Phase::Blocked;return Outcome::Blocked
            }
        }
        if !status.ready || status.generation==u64::MAX{return Outcome::Waiting}
        let Some(operation_id)=operation_id else{return Outcome::Waiting};
        // Never associate a known operation ID with different bytes. Fixed
        // history bound stops this candidate rather than evicting IDs silently.
        if self.used_operations.len()>=4096 || !self.used_operations.insert(operation_id) {
            self.blocked=true;self.phase=Phase::Blocked;return Outcome::Blocked
        }
        // Retain original FIFO records until a matching durable receipt.
        let mut bytes=Vec::new();let mut n=0;
        for r in self.queue.iter().take(batch_count.max(1)) {
            if n>0 && bytes.len().saturating_add(r.len())>batch_bytes {break}
            bytes.extend(r.iter().copied());n+=1;
        }
        let op=Operation{instance:status.instance,log:self.id.clone(),service:self.service.clone(),
            expected_generation:status.generation,operation_id,bytes:Arc::from(bytes)};
        self.status=Some(status);self.pending=Some((op,n));self.phase=Phase::Prepared;
        self.last_retry=now;self.phase=Phase::InFlight;
        let r=clear.append(&self.pending.as_ref().expect("pending").0);self.reply(r)
    }
}
/// Bounded FIFO records. Budget includes a second copy reserved for batch assembly.
pub struct Spool {
    lanes:BTreeMap<String,Lane>, order:Vec<String>,cursor:usize, bytes:usize, count:usize,
    max_bytes:usize,max_count:usize,max_lanes:usize,batch_bytes:usize,batch_count:usize,
}
impl Spool {
    pub fn new(max_bytes:usize,max_count:usize,max_lanes:usize,batch_bytes:usize,batch_count:usize)->Self{
        Self{lanes:BTreeMap::new(),order:Vec::new(),cursor:0,bytes:0,count:0,max_bytes,max_count,max_lanes,batch_bytes,batch_count}
    }
    pub fn usage(&self)->(usize,usize){(self.bytes,self.count)}
    pub fn can_accept(&self,bytes:usize,count:usize)->bool{
        bytes.checked_mul(2).and_then(|b|self.bytes.checked_mul(2)?.checked_add(b)).map(|b|b<=self.max_bytes).unwrap_or(false)
        && self.count.checked_add(count).map(|v|v<=self.max_count).unwrap_or(false)
    }
    pub fn enqueue(&mut self,endpoint:&str,service:&str,encoded:Arc<[u8]>)->Result<(),CoreError>{
        let (record,len)=relay_core::Record::decode(&encoded)?;
        if len!=encoded.len() || record.endpoint!=endpoint{return Err(CoreError::InvalidRecord)}
        if !self.can_accept(encoded.len(),1){return Err(CoreError::Capacity)}
        if !self.lanes.contains_key(endpoint){
            if self.lanes.len()>=self.max_lanes{return Err(CoreError::Capacity)}
            let lane=Lane::new(endpoint,service)?;self.lanes.insert(endpoint.into(),lane);self.order.push(endpoint.into());
        }
        let lane=self.lanes.get_mut(endpoint).expect("lane");
        if lane.service!=service{return Err(CoreError::BadState)}
        self.bytes+=encoded.len();self.count+=1;lane.queue.push_back(encoded);Ok(())
    }
    pub fn tick<C:Clear>(&mut self,clear:&mut C,fresh_id:Option<[u8;16]>,now:u64)->Option<(String,Outcome)>{
        if self.order.is_empty(){return None}
        let index=self.cursor;self.cursor=(index+1)%self.order.len();
        let endpoint=self.order[index].clone();
        let lane=self.lanes.get_mut(&endpoint).expect("lane");
        debug_assert_eq!(lane.endpoint,endpoint);
        let outcome=lane.step(clear,fresh_id,now,self.batch_bytes,self.batch_count);
        if let Outcome::Committed{bytes,records,..}=outcome {self.bytes-=bytes;self.count-=records}
        Some((endpoint,outcome))
    }
    pub fn phase(&self,endpoint:&str)->Option<Phase>{self.lanes.get(endpoint).map(|l|l.phase)}
    pub fn is_drained(&self)->bool{self.count==0}
}
