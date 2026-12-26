#![forbid(unsafe_code)]
//! Deterministic, transport-independent Rev.1 relay core.
use serde_json::Value;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    InvalidEndpoint, DuplicateEndpoint, UnknownEndpoint, Unauthorized, Revoked,
    BadFrame, InvalidId, DuplicateId, UnknownId, BadState, Capacity,
    Overflow, WrongGeneration, InvalidRecord, Incomplete, NoProgress,
}
pub type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum Direction { Control = 0, Up = 1, Down = 2 }
impl Direction {
    pub fn opposite(self) -> Self {
        match self { Self::Up => Self::Down, Self::Down => Self::Up, Self::Control => Self::Control }
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Transport { Stdio { program: String, args: Vec<String> }, Http { url: String } }
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Endpoint {
    pub id: String, pub entrance: String, pub transport: Transport,
    pub auth_ref: String, pub subjects: BTreeSet<String>, pub byte_budget: usize,
}
#[derive(Default)]
pub struct Registry { endpoints: BTreeMap<String, Endpoint>, entrances: BTreeMap<String, String>, revoked: BTreeSet<String> }
pub fn valid_name(s: &str) -> bool { (1..=100).contains(&s.len()) }
impl Registry {
    pub fn register(&mut self, endpoint: Endpoint) -> Result<()> {
        if !valid_name(&endpoint.id) || !valid_name(&endpoint.entrance) || endpoint.auth_ref.is_empty()
            || endpoint.subjects.is_empty() || endpoint.byte_budget == 0 {
            return Err(Error::InvalidEndpoint);
        }
        if self.endpoints.contains_key(&endpoint.id) || self.entrances.contains_key(&endpoint.entrance) {
            return Err(Error::DuplicateEndpoint);
        }
        self.entrances.insert(endpoint.entrance.clone(), endpoint.id.clone());
        self.endpoints.insert(endpoint.id.clone(), endpoint);
        Ok(())
    }
    /// subject is supplied by the authenticated transport, never by a JSON-RPC payload.
    pub fn resolve(&self, entrance: &str, subject: &str) -> Result<&Endpoint> {
        let id = self.entrances.get(entrance).ok_or(Error::UnknownEndpoint)?;
        self.authorize(id, subject)
    }
    pub fn authorize(&self, id: &str, subject: &str) -> Result<&Endpoint> {
        let endpoint = self.endpoints.get(id).ok_or(Error::UnknownEndpoint)?;
        if self.revoked.contains(id) { return Err(Error::Revoked); }
        if !endpoint.subjects.contains(subject) { return Err(Error::Unauthorized); }
        Ok(endpoint)
    }
    pub fn revoke(&mut self, id: &str) -> Result<()> {
        if !self.endpoints.contains_key(id) { return Err(Error::UnknownEndpoint); }
        self.revoked.insert(id.into()); Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum RpcId { Integer(i128), Text(String) }
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Envelope { Request { id: RpcId, method: String }, Notification { method: String }, Response { id: RpcId, error: bool } }
fn rpc_id(v: &Value) -> Result<RpcId> {
    match v {
        Value::String(s) if s.len() <= 4096 => Ok(RpcId::Text(s.clone())),
        Value::Number(n) => n.as_i64().map(i128::from).or_else(|| n.as_u64().map(i128::from))
            .map(RpcId::Integer).ok_or(Error::InvalidId),
        _ => Err(Error::InvalidId),
    }
}
/// Only the envelope is interpreted. The caller retains the original bytes.
pub fn envelope(raw: &[u8]) -> Result<Envelope> {
    use serde::de::{Deserializer, MapAccess, Visitor};
    struct UniqueObject;
    impl<'de> Visitor<'de> for UniqueObject {
        type Value = BTreeMap<String, Value>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a JSON-RPC object with unique envelope field names")
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<Self::Value, A::Error> {
            let mut fields = BTreeMap::new();
            while let Some((key, value)) = map.next_entry::<String, Value>()? {
                if fields.insert(key, value).is_some() {
                    return Err(serde::de::Error::custom("duplicate envelope field"));
                }
            }
            Ok(fields)
        }
    }
    let mut de = serde_json::Deserializer::from_slice(raw);
    let o = de.deserialize_map(UniqueObject).map_err(|_| Error::BadFrame)?;
    de.end().map_err(|_| Error::BadFrame)?;
    if o.get("jsonrpc").and_then(Value::as_str) != Some("2.0") { return Err(Error::BadFrame); }
    match o.get("method") {
        Some(m) => {
            let method = m.as_str().filter(|s| !s.is_empty() && s.len() <= 4096).ok_or(Error::BadFrame)?.to_owned();
            if o.contains_key("result") || o.contains_key("error") { return Err(Error::BadFrame); }
            if let Some(p) = o.get("params") { if !p.is_object() && !p.is_array() { return Err(Error::BadFrame); } }
            match o.get("id") {
                Some(id) => Ok(Envelope::Request { id: rpc_id(id)?, method }),
                None => Ok(Envelope::Notification { method }),
            }
        }
        None => {
            let id = rpc_id(o.get("id").ok_or(Error::BadFrame)?)?;
            if o.contains_key("result") == o.contains_key("error") { return Err(Error::BadFrame); }
            if let Some(e) = o.get("error") {
                if !e.is_object() || e.get("code").and_then(Value::as_i64).is_none()
                    || e.get("message").and_then(Value::as_str).is_none() { return Err(Error::BadFrame); }
            }
            Ok(Envelope::Response { id, error: o.contains_key("error") })
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State { New, Connecting, Initializing, Ready, Draining, Closed, Failed, Disconnected }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Delivery { Received, Queued, Sending, Sent, ResponseReceived, Forwarded, NotSent, OutcomeUnknown }
#[derive(Clone, Debug, PartialEq, Eq)]
struct Pending { correlation: u64, method: String, delivery: Delivery }
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Frame {
    pub raw: Arc<[u8]>, pub direction: Direction, pub correlation: Option<u64>,
    pub envelope: Envelope, pub delivery: Delivery, pub generation: u64,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Session {
    pub endpoint: String, pub id: String, pub generation: u64, pub state: State,
    next: u64, max_pending: usize, max_ids: usize,
    pending: BTreeMap<(Direction, RpcId), Pending>,
    used: BTreeSet<(Direction, RpcId)>, initialized_response: bool,
}
impl Session {
    pub fn new(endpoint: String, id: String, generation: u64, max_pending: usize, max_ids: usize) -> Result<Self> {
        if !valid_name(&endpoint) || !valid_name(&id) || generation == 0 || max_pending == 0 || max_ids < max_pending {
            return Err(Error::InvalidEndpoint);
        }
        Ok(Self { endpoint, id, generation, state: State::New, next: 0, max_pending,
            max_ids, pending: BTreeMap::new(), used: BTreeSet::new(), initialized_response: false })
    }
    pub fn connecting(&mut self) -> Result<()> {
        if self.state != State::New { return Err(Error::BadState); }
        self.state = State::Connecting; Ok(())
    }
    pub fn connected(&mut self) -> Result<()> {
        if self.state != State::Connecting { return Err(Error::BadState); }
        self.state = State::Initializing; Ok(())
    }
    pub fn receive(&mut self, direction: Direction, raw: Arc<[u8]>) -> Result<Frame> {
        if direction == Direction::Control || !matches!(self.state, State::Initializing | State::Ready | State::Draining) {
            return Err(Error::BadState);
        }
        let env = envelope(&raw)?;
        let correlation = match &env {
            Envelope::Request { id, method } => {
                if self.state == State::Draining { return Err(Error::BadState); }
                if self.state == State::Initializing && !(direction == Direction::Up && method == "initialize" && !self.initialized_response
                    && self.pending.is_empty() && self.used.is_empty()) && method != "ping" { return Err(Error::BadState); }
                if self.state == State::Ready && method == "initialize" { return Err(Error::BadState); }
                let key = (direction, id.clone());
                if self.used.contains(&key) { return Err(Error::DuplicateId); }
                if self.pending.len() >= self.max_pending || self.used.len() >= self.max_ids { return Err(Error::Capacity); }
                let n = self.next.checked_add(1).ok_or(Error::Overflow)?;
                self.next = n;
                self.used.insert(key.clone());
                self.pending.insert(key, Pending { correlation: n, method: method.clone(), delivery: Delivery::Received });
                Some(n)
            }
            Envelope::Response { id, .. } => {
                let p = self.pending.get_mut(&(direction.opposite(), id.clone())).ok_or(Error::UnknownId)?;
                if p.delivery != Delivery::Sent { return Err(Error::BadState); }
                p.delivery = Delivery::ResponseReceived;
                Some(p.correlation)
            }
            Envelope::Notification { method } => {
                if method == "notifications/initialized" && !(self.state == State::Initializing
                    && direction == Direction::Up && self.initialized_response) { return Err(Error::BadState); }
                None
            }
        };
        Ok(Frame { raw, direction, correlation, envelope: env, delivery: Delivery::Received, generation: self.generation })
    }
    fn change(&self, f: &Frame, expected: Delivery) -> Result<()> {
        if f.generation != self.generation { return Err(Error::WrongGeneration); }
        if f.delivery != expected { return Err(Error::BadState); }
        if !matches!(self.state, State::Initializing | State::Ready | State::Draining) { return Err(Error::BadState); }
        Ok(())
    }
    pub fn queue(&mut self, f: &mut Frame) -> Result<()> {
        self.change(f, Delivery::Received)?; f.delivery = Delivery::Queued;
        if let Envelope::Request { id, .. } = &f.envelope {
            self.pending.get_mut(&(f.direction,id.clone())).ok_or(Error::UnknownId)?.delivery = Delivery::Queued;
        } Ok(())
    }
    pub fn start_send(&mut self, f: &mut Frame) -> Result<()> {
        self.change(f, Delivery::Queued)?; f.delivery = Delivery::Sending;
        if let Envelope::Request { id, .. } = &f.envelope {
            self.pending.get_mut(&(f.direction,id.clone())).ok_or(Error::UnknownId)?.delivery = Delivery::Sending;
        } Ok(())
    }
    pub fn sent(&mut self, f: &mut Frame) -> Result<()> {
        self.change(f, Delivery::Sending)?;
        match &f.envelope {
            Envelope::Request { id, .. } => {
                self.pending.get_mut(&(f.direction,id.clone())).ok_or(Error::UnknownId)?.delivery = Delivery::Sent;
                f.delivery = Delivery::Sent;
            }
            Envelope::Response { id, error } => {
                let p = self.pending.remove(&(f.direction.opposite(),id.clone())).ok_or(Error::UnknownId)?;
                if p.method == "initialize" {
                    if *error { self.state = State::Failed; } else { self.initialized_response = true; }
                }
                f.delivery = Delivery::Forwarded;
            }
            Envelope::Notification { method } => {
                if method == "notifications/initialized" { self.state = State::Ready; }
                f.delivery = Delivery::Sent;
            }
        } Ok(())
    }
    pub fn fail_send(&mut self, f: &mut Frame, definitely_not_sent: bool) -> Result<()> {
        self.change(f, Delivery::Sending)?;
        f.delivery = if definitely_not_sent { Delivery::NotSent } else { Delivery::OutcomeUnknown };
        if let Envelope::Request { id, .. } = &f.envelope {
            self.pending.get_mut(&(f.direction,id.clone())).ok_or(Error::UnknownId)?.delivery = f.delivery;
        }
        self.state = State::Disconnected;
        Ok(())
    }
    pub fn disconnect(&mut self) -> Vec<(u64, Delivery)> {
        self.state = State::Disconnected;
        std::mem::take(&mut self.pending).into_values().map(|p| {
            let outcome = match p.delivery {
                Delivery::Received | Delivery::Queued | Delivery::NotSent => Delivery::NotSent,
                _ => Delivery::OutcomeUnknown,
            };
            (p.correlation, outcome)
        }).collect()
    }
    pub fn pending(&self) -> usize { self.pending.len() }
}

/// RLY1 record. Raw payload is never reserialized.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    pub kind: u8, pub direction: Direction, pub epoch: [u8;16], pub seq: u64,
    pub utc_ns: Option<i64>, pub incomplete: bool, pub endpoint: String,
    pub source: String, pub destination: String, pub session: String, pub generation: u64,
    pub correlation: Option<u64>, pub result: String, pub payload: Arc<[u8]>,
}
impl Record {
    pub fn encode(&self) -> Result<Vec<u8>> {
        if !(1..=7).contains(&self.kind) || !valid_name(&self.endpoint) { return Err(Error::InvalidRecord); }
        let mut b = Vec::new();
        b.extend(b"RLY1"); b.extend(1u16.to_be_bytes()); b.push(self.kind); b.push(self.direction as u8);
        b.extend(0u64.to_be_bytes()); b.extend(self.epoch); b.extend(self.seq.to_be_bytes());
        b.extend(self.utc_ns.unwrap_or(0).to_be_bytes());
        let flags = (if self.utc_ns.is_none() { 1u32 } else { 0 }) | (if self.incomplete { 2u32 } else { 0 });
        b.extend(flags.to_be_bytes());
        fn field(b: &mut Vec<u8>, v: &[u8]) -> Result<()> {
            b.extend(u32::try_from(v.len()).map_err(|_| Error::Overflow)?.to_be_bytes()); b.extend(v); Ok(())
        }
        for s in [&self.endpoint,&self.source,&self.destination,&self.session] { field(&mut b,s.as_bytes())?; }
        b.extend(self.generation.to_be_bytes());
        match self.correlation { Some(n) => field(&mut b,&n.to_be_bytes())?, None => field(&mut b,&[])? }
        field(&mut b,self.result.as_bytes())?;
        b.extend(u64::try_from(self.payload.len()).map_err(|_| Error::Overflow)?.to_be_bytes());
        b.extend(self.payload.iter().copied());
        let len = u64::try_from(b.len()).map_err(|_| Error::Overflow)?;
        b[8..16].copy_from_slice(&len.to_be_bytes()); Ok(b)
    }
    pub fn decode(bytes: &[u8]) -> Result<(Self,usize)> {
        struct Reader<'a> { b: &'a [u8], pos: usize }
        impl<'a> Reader<'a> {
            fn take(&mut self,n:usize)->Result<&'a [u8]> { let end=self.pos.checked_add(n).ok_or(Error::Overflow)?;
                let v=self.b.get(self.pos..end).ok_or(Error::InvalidRecord)?; self.pos=end; Ok(v) }
            fn num<const N:usize>(&mut self)->Result<[u8;N]> { self.take(N)?.try_into().map_err(|_|Error::InvalidRecord) }
            fn field(&mut self)->Result<&'a [u8]> { let n=u32::from_be_bytes(self.num()?) as usize; self.take(n) }
            fn string(&mut self)->Result<String> { String::from_utf8(self.field()?.to_vec()).map_err(|_|Error::InvalidRecord) }
        }
        let mut r=Reader{b:bytes,pos:0};
        if r.take(4)?!=b"RLY1" || u16::from_be_bytes(r.num()?)!=1 { return Err(Error::InvalidRecord); }
        let kind=r.take(1)?[0]; if !(1..=7).contains(&kind) { return Err(Error::InvalidRecord); }
        let direction=match r.take(1)?[0] {0=>Direction::Control,1=>Direction::Up,2=>Direction::Down,_=>return Err(Error::InvalidRecord)};
        let len=usize::try_from(u64::from_be_bytes(r.num()?)).map_err(|_|Error::Overflow)?;
        if len<r.pos || len>bytes.len() {return Err(Error::InvalidRecord);}
        r.b=&bytes[..len];
        let epoch=r.num()?; let seq=u64::from_be_bytes(r.num()?); let clock=i64::from_be_bytes(r.num()?);
        let flags=u32::from_be_bytes(r.num()?); if flags&!3!=0 {return Err(Error::InvalidRecord);}
        let endpoint=r.string()?; if !valid_name(&endpoint) {return Err(Error::InvalidRecord);}
        let source=r.string()?; let destination=r.string()?; let session=r.string()?;
        let generation=u64::from_be_bytes(r.num()?);
        let correlation=match r.field()? { []=>None, v if v.len()==8=>Some(u64::from_be_bytes(v.try_into().map_err(|_|Error::InvalidRecord)?)), _=>return Err(Error::InvalidRecord) };
        let result=r.string()?; let n=usize::try_from(u64::from_be_bytes(r.num()?)).map_err(|_|Error::Overflow)?;
        let payload=Arc::from(r.take(n)?);
        if r.pos!=len {return Err(Error::InvalidRecord);}
        Ok((Self{kind,direction,epoch,seq,utc_ns:if flags&1!=0 {None}else{Some(clock)},incomplete:flags&2!=0,
            endpoint,source,destination,session,generation,correlation,result,payload},len))
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Limits { pub bytes:usize, pub messages:usize, pub connections:usize, pub max_frame:usize }
impl Default for Limits { fn default()->Self {Self{bytes:16*1024*1024,messages:256,connections:16,max_frame:1024*1024}} }
#[derive(Debug)]
pub struct Budget { limits:Limits, bytes:usize, messages:usize, connections:usize }
impl Budget {
    pub fn new(limits:Limits)->Self{Self{limits,bytes:0,messages:0,connections:0}}
    pub fn reserve(&mut self,bytes:usize,messages:usize)->Result<()>{
        let b=self.bytes.checked_add(bytes).ok_or(Error::Overflow)?;
        let m=self.messages.checked_add(messages).ok_or(Error::Overflow)?;
        if b>self.limits.bytes||m>self.limits.messages{return Err(Error::Capacity)}
        self.bytes=b;self.messages=m;Ok(())
    }
    pub fn release(&mut self,bytes:usize,messages:usize)->Result<()> {
        let b=self.bytes.checked_sub(bytes).ok_or(Error::BadState)?;
        let m=self.messages.checked_sub(messages).ok_or(Error::BadState)?;
        self.bytes=b;self.messages=m;Ok(())
    }
    pub fn connect(&mut self)->Result<()> {if self.connections>=self.limits.connections{return Err(Error::Capacity)}self.connections+=1;Ok(())}
    pub fn close(&mut self)->Result<()> {self.connections=self.connections.checked_sub(1).ok_or(Error::BadState)?;Ok(())}
    pub fn usage(&self)->(usize,usize,usize){(self.bytes,self.messages,self.connections)}
}
