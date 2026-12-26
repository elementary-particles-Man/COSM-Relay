#![forbid(unsafe_code)]
//! Rev.1 stdio relay runtime. CLEAR IPC and complete inbound Streamable HTTP binding are
//! deliberately not fabricated here. The caller owns the authenticated entry,
//! process lifetime, real CLEAR adapter and orderly shutdown.
use relay_core::{Direction, Error, Record, Session, State, Limits, Transport, Registry};
use relay_clear::{Clear, Spool, Outcome, Phase};
use relay_mcp::{FrameRead, StdioReader, WriteResult};
use std::{sync::{Arc,Mutex}, time::Duration};
use tokio::io::{AsyncRead,AsyncWrite,BufReader};
use tokio::process::Command;

pub type Result<T> = std::result::Result<T,Error>;
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub enum Stop { Eof, Protocol, Capacity, Transport, Timeout, Revoked, Recording, Shutdown }
#[derive(Debug,PartialEq,Eq)]
pub struct Report {pub stop:Stop,pub unresolved:Vec<(u64,relay_core::Delivery)>,pub recording_gap:bool}
pub struct Journal {
    epoch:[u8;16],seq:u64,pub spool:Spool,
    limits:Limits,reserved_bytes:usize,reserved_count:usize,connections:usize,
}
impl Journal {
    pub fn new(epoch:[u8;16],limits:Limits)->Result<Self>{
        // Reserve physical room for transient framing/serialization separately
        // from the FIFO. This is a conservative logical bound, not an RSS claim.
        if limits.max_frame==0 || limits.max_frame>limits.bytes/8 || limits.messages<8 || limits.connections==0{return Err(Error::Capacity)}
        Ok(Self{epoch,seq:0,spool:Spool::new(limits.bytes,limits.messages,limits.connections,limits.max_frame*2,16),
            limits,reserved_bytes:0,reserved_count:0,connections:0})
    }
    fn reserve(&mut self,bytes:usize,count:usize)->Result<()>{
        if !self.spool.can_accept(self.reserved_bytes.checked_add(bytes).ok_or(Error::Overflow)?,
            self.reserved_count.checked_add(count).ok_or(Error::Overflow)?){return Err(Error::Capacity)}
        self.reserved_bytes+=bytes;self.reserved_count+=count;Ok(())
    }
    fn release(&mut self,bytes:usize,count:usize){self.reserved_bytes-=bytes;self.reserved_count-=count;}
    /// Caller obtains operation ID from the OS. None never initiates an append.
    pub fn tick<C:Clear>(&mut self,clear:&mut C,operation_id:Option<[u8;16]>,now_ms:u64)->Option<(String,Outcome)>{
        self.spool.tick(clear,operation_id,now_ms)
    }
    pub fn pending(&self)->(usize,usize){self.spool.usage()}
    pub fn can_stop(&self)->bool{self.connections==0&&self.spool.is_drained()}
}
struct Connection {
    journal:Arc<Mutex<Journal>>, bytes:usize, count:usize,
}
impl Connection {
    fn open(journal:Arc<Mutex<Journal>>,endpoint:&str)->Result<Self>{
        let mut j=journal.lock().map_err(|_|Error::BadState)?;
        if j.connections>=j.limits.connections || j.spool.phase(endpoint)==Some(Phase::Blocked){return Err(Error::Capacity)}
        // Retain room for two incomplete input buffers and disconnect records.
        let bytes=j.limits.max_frame.checked_mul(2).and_then(|v|v.checked_add(12288)).ok_or(Error::Overflow)?;
        j.reserve(bytes,3)?;j.connections+=1;drop(j);
        Ok(Self{journal,bytes,count:3})
    }
    fn admit(&self,endpoint:&str)->Result<Reservation>{
        let mut j=self.journal.lock().map_err(|_|Error::BadState)?;
        if j.spool.phase(endpoint)==Some(Phase::Blocked){return Err(Error::BadState)}
        let bytes=j.limits.max_frame.checked_mul(3).and_then(|b|b.checked_add(4096)).ok_or(Error::Overflow)?;
        j.reserve(bytes,4)?;drop(j);
        Ok(Reservation{journal:self.journal.clone(),bytes,count:4})
    }
    fn terminal(&mut self,session:&Session,service:&str,kind:u8,direction:Direction,
        payload:Arc<[u8]>,incomplete:bool,result:&str)->Result<()>{
        append(&self.journal,&mut self.bytes,&mut self.count,session,service,kind,direction,payload,incomplete,None,result)
    }
}
impl Drop for Connection{fn drop(&mut self){if let Ok(mut j)=self.journal.lock(){j.release(self.bytes,self.count);j.connections-=1}}}
struct Reservation{journal:Arc<Mutex<Journal>>,bytes:usize,count:usize}
impl Drop for Reservation{fn drop(&mut self){if let Ok(mut j)=self.journal.lock(){j.release(self.bytes,self.count)}}}
impl Reservation{
    fn record(&mut self,session:&Session,service:&str,kind:u8,direction:Direction,payload:Arc<[u8]>,
        incomplete:bool,correlation:Option<u64>,result:&str)->Result<()>{
        append(&self.journal,&mut self.bytes,&mut self.count,session,service,kind,direction,payload,incomplete,correlation,result)
    }
}
#[allow(clippy::too_many_arguments)]
fn append(journal:&Arc<Mutex<Journal>>,reserved_bytes:&mut usize,reserved_count:&mut usize,session:&Session,
    service:&str,kind:u8,direction:Direction,payload:Arc<[u8]>,incomplete:bool,correlation:Option<u64>,result:&str)->Result<()>{
    let mut j=journal.lock().map_err(|_|Error::BadState)?;
    let seq=j.seq.checked_add(1).ok_or(Error::Overflow)?;
    let (source,destination)=match direction{Direction::Up=>("upstream","downstream"),Direction::Down=>("downstream","upstream"),Direction::Control=>("relay","relay")};
    let record=Record{kind,direction,epoch:j.epoch,seq,utc_ns:None,incomplete,endpoint:session.endpoint.clone(),
        source:source.into(),destination:destination.into(),session:session.id.clone(),generation:session.generation,
        correlation,result:result.into(),payload};
    let encoded=record.encode()?;let n=encoded.len();
    if n>*reserved_bytes||*reserved_count==0{return Err(Error::Capacity)}
    j.spool.enqueue(&session.endpoint,service,Arc::from(encoded))?;
    *reserved_bytes-=n;*reserved_count-=1;j.release(n,1);j.seq=seq;Ok(())
}
fn empty()->Arc<[u8]>{Arc::from(&[][..])}
pub fn os_id()->std::io::Result<[u8;16]>{let mut b=[0;16];getrandom::getrandom(&mut b).map_err(|_|std::io::Error::other("OS randomness unavailable"))?;Ok(b)}

/// Run an already-authenticated, dedicated logical stdio session. It never
/// creates a response, retries an ambiguous send, or reads a payload-supplied URL.
/// Revocation callback observes the authoritative transport/registry state.
/// Clear draining is independent, via Journal::tick; no await holds its mutex.
pub async fn relay_stdio<UR,UW,DR,DW,F>(
    mut session:Session,service:&str,journal:Arc<Mutex<Journal>>,up_read:UR,mut up_write:UW,
    down_read:DR,mut down_write:DW,allowed:F,deadline:Duration,
)->Result<Report>
where UR:AsyncRead+Unpin,UW:AsyncWrite+Unpin,DR:AsyncRead+Unpin,DW:AsyncWrite+Unpin,F:Fn()->bool {
    if !allowed(){return Err(Error::Unauthorized)}
    let max_frame=journal.lock().map_err(|_|Error::BadState)?.limits.max_frame;
    let mut connection=Connection::open(journal.clone(),&session.endpoint)?;
    session.connecting()?;session.connected()?;
    {
        let mut r=connection.admit(&session.endpoint)?;
        r.record(&session,service,4,Direction::Control,empty(),false,None,"CONNECTED")?;
    }
    let mut ur=BufReader::with_capacity(4096,up_read);let mut dr=BufReader::with_capacity(4096,down_read);
    let mut uf=StdioReader::new(max_frame);let mut df=StdioReader::new(max_frame);
    let mut gap=false;
    let stop=loop {
        if !allowed(){break Stop::Revoked}
        let mut reservation=match connection.admit(&session.endpoint){Ok(r)=>r,Err(_)=>break Stop::Capacity};
        // The timeout bounds inactivity, not remote execution. Readers keep their
        // partially consumed bytes when select cancels their current future.
        let read=tokio::time::timeout(deadline,async{
            tokio::select! {
                v=uf.read(&mut ur)=>(Direction::Up,v),
                v=df.read(&mut dr)=>(Direction::Down,v),
            }
        }).await;
        let (direction,read)=match read{Ok(v)=>v,Err(_)=>break Stop::Timeout};
        let raw=match read{
            FrameRead::Complete(v)=>Arc::<[u8]>::from(v),
            FrameRead::End=>break Stop::Eof,
            FrameRead::Incomplete(v)|FrameRead::IoFailure(v)|FrameRead::Oversize(v)=>{
                if reservation.record(&session,service,1,direction,Arc::from(v),true,None,"INCOMPLETE_OR_OVERSIZE").is_err(){gap=true;}
                break Stop::Transport
            }
        };
        let mut frame=match session.receive(direction,raw.clone()){
            Ok(f)=>f,
            Err(_)=>{
                if reservation.record(&session,service,1,direction,raw,false,None,"REJECTED").is_err(){gap=true;}
                break Stop::Protocol
            }
        };
        if reservation.record(&session,service,1,direction,raw.clone(),false,frame.correlation,"RECEIVED").is_err(){gap=true;break Stop::Recording}
        if !allowed(){break Stop::Revoked}
        session.queue(&mut frame)?;session.start_send(&mut frame)?;
        if reservation.record(&session,service,2,direction,raw.clone(),false,frame.correlation,"SENDING").is_err(){gap=true;break Stop::Recording}
        let mut written=0;
        let sent=if direction==Direction::Up {
            tokio::time::timeout(deadline,relay_mcp::write(&mut down_write,&raw,&mut written)).await
        } else {
            tokio::time::timeout(deadline,relay_mcp::write(&mut up_write,&raw,&mut written)).await
        };
        match sent{
            Ok(WriteResult::Sent)=>{
                session.sent(&mut frame)?;
                if reservation.record(&session,service,3,direction,raw,false,frame.correlation,"SENT").is_err(){gap=true;break Stop::Recording}
                if session.state==State::Failed{break Stop::Protocol}
            }
            Ok(WriteResult::Failed{..})|Err(_)=>{
                session.fail_send(&mut frame,false)?;
                let partial=Arc::from(&raw[..written.min(raw.len())]);
                if reservation.record(&session,service,6,direction,partial,true,frame.correlation,"OUTCOME_UNKNOWN").is_err(){gap=true;}
                break Stop::Transport
            }
        }
    };
    // Record incomplete consumed prefixes before releasing resources. Do not
    // treat arbitrary buffered bytes as complete MCP messages.
    for (direction,mut bytes,rest) in [(Direction::Up,uf.take_partial(),ur.buffer()),(Direction::Down,df.take_partial(),dr.buffer())] {
        bytes.extend_from_slice(rest);
        if !bytes.is_empty() && connection.terminal(&session,service,1,direction,Arc::from(bytes),true,"INCOMPLETE").is_err(){gap=true;}
    }
    let unresolved=session.disconnect();
    if connection.terminal(&session,service,5,Direction::Control,empty(),false,"DISCONNECTED").is_err(){gap=true;}
    // Dropping streams, not sending a new request to try to recover.
    Ok(Report{stop,unresolved,recording_gap:gap})
}
/// Launch only the configured executable selected by authenticated entrance.
/// A fresh child is created for each invocation; no shell, no payload command.
pub fn spawn_registered(registry:&Registry,entrance:&str,subject:&str)->std::io::Result<tokio::process::Child>{
    let endpoint=registry.resolve(entrance,subject).map_err(|_|std::io::Error::new(std::io::ErrorKind::PermissionDenied,"entry refused"))?;
    match &endpoint.transport{
        Transport::Stdio{program,args}=>{
            let mut c=Command::new(program);
            c.args(args).stdin(std::process::Stdio::piped()).stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::null()).kill_on_drop(true);
            c.spawn()
        }
        _=>Err(std::io::Error::new(std::io::ErrorKind::Unsupported,"HTTP binding not implemented")),
    }
}
