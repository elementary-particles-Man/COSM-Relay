use relay_clear::*;
use relay_core::{Record,Direction};
use std::sync::Arc;
struct Mock{instance:[u8;16],generation:u64,last:Option<Receipt>,stored:Vec<u8>,calls:usize,lose_ack:bool,forge:bool,overwrite:bool}
impl Mock{
    fn new()->Self{Self{instance:[1;16],generation:0,last:None,stored:vec![],calls:0,lose_ack:false,forge:false,overwrite:false}}
}
impl Clear for Mock{
    fn status(&mut self,_:&LogId)->Result<Status,Reply>{Ok(Status{instance:self.instance,generation:self.generation,ready:true})}
    fn append(&mut self,o:&Operation)->Reply{
        self.calls+=1;
        if o.expected_generation!=self.generation{return Reply::Stale}
        self.generation+=1;self.stored.extend(o.bytes.iter().copied());
        let mut r=Receipt{instance:self.instance,log:o.log.clone(),service:o.service.clone(),operation_id:o.operation_id,
            expected_generation:o.expected_generation,generation:self.generation,added_bytes:o.bytes.len() as u64,durable:true};
        self.last=Some(r.clone());
        if self.forge{r.operation_id=[99;16]}
        if self.lose_ack{Reply::UnknownCommit}else{Reply::Committed(r)}
    }
    fn receipt(&mut self,_:&LogId,id:[u8;16])->Reply{
        if self.overwrite{return Reply::Unknown}
        self.last.clone().filter(|r|r.operation_id==id).map(Reply::AlreadyCommitted).unwrap_or(Reply::Unknown)
    }
}
fn rec(endpoint:&str,seq:u64)->Arc<[u8]>{
    Arc::from(Record{kind:1,direction:Direction::Up,epoch:[0;16],seq,utc_ns:None,incomplete:false,endpoint:endpoint.into(),
        source:"a".into(),destination:"b".into(),session:"s".into(),generation:1,correlation:None,result:"".into(),
        payload:Arc::from(&b"  original \r\n"[..])}.encode().unwrap())
}
fn spool()->Spool{Spool::new(8192,16,4,4096,8)}
#[test]fn batch_release_after_receipt(){
    let mut s=spool();let mut c=Mock::new();let a=rec("d",1);let b=rec("d",2);
    s.enqueue("d","relay",a.clone()).unwrap();s.enqueue("d","relay",b.clone()).unwrap();
    assert_eq!(s.tick(&mut c,Some([2;16]),0).unwrap().1,Outcome::Committed{bytes:a.len()+b.len(),records:2,new_append:true});
    assert_eq!(s.usage(),(0,0));assert_eq!(c.stored,[a.as_ref(),b.as_ref()].concat());assert_eq!(c.calls,1);
}
#[test]fn unknown_ack_receipt_no_double_append(){
    let mut s=spool();let mut c=Mock::new();c.lose_ack=true;
    let a=rec("d",1);s.enqueue("d","relay",a.clone()).unwrap();
    assert_eq!(s.tick(&mut c,Some([2;16]),0).unwrap().1,Outcome::Waiting);
    assert_eq!(s.phase("d"),Some(Phase::Uncertain));assert_eq!(s.usage(),(a.len(),1));
    assert_eq!(s.tick(&mut c,Some([3;16]),100).unwrap().1,Outcome::Committed{bytes:a.len(),records:1,new_append:false});
    assert_eq!(c.calls,1);assert_eq!(c.stored,a.as_ref());
}
#[test]fn unknown_record_blocks_following_without_replay(){
    let mut s=spool();let mut c=Mock::new();c.lose_ack=true;
    s.enqueue("d","relay",rec("d",1)).unwrap();s.tick(&mut c,Some([2;16]),0);
    s.enqueue("d","relay",rec("d",2)).unwrap();c.overwrite=true;c.generation+=1;
    for t in [100,200,1000]{assert_eq!(s.tick(&mut c,Some([3;16]),t).unwrap().1,Outcome::Waiting)}
    assert_eq!(c.calls,1);assert_eq!(s.usage().1,2);
}
#[test]fn forged_receipt_keeps_data(){
    let mut s=spool();let mut c=Mock::new();c.forge=true;
    s.enqueue("d","relay",rec("d",1)).unwrap();
    assert_eq!(s.tick(&mut c,Some([2;16]),0).unwrap().1,Outcome::Blocked);
    assert_eq!(s.usage().1,1);assert_eq!(s.phase("d"),Some(Phase::Blocked));
    s.tick(&mut c,Some([3;16]),100);assert_eq!(c.calls,1);
}
#[test]fn missing_random_no_append_and_rotation(){
    let mut s=spool();let mut c=Mock::new();s.enqueue("a","relay",rec("a",1)).unwrap();s.enqueue("b","relay",rec("b",2)).unwrap();
    assert_eq!(s.tick(&mut c,None,0).unwrap().0,"a");assert_eq!(s.tick(&mut c,None,0).unwrap().0,"b");assert_eq!(c.calls,0);
}
#[test]fn instance_change_and_bad_record_rejected(){
    let mut s=spool();let mut c=Mock::new();s.enqueue("d","relay",rec("d",1)).unwrap();s.tick(&mut c,Some([2;16]),0);
    assert!(s.enqueue("x","relay",rec("d",2)).is_err());
    s.enqueue("d","relay",rec("d",2)).unwrap();c.instance=[4;16];
    assert_eq!(s.tick(&mut c,Some([3;16]),100).unwrap().1,Outcome::Blocked);assert_eq!(c.calls,1);assert_eq!(s.usage().1,1);
}
