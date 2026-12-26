use relay_core::*;
use std::sync::Arc;
fn raw(s:&str)->Arc<[u8]>{Arc::from(s.as_bytes())}
fn forward(s:&mut Session,d:Direction,v:&str)->Frame{
    let mut f=s.receive(d,raw(v)).unwrap();s.queue(&mut f).unwrap();s.start_send(&mut f).unwrap();s.sent(&mut f).unwrap();f
}
fn ready(id:&str)->Session{
    let mut s=Session::new("dest".into(),id.into(),1,8,64).unwrap();
    s.connecting().unwrap();s.connected().unwrap();
    forward(&mut s,Direction::Up,r#"{"jsonrpc":"2.0","id":0,"method":"initialize"}"#);
    forward(&mut s,Direction::Down,r#"{"jsonrpc":"2.0","id":0,"result":{"protocolVersion":"2025-06-18","capabilities":{}}}"#);
    forward(&mut s,Direction::Up,r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#);
    assert_eq!(s.state,State::Ready);s
}
#[test]fn directional_and_typed_ids(){
    let mut a=ready("a"); let mut b=ready("b");
    let request=r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#;
    let text=r#"{"jsonrpc":"2.0","id":"1","method":"resources/list"}"#;
    forward(&mut a,Direction::Up,request);forward(&mut a,Direction::Up,text);
    forward(&mut a,Direction::Down,request);forward(&mut b,Direction::Up,request);
    assert_eq!(a.pending(),3);assert_eq!(b.pending(),1);
    assert_eq!(a.receive(Direction::Up,raw(request)),Err(Error::DuplicateId));
    forward(&mut a,Direction::Down,r#"{"jsonrpc":"2.0","id":"1","result":{}}"#);
    assert_eq!(a.pending(),2);assert_eq!(b.pending(),1);
    forward(&mut a,Direction::Up,r#"{"jsonrpc":"2.0","id":1,"result":{}}"#);
    assert_eq!(a.pending(),1);
    forward(&mut a,Direction::Down,r#"{"jsonrpc":"2.0","id":1,"result":{"isError":true}}"#);
    assert_eq!(a.pending(),0);
    assert_eq!(a.receive(Direction::Down,raw(r#"{"jsonrpc":"2.0","id":1,"result":{}}"#)),Err(Error::UnknownId));
    assert_eq!(a.receive(Direction::Up,raw(request)),Err(Error::DuplicateId));
}
#[test]fn notification_no_pending(){
    let mut s=ready("a");
    let f=forward(&mut s,Direction::Down,r#"{"jsonrpc":"2.0","method":"notifications/progress","params":{"progress":1}}"#);
    assert_eq!(f.correlation,None);assert_eq!(s.pending(),0);assert_eq!(f.delivery,Delivery::Sent);
}
#[test]fn ambiguous_partial_never_replayed(){
    let mut s=ready("a");
    let mut f=s.receive(Direction::Up,raw(r#"{"jsonrpc":"2.0","id":1,"method":"tools/call"}"#)).unwrap();
    s.queue(&mut f).unwrap();s.start_send(&mut f).unwrap();s.fail_send(&mut f,false).unwrap();
    assert_eq!(f.delivery,Delivery::OutcomeUnknown);
    assert_eq!(s.disconnect(),vec![(2,Delivery::OutcomeUnknown)]);
    assert_eq!(s.receive(Direction::Up,f.raw.clone()),Err(Error::BadState));
}
#[test]fn deterministic_and_generation_bound(){
    let mut a=ready("a");let mut b=a.clone();
    let input=r#"{"jsonrpc":"2.0","id":9,"method":"tools/list"}"#;
    assert_eq!(forward(&mut a,Direction::Up,input),forward(&mut b,Direction::Up,input));assert_eq!(a,b);
    let mut f=a.receive(Direction::Up,raw(r#"{"jsonrpc":"2.0","id":10,"method":"ping"}"#)).unwrap();
    f.generation=2;assert_eq!(a.queue(&mut f),Err(Error::WrongGeneration));
}
#[test]fn record_raw_exact_and_bad_length(){
    let record=Record{kind:1,direction:Direction::Up,epoch:[5;16],seq:1,utc_ns:None,incomplete:false,
        endpoint:"宛先".into(),source:"up".into(),destination:"down".into(),session:"s".into(),generation:1,
        correlation:Some(42),result:"RECEIVED".into(),payload:raw("  { \"unicode\":\"日本語\" }\r\n")};
    let b=record.encode().unwrap();assert_eq!(&b[..4],b"RLY1");
    let mut both=b.clone();both.extend(&b);let (r,n)=Record::decode(&both).unwrap();assert_eq!(r,record);assert_eq!(n,b.len());
    assert_eq!(Record::decode(&b[..b.len()-1]),Err(Error::InvalidRecord));
    let mut wrong=b;wrong[5]=2;assert_eq!(Record::decode(&wrong),Err(Error::InvalidRecord));
}
#[test]fn registry_and_resource_limits(){
    let mut r=Registry::default();
    let e=Endpoint{id:"d".into(),entrance:"/d".into(),transport:Transport::Stdio{program:"server".into(),args:vec![]},
        auth_ref:"local".into(),subjects:["alice".into()].into_iter().collect(),byte_budget:4096};
    r.register(e.clone()).unwrap();assert_eq!(r.register(e),Err(Error::DuplicateEndpoint));
    assert_eq!(r.resolve("/d","bob"),Err(Error::Unauthorized));r.revoke("d").unwrap();assert_eq!(r.resolve("/d","alice"),Err(Error::Revoked));
    let mut b=Budget::new(Limits{bytes:10,messages:2,connections:1,max_frame:5});b.reserve(10,1).unwrap();
    assert_eq!(b.reserve(1,1),Err(Error::Capacity));assert_eq!(b.usage(),(10,1,0));b.release(10,1).unwrap();
    b.connect().unwrap();assert_eq!(b.connect(),Err(Error::Capacity));b.close().unwrap();
}
#[test]fn invalid_frames(){
    for v in ["[]","{}",r#"{"jsonrpc":"2.0","method":"ping","id":null}"#,r#"{"jsonrpc":"2.0","id":1,"result":{},"error":{}}"#]{
        assert!(envelope(v.as_bytes()).is_err());
    }
}
