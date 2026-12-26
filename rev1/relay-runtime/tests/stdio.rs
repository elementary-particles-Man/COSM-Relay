use relay_core::{Session,Limits};
use relay_runtime::{Journal,relay_stdio,Stop};
use std::{sync::{Arc,Mutex},time::Duration};
use tokio::io::{AsyncBufReadExt,AsyncWriteExt,BufReader,duplex,split};
#[tokio::test(flavor="current_thread")]
async fn actual_duplex_initialize_reverse_request_and_raw_response(){
    let journal=Arc::new(Mutex::new(Journal::new([1;16],Limits{max_frame:1024,bytes:128*1024,messages:256,connections:4}).unwrap()));
    let (up,app)=duplex(8192);let (down,server)=duplex(8192);
    let (ur,uw)=split(up);let (dr,dw)=split(down);
    let s=Session::new("d".into(),"s".into(),1,16,256).unwrap();
    let j=journal.clone();
    let relay=relay_stdio(s,"test",j,ur,uw,dr,dw,||true,Duration::from_secs(2));
    let driver=async{
        let (ar,mut aw)=split(app);let (sr,mut sw)=split(server);
        let mut ar=BufReader::new(ar);let mut sr=BufReader::new(sr);
        let req=b" { \"jsonrpc\": \"2.0\", \"id\":1, \"method\":\"initialize\" }\n";
        aw.write_all(req).await.unwrap();let mut b=Vec::new();sr.read_until(b'\n',&mut b).await.unwrap();assert_eq!(b.as_slice(),req);
        let reply=b"{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"protocolVersion\":\"2025-06-18\",\"capabilities\":{}}}\n";
        sw.write_all(reply).await.unwrap();b.clear();ar.read_until(b'\n',&mut b).await.unwrap();assert_eq!(b.as_slice(),reply);
        let notification=b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n";
        aw.write_all(notification).await.unwrap();b.clear();sr.read_until(b'\n',&mut b).await.unwrap();assert_eq!(b.as_slice(),notification);
        let reverse=b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"sampling/createMessage\"}\n";
        sw.write_all(reverse).await.unwrap();b.clear();ar.read_until(b'\n',&mut b).await.unwrap();assert_eq!(b.as_slice(),reverse);
        let answer=b"{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"x\":\"partial\",\"verified\":false}}\n";
        aw.write_all(answer).await.unwrap();b.clear();sr.read_until(b'\n',&mut b).await.unwrap();assert_eq!(b.as_slice(),answer);
        drop(aw);drop(ar);drop(sw);drop(sr);
    };
    let (report,())=tokio::join!(relay,driver);
    let r=report.unwrap();assert_eq!(r.stop,Stop::Eof);assert!(!r.recording_gap);assert!(r.unresolved.is_empty());
    assert!(journal.lock().unwrap().pending().1>=17);assert!(!journal.lock().unwrap().can_stop());
}
