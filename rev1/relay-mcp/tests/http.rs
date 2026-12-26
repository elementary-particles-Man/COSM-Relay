use bytes::Bytes;
use http_body_util::{BodyExt,Full};
use hyper::{body::Incoming,server::conn::http1,service::service_fn,Method,Request,Response,StatusCode};
use hyper_util::rt::TokioIo;
use relay_mcp::http::{HttpTarget,HttpError};
use std::{convert::Infallible,time::Duration};
use tokio::net::TcpListener;
#[tokio::test(flavor="current_thread")]
async fn network_http_original_and_session(){
    let listener=TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr=listener.local_addr().unwrap();
    let request=Bytes::from_static(b"  { \"jsonrpc\":\"2.0\", \"id\":1, \"method\":\"tools/list\" } ");
    let response=Bytes::from_static(b"{ \"jsonrpc\":\"2.0\", \"id\":1, \"result\":{} }");
    let expected=request.clone();let reply=response.clone();
    let server=tokio::spawn(async move{
        let (socket,_)=listener.accept().await.unwrap();
        let service=service_fn(move |r:Request<Incoming>|{
            let expected=expected.clone();let reply=reply.clone();
            async move{
                assert_eq!(r.method(),Method::POST);assert_eq!(r.uri().path(),"/mcp");
                assert_eq!(r.headers()["mcp-session-id"].to_str().unwrap(),"session-1");
                let body=r.into_body().collect().await.unwrap().to_bytes();assert_eq!(body,expected);
                Ok::<_,Infallible>(Response::builder().status(200).header("content-type","application/json")
                    .header("mcp-session-id","session-1").body(Full::new(reply)).unwrap())
            }
        });
        let _=http1::Builder::new().serve_connection(TokioIo::new(socket),service).await;
    });
    let target=HttpTarget::local(addr,"/mcp",1024).unwrap();
    let mut r=target.send(Method::POST,request,Some("session-1"),Some("2025-06-18"),Duration::from_secs(5)).await.unwrap();
    assert_eq!(r.status,StatusCode::OK);assert_eq!(r.session_id.as_deref(),Some("session-1"));
    let mut received=Vec::new();while let Some(b)=r.next_chunk().await.unwrap(){received.extend_from_slice(&b)}
    assert_eq!(received.as_slice(),response.as_ref());drop(r);server.abort();
}
#[tokio::test(flavor="current_thread")]
async fn target_and_size_refused_before_connection(){
    assert!(HttpTarget::local("192.0.2.1:80".parse().unwrap(),"/mcp",10).is_err());
    let h=HttpTarget::local("127.0.0.1:1".parse().unwrap(),"/mcp",4).unwrap();
    assert!(matches!(h.send(Method::POST,Bytes::from_static(b"12345"),None,None,Duration::from_millis(1)).await,Err(HttpError::Capacity)));
}
