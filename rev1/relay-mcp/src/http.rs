//! Standard Streamable HTTP transport boundary for a dedicated MCP session.
//! Local TCP only: remote TLS/authentication is provided by an external
//! trusted transport terminator. No automatic redirect, pooling, or replay.
use bytes::Bytes;
use http_body_util::{BodyExt,Full};
use hyper::{body::Incoming,client::conn::http1,header,Method,Request,StatusCode,Uri};
use hyper_util::rt::TokioIo;
use std::{net::SocketAddr,time::Duration};
use tokio::{net::TcpStream,task::JoinHandle,time::timeout};

#[derive(Debug,Clone,Copy,PartialEq,Eq)]
pub enum HttpError{Configuration,Header,Capacity,Connect,OutcomeUnknown,Timeout,Protocol}
pub type Result<T>=std::result::Result<T,HttpError>;
#[derive(Clone)]
pub struct HttpTarget{addr:SocketAddr,authority:String,path:String,limit:usize}
impl HttpTarget{
    /// Fixed local address; never selected from an MCP message body.
    pub fn local(addr:SocketAddr,path:&str,max_frame:usize)->Result<Self>{
        if !addr.ip().is_loopback()||addr.port()==0||!path.starts_with('/')||path.starts_with("//")||max_frame==0{
            return Err(HttpError::Configuration)
        }
        let uri=path.parse::<Uri>().map_err(|_|HttpError::Configuration)?;
        if uri.authority().is_some()||uri.scheme().is_some(){return Err(HttpError::Configuration)}
        Ok(Self{addr,authority:addr.to_string(),path:path.into(),limit:max_frame})
    }
    pub async fn send(&self,method:Method,body:Bytes,session:Option<&str>,protocol:Option<&str>,deadline:Duration)->Result<HttpResponse>{
        if !matches!(method,Method::POST|Method::GET|Method::DELETE){return Err(HttpError::Protocol)}
        if body.len()>self.limit{return Err(HttpError::Capacity)}
        if method!=Method::POST&&!body.is_empty(){return Err(HttpError::Protocol)}
        let mut builder=Request::builder().method(method.clone()).uri(self.path.as_str())
            .header(header::HOST,self.authority.as_str()).header(header::ACCEPT,"application/json, text/event-stream");
        if method==Method::POST{builder=builder.header(header::CONTENT_TYPE,"application/json")}
        if let Some(s)=session{
            if s.is_empty()||s.len()>256||!s.bytes().all(|b|(0x21..=0x7e).contains(&b)){return Err(HttpError::Header)}
            builder=builder.header("Mcp-Session-Id",s);
        }
        if let Some(v)=protocol{builder=builder.header("MCP-Protocol-Version",v)}
        let req=builder.body(Full::new(body)).map_err(|_|HttpError::Header)?;
        let stream=timeout(deadline,TcpStream::connect(self.addr)).await.map_err(|_|HttpError::Timeout)?.map_err(|_|HttpError::Connect)?;
        let (mut sender,connection)=timeout(deadline,http1::handshake(TokioIo::new(stream))).await
            .map_err(|_|HttpError::Timeout)?.map_err(|_|HttpError::Connect)?;
        let task=tokio::spawn(async move{let _=connection.await;});
        let response=match timeout(deadline,sender.send_request(req)).await{
            Ok(Ok(r))=>r,
            _=>{task.abort();return Err(HttpError::OutcomeUnknown)}
        };
        // Never follow redirects. Caller receives the actual status.
        let (parts,body)=response.into_parts();
        let session_id=match parts.headers.get("Mcp-Session-Id"){
            Some(v)=>{let s=v.to_str().map_err(|_|{task.abort();HttpError::Header})?;
                if s.is_empty()||s.len()>256||!s.bytes().all(|b|(0x21..=0x7e).contains(&b)){task.abort();return Err(HttpError::Header)}
                Some(s.to_owned())},
            None=>None,
        };
        let content_type=parts.headers.get(header::CONTENT_TYPE).and_then(|x|x.to_str().ok()).map(str::to_owned);
        Ok(HttpResponse{status:parts.status,session_id,content_type,body,task,deadline,limit:self.limit})
    }
}
pub struct HttpResponse{
    pub status:StatusCode,pub session_id:Option<String>,pub content_type:Option<String>,
    body:Incoming,task:JoinHandle<()>,deadline:Duration,limit:usize,
}
impl HttpResponse{
    /// Actual HTTP chunks are returned without parsing or reserialization.
    /// Chunk size is bounded; a caller must still account for its full
    /// message/event budget and retain incomplete data on failure.
    pub async fn next_chunk(&mut self)->Result<Option<Bytes>>{
        loop{
            let frame=timeout(self.deadline,self.body.frame()).await.map_err(|_|HttpError::OutcomeUnknown)?;
            match frame{
                None=>return Ok(None),
                Some(Err(_))=>return Err(HttpError::OutcomeUnknown),
                Some(Ok(frame))=>if let Ok(bytes)=frame.into_data(){
                    if bytes.len()>self.limit{return Err(HttpError::Capacity)}
                    return Ok(Some(bytes))
                },
            }
        }
    }
}
impl Drop for HttpResponse{fn drop(&mut self){self.task.abort()}}
