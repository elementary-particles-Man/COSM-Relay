#![forbid(unsafe_code)]
use relay_core::{Error,Result};
use tokio::io::{AsyncBufRead,AsyncBufReadExt,AsyncWrite,AsyncWriteExt};

#[derive(Debug,PartialEq,Eq)]
pub enum FrameRead { Complete(Vec<u8>), Incomplete(Vec<u8>), End, Oversize(Vec<u8>), IoFailure(Vec<u8>) }
/// stdio newline framing. Bytes preceding LF, including any CR, remain untouched.
/// The delimiter is retained in the original frame so receive/send can be compared.
pub struct StdioReader { buf:Vec<u8>, limit:usize }
impl StdioReader {
    pub fn new(limit:usize)->Self{Self{buf:Vec::new(),limit}}
    pub fn take_partial(&mut self)->Vec<u8>{std::mem::take(&mut self.buf)}
    pub async fn read<R:AsyncBufRead+Unpin>(&mut self,reader:&mut R)->FrameRead {
        loop {
            let chunk=match reader.fill_buf().await {Ok(v)=>v,Err(_)=>return FrameRead::IoFailure(self.take_partial())};
            if chunk.is_empty(){return if self.buf.is_empty(){FrameRead::End}else{FrameRead::Incomplete(self.take_partial())}}
            let newline=chunk.iter().position(|b|*b==b'\n');
            let n=newline.map(|i|i+1).unwrap_or(chunk.len());
            // Retain only a bounded incomplete prefix, signal oversize explicitly.
            if self.buf.len().saturating_add(n)>self.limit {
                let available=self.limit.saturating_sub(self.buf.len());
                self.buf.extend_from_slice(&chunk[..available]);reader.consume(available);
                return FrameRead::Oversize(self.take_partial());
            }
            self.buf.extend_from_slice(&chunk[..n]);reader.consume(n);
            if newline.is_some(){return FrameRead::Complete(self.take_partial())}
        }
    }
}
#[derive(Debug,PartialEq,Eq)]
pub enum WriteResult{Sent,Failed{written:usize}}
pub async fn write<W:AsyncWrite+Unpin>(writer:&mut W,raw:&[u8],written:&mut usize)->WriteResult{
    while *written<raw.len(){
        match writer.write(&raw[*written..]).await{
            Ok(0)|Err(_)=>return WriteResult::Failed{written:*written},
            Ok(n)=>*written+=n,
        }
    }
    match writer.flush().await{Ok(())=>WriteResult::Sent,Err(_)=>WriteResult::Failed{written:*written}}
}
/// Incremental, bounded SSE event capture. HTTP transport wiring is separate.
/// Preserves wire event bytes and reconstructs data as specified by SSE.
#[derive(Debug,PartialEq,Eq)]
pub struct SseEvent{pub wire:Vec<u8>,pub data:Option<Vec<u8>>,pub id:Option<String>}
#[derive(Debug,PartialEq,Eq)]
pub struct SseFeed{pub events:Vec<SseEvent>,pub consumed:usize,pub error:Option<Error>}
pub struct SseReader{event:Vec<u8>,line:Vec<u8>,data:Vec<u8>,has_data:bool,id:Option<String>,limit:usize,pending_cr:bool,failed:bool}
impl SseReader{
    pub fn new(limit:usize)->Self{Self{event:Vec::new(),line:Vec::new(),data:Vec::new(),has_data:false,id:None,limit,pending_cr:false,failed:false}}
    fn finish_line(&mut self)->Result<Option<SseEvent>>{
        let line=std::mem::take(&mut self.line);
        if line.is_empty(){
            let event=SseEvent{wire:std::mem::take(&mut self.event),data:if self.has_data{Some(std::mem::take(&mut self.data))}else{None},id:self.id.take()};
            self.has_data=false;return Ok(Some(event))
        }
        let split=line.iter().position(|b|*b==b':');
        let (field,mut value)=match split{Some(i)=>(&line[..i],&line[i+1..]),None=>(&line[..],&[][..])};
        if value.first()==Some(&b' '){value=&value[1..]}
        match field{
            b"data"=>{if self.has_data{self.data.push(b'\n')}self.data.extend(value);self.has_data=true;}
            b"id" if !value.contains(&0)=>{self.id=Some(String::from_utf8(value.to_vec()).map_err(|_|Error::BadFrame)?);}
            _=>{}
        }Ok(None)
    }
    pub fn push(&mut self,chunk:&[u8])->SseFeed{
        let mut events=Vec::new();
        let mut consumed=0;
        if self.failed{return SseFeed{events,consumed,error:Some(Error::BadState)}}
        macro_rules! line_end { () => {
            match self.finish_line(){
                Ok(Some(e))=>events.push(e),Ok(None)=>{},
                Err(e)=>{self.failed=true;return SseFeed{events,consumed,error:Some(e)}}
            }
        }; }
        for &byte in chunk {
            if self.pending_cr && byte!=b'\n'{
                self.pending_cr=false;line_end!();
            }
            if self.event.len()>=self.limit{self.failed=true;return SseFeed{events,consumed,error:Some(Error::Capacity)}}
            self.event.push(byte);consumed+=1;
            match byte{
                b'\r'=>self.pending_cr=true,
                b'\n'=>{self.pending_cr=false;line_end!();}
                _=>self.line.push(byte),
            }
        }SseFeed{events,consumed,error:None}
    }
    pub fn eof(&mut self)->Result<(Vec<SseEvent>,Vec<u8>)>{
        let mut events=Vec::new();
        if self.pending_cr&&!self.failed{self.pending_cr=false;if let Some(e)=self.finish_line()?{events.push(e)}}
        Ok((events,std::mem::take(&mut self.event)))
    }
}

pub mod http;
