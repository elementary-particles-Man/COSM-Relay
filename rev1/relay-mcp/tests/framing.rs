use relay_mcp::*;
use tokio::io::BufReader;
#[tokio::test(flavor="current_thread")]
async fn stdio_exact_and_partial(){
    let mut r=BufReader::new(&b" {  \"a\":1 }\r\npartial"[..]);let mut f=StdioReader::new(64);
    assert_eq!(f.read(&mut r).await,FrameRead::Complete(b" {  \"a\":1 }\r\n".to_vec()));
    assert_eq!(f.read(&mut r).await,FrameRead::Incomplete(b"partial".to_vec()));
    assert_eq!(f.read(&mut r).await,FrameRead::End);
}
#[tokio::test(flavor="current_thread")]
async fn oversize_explicit(){
    let mut r=BufReader::new(&b"123456789\n"[..]);let mut f=StdioReader::new(4);
    assert_eq!(f.read(&mut r).await,FrameRead::Oversize(b"1234".to_vec()));
}
#[test]
fn sse_every_byte_boundary(){
    let original=b"id: 1\r\ndata: abc\r\ndata: def\r\n\r\n";
    for i in 0..=original.len(){
        let mut f=SseReader::new(128);
        let a=f.push(&original[..i]);assert_eq!(a.error,None);let b=f.push(&original[i..]);assert_eq!(b.error,None);let mut events=a.events;events.extend(b.events);
        assert_eq!(events.len(),1);assert_eq!(events[0].wire,original);assert_eq!(events[0].data,Some(b"abc\ndef".to_vec()));
        assert_eq!(events[0].id.as_deref(),Some("1"));
    }
}
