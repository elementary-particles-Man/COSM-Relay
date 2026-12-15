//! Opt-in local observer. Existing relay delivery and worker ownership are unchanged.
//! CSE/CLEAR and browser adapters are deliberately not implemented here.
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::os::unix::fs::{FileTypeExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const POLL: Duration = Duration::from_secs(60);
const GRACE: u64 = 120;
const MAX_LINE: u64 = 1024 * 1024;
type R<T> = Result<T, Box<dyn std::error::Error>>;
type ToolSpec = (&'static str, &'static str, &'static [(&'static str, &'static str)]);
fn now() -> u64 { SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs() }
fn err(msg: &str) -> Box<dyn std::error::Error> { io::Error::other(msg).into() }
fn hash(s: &str) -> String { format!("{:x}", Sha256::digest(s.as_bytes())) }
fn random() -> R<String> {
    let mut b = [0u8; 32];
    File::open("/dev/urandom")?.read_exact(&mut b)?;
    Ok(b.iter().map(|v| format!("{v:02x}")).collect::<Vec<_>>().join(""))
}
fn field<'a>(v: &'a Value, k: &str) -> R<&'a str> {
    v.get(k).and_then(Value::as_str).filter(|s| !s.is_empty()).ok_or_else(|| err(k))
}
// Linux PID plus start time and boot ID. A claimed PID is NOT an authenticated caller.
fn process_identity(pid: u32) -> io::Result<String> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat"))?;
    let (_, rest) = stat.rsplit_once(')').ok_or_else(|| io::Error::other("invalid proc stat"))?;
    let start = rest.split_whitespace().nth(19).ok_or_else(|| io::Error::other("missing start time"))?;
    let boot = fs::read_to_string("/proc/sys/kernel/random/boot_id")?;
    Ok(format!("{}:{pid}:{start}", boot.trim()))
}
#[derive(Clone, Serialize, Deserialize)]
struct Actor {
    id: String, token_hash: String, pid: u32, identity: String,
    attributes: Value, preferences: Value, last_seen: u64,
    probe_at: Option<u64>, alerted: bool,
}
#[derive(Clone, Serialize, Deserialize)]
struct Task {
    id: String, caller: String, worker: String, payload: Value,
    status: String, report: Value, last_update: u64,
    probe_at: Option<u64>, alerted: bool,
}
#[derive(Clone, Serialize, Deserialize)]
struct Notice { id: String, to: String, kind: String, task: Option<String>, message: String }
#[derive(Default, Clone, Serialize, Deserialize)]
struct Change {
    actor: Option<Actor>, task: Option<Task>,
    notices: Vec<Notice>, ack: Option<String>, activity: Option<Value>,
}
#[derive(Default)]
struct State {
    actors: BTreeMap<String, Actor>,
    tasks: BTreeMap<String, Task>,
    notices: BTreeMap<String, Notice>,
    seq: u64,
}
impl State {
    fn apply(&mut self, c: Change) {
        if let Some(a) = c.actor { self.actors.insert(a.id.clone(), a); }
        if let Some(t) = c.task { self.tasks.insert(t.id.clone(), t); }
        for n in c.notices { self.notices.insert(n.id.clone(), n); }
        if let Some(id) = c.ack { self.notices.remove(&id); }
        self.seq += 1;
    }
    fn open(dir: &Path) -> R<Self> {
        let mut state = Self::default();
        let mut paths = fs::read_dir(dir)?.map(|e| e.map(|e| e.path())).collect::<io::Result<Vec<_>>>()?;
        paths.sort();
        for p in paths {
            if p.extension().and_then(|s| s.to_str()) != Some("json") { continue; }
            if p.file_name().and_then(|s| s.to_str()) != Some(format!("{:020}.json", state.seq+1).as_str()) {
                return Err(err("journal gap or unexpected file"));
            }
            let change: Change = serde_json::from_reader(File::open(p)?)?;
            state.apply(change);
        }
        Ok(state)
    }
    fn commit(&mut self, dir: &Path, c: Change) -> R<()> {
        let n = self.seq + 1;
        let tmp = dir.join(format!("{n:020}.{}.tmp", random()?));
        let final_path = dir.join(format!("{n:020}.json"));
        let mut f = OpenOptions::new().write(true).create_new(true).mode(0o600).open(&tmp)?;
        serde_json::to_writer(&mut f, &c)?;
        f.write_all(b"\n")?;
        f.sync_all()?;
        // Atomic no-overwrite publication, then directory sync. A failure stops the daemon.
        fs::hard_link(&tmp, &final_path)?;
        fs::remove_file(&tmp)?;
        File::open(dir)?.sync_all()?;
        self.apply(c);
        Ok(())
    }
    fn actor(&self, a: &Value) -> R<Actor> {
        let id = field(a, "actor_id")?;
        let token = field(a, "token")?;
        let actor = self.actors.get(id).ok_or_else(|| err("not registered"))?;
        if actor.token_hash != hash(token) { return Err(err("not authorized")); }
        if process_identity(actor.pid).ok().as_ref() != Some(&actor.identity) {
            return Err(err("registered process unavailable or replaced"));
        }
        Ok(actor.clone())
    }
}
fn notice(to: &str, kind: &str, task: Option<&str>, msg: &str) -> R<Notice> {
    Ok(Notice { id: random()?, to: to.into(), kind: kind.into(),
        task: task.map(str::to_owned), message: msg.into() })
}
fn terminal(s: &str) -> bool { matches!(s, "completed" | "failed" | "cancelled") }
fn record(kind: &str, actor: &str, time: u64, body: Value) -> Value {
    json!({"kind":kind,"actor_id":actor,"observed_at":time,"body":body})
}
// Validation and reduction are separate from journal I/O.
fn request(s: &State, method: &str, a: &Value, time: u64) -> R<(Value, Option<Change>)> {
    if method == "discover" {
        return Ok((json!({"service":"COSM-Relay","schema":1,"poll_seconds":60,
            "message":"Relayです。利用を希望する主体は登録してください。"}), None));
    }
    if method == "register" {
        let pid = a.get("pid").and_then(Value::as_u64).and_then(|v| u32::try_from(v).ok())
            .filter(|v| *v > 0).ok_or_else(|| err("invalid pid"))?;
        let identity = process_identity(pid)?;
        let attrs = a.get("attributes").filter(|v| v.is_object()).ok_or_else(|| err("attributes"))?.clone();
        let prefs = a.get("preferences").filter(|v| v.is_object()).ok_or_else(|| err("preferences"))?.clone();
        let id = random()?;
        let token = random()?;
        let actor = Actor { id:id.clone(), token_hash:hash(&token), pid, identity,
            attributes:attrs, preferences:prefs, last_seen:time, probe_at:None, alerted:false };
        let c = Change { actor:Some(actor), activity:Some(record("registered",&id,time,
            json!({"pid":pid,"pid_source":"caller_claim","process_identity_observed":true}))), ..Default::default() };
        return Ok((json!({"actor_id":id,"token":token}),Some(c)));
    }
    let mut actor = s.actor(a)?;
    let id = actor.id.clone();
    let mut c = Change::default();
    let value = match method {
        "heartbeat" => {
            actor.last_seen = time; actor.probe_at = None; actor.alerted = false;
            c.actor = Some(actor);
            c.activity = Some(record("heartbeat",&id,time,a.get("status").cloned().unwrap_or(Value::Null)));
            json!({"ok":true})
        }
        "record_prompt" | "record_message" => {
            let payload = a.get("payload").ok_or_else(|| err("payload"))?.clone();
            let from = if method == "record_prompt" { "user_reported".to_string() } else { id.clone() };
            let to = if method == "record_prompt" { id.clone() } else { field(a,"to")?.to_owned() };
            if !s.actors.contains_key(&to) { return Err(err("unknown recipient")); }
            c.activity = Some(record(method,&id,time,json!({"from":from,"to":to,"payload":payload,
                "source":"participant_report"})));
            json!({"ok":true})
        }
        "record_task" => {
            let task_id = field(a,"task_id")?.to_owned();
            let worker = field(a,"worker_id")?.to_owned();
            if !s.actors.contains_key(&worker) { return Err(err("unknown worker")); }
            let payload = a.get("payload").ok_or_else(|| err("payload"))?.clone();
            if let Some(t) = s.tasks.get(&task_id) {
                if t.caller == id && t.worker == worker && t.payload == payload {
                    return Ok((json!({"task_id":task_id,"duplicate":true}),None));
                }
                return Err(err("task ID conflict"));
            }
            c.task = Some(Task { id:task_id.clone(),caller:id.clone(),worker,
                payload,status:"unconfirmed".into(),report:Value::Null,last_update:time,probe_at:None,alerted:false });
            c.activity = Some(record("task_recorded",&id,time,json!({"task_id":task_id})));
            json!({"task_id":task_id,"recorded":true,"dispatched_by_observer":false})
        }
        "report" => {
            let task_id = field(a,"task_id")?;
            let mut t = s.tasks.get(task_id).filter(|t| t.worker == id).ok_or_else(|| err("unknown task or not worker"))?.clone();
            let status = field(a,"status")?;
            if !matches!(status,"working"|"input_required"|"completed"|"failed"|"cancelled") { return Err(err("invalid status")); }
            let report = a.get("report").ok_or_else(|| err("report"))?.clone();
            if terminal(&t.status) {
                if t.status == status && t.report == report { return Ok((json!({"ok":true,"duplicate":true}),None)); }
                return Err(err("terminal task cannot be changed"));
            }
            let changed = t.status != status;
            t.status = status.into(); t.report = report; t.last_update = time; t.probe_at = None; t.alerted = false;
            actor.last_seen = time; actor.probe_at = None; actor.alerted = false;
            c.actor = Some(actor);
            if terminal(status) || (changed && status == "input_required") {
                let msg = match status {
                    "completed" => "依頼した作業が終了したようです。MCPで結果を確認してください。",
                    "failed" => "依頼した作業が異常終了したとの報告です。MCPで確認してください。",
                    "cancelled" => "依頼した作業が中断されたとの報告です。MCPで確認してください。",
                    _ => "作業主体が入力を要求しています。MCPで確認してください。",
                };
                c.notices.push(notice(&t.caller,status,Some(task_id),msg)?);
            }
            c.task = Some(t);
            c.activity = Some(record("task_report",&id,time,json!({"task_id":task_id,"status":status})));
            json!({"ok":true})
        }
        "get_task" => {
            let t = s.tasks.get(field(a,"task_id")?).filter(|t| t.caller == id || t.worker == id)
                .ok_or_else(|| err("unknown task or not authorized"))?;
            return Ok((serde_json::to_value(t)?,None));
        }
        "inbox" => return Ok((json!({"notices":s.notices.values().filter(|n|n.to==id).collect::<Vec<_>>()}),None)),
        "ack" => {
            let n = field(a,"notice_id")?;
            if s.notices.get(n).is_none_or(|n| n.to != id) { return Err(err("unknown notice or not authorized")); }
            c.ack = Some(n.into());
            c.activity = Some(record("notice_ack",&id,time,json!({"notice_id":n})));
            json!({"ok":true})
        }
        _ => return Err(err("unknown tool")),
    };
    Ok((value, Some(c)))
}
fn tick(s: &mut State, dir: &Path, time: u64) -> R<()> {
    for mut a in s.actors.values().cloned().collect::<Vec<_>>() {
        let identity = process_identity(a.pid);
        let liveness = match identity {
            Ok(ref actual) if actual == &a.identity => "present",
            Ok(_) => "replaced",
            Err(ref e) if e.kind() == io::ErrorKind::NotFound => "absent",
            Err(_) => "unknown",
        };
        if liveness == "present" && time.saturating_sub(a.last_seen) < GRACE { continue; }
        let mut c = Change::default();
        if a.probe_at.is_none() {
            a.probe_at = Some(time);
            c.notices.push(notice(&a.id,"status_request",None,"状況を報告してください。")?);
        } else if !a.alerted && time.saturating_sub(a.probe_at.unwrap_or(time)) >= GRACE {
            a.alerted = true;
            let owners = s.tasks.values().filter(|t|t.worker==a.id && !terminal(&t.status))
                .map(|t|t.caller.clone()).collect::<std::collections::BTreeSet<_>>();
            for owner in owners { c.notices.push(notice(&owner,"agent_abnormal",None,
                "作業主体の状態を確認できません。MCPで状況を確認してください。")?); }
        } else { continue; }
        c.activity = Some(record("agent_watch",&a.id,time,json!({"process":liveness,"probe_at":a.probe_at,"alerted":a.alerted})));
        c.actor = Some(a);
        s.commit(dir,c)?;
    }
    for mut t in s.tasks.values().cloned().collect::<Vec<_>>() {
        if terminal(&t.status) || t.status == "input_required" || time.saturating_sub(t.last_update) < GRACE { continue; }
        let mut c = Change::default();
        if t.probe_at.is_none() {
            t.probe_at = Some(time);
            c.notices.push(notice(&t.worker,"task_status_request",Some(&t.id),"このTaskの進捗と状況を報告してください。")?);
        } else if !t.alerted && time.saturating_sub(t.probe_at.unwrap_or(time)) >= GRACE {
            t.alerted = true;
            c.notices.push(notice(&t.caller,"task_abnormal",Some(&t.id),"作業状況を確認できません。MCPで確認してください。")?);
        } else { continue; }
        c.activity = Some(record("task_watch",&t.worker,time,json!({"task_id":t.id,"probe_at":t.probe_at,"alerted":t.alerted})));
        c.task = Some(t);
        s.commit(dir,c)?;
    }
    Ok(())
}
fn read_line(r: impl BufRead) -> R<String> {
    let mut line=String::new();
    r.take(MAX_LINE+1).read_line(&mut line)?;
    if line.len() as u64 > MAX_LINE || !line.ends_with('\n') { return Err(err("invalid or oversized frame")); }
    Ok(line)
}
fn bind_observer_socket(sock: &Path) -> io::Result<UnixListener> {
    match UnixListener::bind(sock) {
        Ok(listener) => Ok(listener),
        Err(bind_error) if bind_error.kind() == io::ErrorKind::AddrInUse => {
            let metadata = fs::symlink_metadata(sock)?;
            if !metadata.file_type().is_socket() {
                return Err(bind_error);
            }
            match UnixStream::connect(sock) {
                Ok(_) => Err(bind_error),
                Err(probe_error)
                    if matches!(
                        probe_error.kind(),
                        io::ErrorKind::ConnectionRefused | io::ErrorKind::NotFound
                    ) => {
                        fs::remove_file(sock)?;
                        UnixListener::bind(sock)
                    }
                Err(_) => Err(bind_error),
            }
        }
        Err(error) => Err(error),
    }
}
fn serve(dir: &Path) -> R<()> {
    fs::create_dir_all(dir)?;
    let md=fs::symlink_metadata(dir)?;
    if !md.is_dir() || md.permissions().mode() & 0o077 != 0 { return Err(err("state directory must be private (0700)")); }
    // A live socket is preserved; a refused connection identifies a stale socket.
    let sock=dir.join("observer.sock");
    let listener=bind_observer_socket(&sock)?;
    struct SocketGuard(PathBuf);
    impl Drop for SocketGuard { fn drop(&mut self) { let _=fs::remove_file(&self.0); } }
    let _guard=SocketGuard(sock);
    listener.set_nonblocking(true)?;
    let journal=dir.join("events");
    fs::create_dir_all(&journal)?;
    fs::set_permissions(&journal,fs::Permissions::from_mode(0o700))?;
    let mut s=State::open(&journal)?;
    let mut last=Instant::now()-POLL;
    loop {
        if last.elapsed() >= POLL { tick(&mut s,&journal,now())?; last=Instant::now(); }
        match listener.accept() {
            Ok((mut stream,_)) => {
                stream.set_read_timeout(Some(Duration::from_secs(2)))?;
                stream.set_write_timeout(Some(Duration::from_secs(2)))?;
                let input=read_line(BufReader::new(&stream)).and_then(|l|Ok(serde_json::from_str::<Value>(&l)?));
                let response=match input.and_then(|v|request(&s,field(&v,"tool")?,v.get("arguments").unwrap_or(&Value::Null),now())) {
                    Ok((result,change)) => {
                        if let Some(c)=change { s.commit(&journal,c)?; }
                        json!({"ok":true,"result":result})
                    }
                    Err(e)=>json!({"ok":false,"error":e.to_string()}),
                };
                // A dropped client does not stop the daemon or erase its committed event.
                let _=writeln!(stream,"{}",response);
            }
            Err(e) if e.kind()==io::ErrorKind::WouldBlock => std::thread::sleep(Duration::from_millis(100)),
            Err(e)=>return Err(e.into()),
        }
    }
}
fn call(dir:&Path,tool:&str,args:Value)->R<Value> {
    let mut stream=UnixStream::connect(dir.join("observer.sock"))?;
    stream.set_read_timeout(Some(Duration::from_secs(4)))?;
    stream.set_write_timeout(Some(Duration::from_secs(2)))?;
    writeln!(stream,"{}",json!({"tool":tool,"arguments":args}))?;
    let line=read_line(BufReader::new(stream))?;
    Ok(serde_json::from_str(&line)?)
}
fn tools()->Value {
    let specs: &[ToolSpec]=&[
        ("discover","Discover the local observer.",&[]),
        ("register","Opt in; PID is a claim, not authentication.",&[("pid","integer"),("attributes","object"),("preferences","object")]),
        ("heartbeat","Report agent liveness.",&[("status","string")]),
        ("record_prompt","Record user instruction supplied by participant.",&[("payload","string")]),
        ("record_message","Record a message supplied by participant.",&[("to","string"),("payload","string")]),
        ("record_task","Record an already delegated task; does not dispatch it.",&[("task_id","string"),("worker_id","string"),("payload","string")]),
        ("report","Report task status and evidence.",&[("task_id","string"),("status","string"),("report","string")]),
        ("get_task","Read an authorized task.",&[("task_id","string")]),
        ("inbox","Read pending notices.",&[]),
        ("ack","Acknowledge one notice.",&[("notice_id","string")]),
    ];
    json!(specs.iter().map(|(name,description,fields)| {
        let mut properties=serde_json::Map::new();
        let mut required=Vec::new();
        if !matches!(*name,"discover"|"register") {
            for k in ["actor_id","token"] { properties.insert(k.into(),json!({"type":"string"})); required.push(k); }
        }
        for &(k,t) in *fields { properties.insert(k.into(),json!({"type":t})); required.push(k); }
        json!({"name":name,"description":description,"annotations":{"readOnlyHint":matches!(*name,"discover"|"get_task"|"inbox")},"inputSchema":{"type":"object","properties":properties,"required":required,"additionalProperties":false}})
    }).collect::<Vec<_>>())
}
fn mcp(dir:&Path)->R<()> {
    // Legacy stdio tool interface, matching the existing relay's negotiation.
    // This does not advertise the 2026 Tasks extension.
    let stdin=io::stdin(); let mut input=stdin.lock();
    let stdout=io::stdout(); let mut output=stdout.lock();
    loop {
        if input.fill_buf()?.is_empty() { break; }
        let line=read_line(&mut input)?;
        let req:Value=serde_json::from_str(&line)?;
        let Some(id)=req.get("id") else { continue; };
        let result=match req.get("method").and_then(Value::as_str) {
            Some("initialize")=>json!({"protocolVersion":"2024-11-05","serverInfo":{"name":"COSM-Relay-Observer","version":"0.1.0"},"capabilities":{"tools":{"listChanged":false}}}),
            Some("ping")=>json!({}),
            Some("tools/list")=>json!({"tools":tools()}),
            Some("tools/call")=>{
                let p=req.get("params").unwrap_or(&Value::Null);
                let r=field(p,"name").and_then(|name|call(dir,name,p.get("arguments").cloned().unwrap_or_else(||json!({}))));
                let v=match r { Ok(v)=>v, Err(e)=>json!({"ok":false,"error":e.to_string()}) };
                json!({"content":[{"type":"text","text":v.to_string()}],"isError":v.get("ok")!=Some(&Value::Bool(true))})
            }
            _=>{writeln!(output,"{}",json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"Method not found"}}))?;output.flush()?;continue;}
        };
        writeln!(output,"{}",json!({"jsonrpc":"2.0","id":id,"result":result}))?;
        output.flush()?;
    }
    Ok(())
}
fn main()->R<()> {
    let args=std::env::args().collect::<Vec<_>>();
    if args.len()!=3 {return Err(err("usage: cosm-relay-observer serve|mcp STATE_DIR"));}
    let dir=Path::new(&args[2]);
    match args[1].as_str() {"serve"=>serve(dir),"mcp"=>mcp(dir),_=>Err(err("unknown mode"))}
}
#[cfg(test)]
mod tests {
    use super::*;
    fn register(s:&mut State)->Value {
        let (result,change)=request(s,"register",&json!({"pid":std::process::id(),"attributes":{"kind":"test"},"preferences":{"return":"inbox"}}),1).unwrap();
        s.apply(change.unwrap());result
    }
    #[test]
    fn task_identity_terminal_and_owner() {
        let mut s=State::default();let a=register(&mut s);let b=register(&mut s);let outsider=register(&mut s);
        let args=json!({"actor_id":a["actor_id"],"token":a["token"],"task_id":"t","worker_id":b["actor_id"],"payload":"hello"});
        let (_,c)=request(&s,"record_task",&args,2).unwrap();s.apply(c.unwrap());
        assert!(request(&s,"record_task",&args,3).unwrap().1.is_none());
        let report=json!({"actor_id":b["actor_id"],"token":b["token"],"task_id":"t","status":"completed","report":"ok"});
        let (_,c)=request(&s,"report",&report,4).unwrap();s.apply(c.unwrap());
        assert_eq!(s.notices.len(),1);
        assert!(request(&s,"report",&report,5).unwrap().1.is_none());
        let denied=json!({"actor_id":outsider["actor_id"],"token":outsider["token"],"task_id":"t"});
        assert!(request(&s,"get_task",&denied,6).is_err());
        let mut bad=report;bad["status"]=json!("working");
        assert!(request(&s,"report",&bad,7).is_err());
    }

    #[test]
    fn watchdog_and_journal_replay() {
        let dir=std::env::temp_dir().join(format!("cosm-observer-test-{}",random().unwrap()));
        fs::create_dir(&dir).unwrap();
        let mut s=State::default();
        let register=|s:&mut State| {
            let (result,c)=request(s,"register",&json!({"pid":std::process::id(),"attributes":{},"preferences":{"return":"inbox"}}),1).unwrap();
            s.commit(&dir,c.unwrap()).unwrap();result
        };
        let a=register(&mut s);let b=register(&mut s);
        let (_,c)=request(&s,"record_task",&json!({"actor_id":a["actor_id"],"token":a["token"],"task_id":"t","worker_id":b["actor_id"],"payload":"test"}),1).unwrap();
        s.commit(&dir,c.unwrap()).unwrap();
        tick(&mut s,&dir,121).unwrap();
        assert_eq!(s.notices.values().filter(|n|n.kind=="task_status_request").count(),1);
        let seq=s.seq;
        tick(&mut s,&dir,122).unwrap();
        assert_eq!(s.seq,seq);
        tick(&mut s,&dir,241).unwrap();
        assert_eq!(s.notices.values().filter(|n|n.kind=="task_abnormal").count(),1);
        let reloaded=State::open(&dir).unwrap();
        assert_eq!(reloaded.seq,s.seq);
        assert_eq!(reloaded.notices.len(),s.notices.len());
        assert!(reloaded.tasks["t"].alerted);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn stale_socket_is_recovered_without_replacing_active_server() {
        let dir = std::env::temp_dir().join(format!("cosm-observer-socket-{}", random().unwrap()));
        fs::create_dir(&dir).unwrap();
        let sock = dir.join("observer.sock");

        let active = bind_observer_socket(&sock).unwrap();
        assert!(bind_observer_socket(&sock).is_err());
        drop(active);

        let recovered = bind_observer_socket(&sock).unwrap();
        drop(recovered);
        fs::remove_file(sock).unwrap();
        fs::remove_dir(dir).unwrap();
    }

    #[test]
    fn changed_process_identity_is_rejected() {
        let mut state = State::default();
        let actor = register(&mut state);
        let actor_id = actor["actor_id"].as_str().unwrap();
        state.actors.get_mut(actor_id).unwrap().identity.push_str(":stale");
        let args = json!({
            "actor_id": actor["actor_id"],
            "token": actor["token"],
            "status": "alive"
        });
        assert!(request(&state, "heartbeat", &args, 2).is_err());
    }
}
