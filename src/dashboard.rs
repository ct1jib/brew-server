use crate::state::AppState;
use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        State,
    },
    response::{Html, IntoResponse},
    Json,
};
use futures_util::SinkExt;
use std::sync::Arc;

pub async fn index() -> Html<&'static str> {
    Html(HTML)
}
pub async fn snapshot(State(state): State<Arc<AppState>>) -> Json<crate::monitor::Snapshot> {
    let i = state.inner.read().await;
    let counts = (i.clients.len(), i.subscribers.len(), i.group_clients.len());
    drop(i);
    Json(state.monitor.snapshot(counts.0, counts.1, counts.2).await)
}
pub async fn live(State(state): State<Arc<AppState>>, ws: WebSocketUpgrade) -> impl IntoResponse {
    ws.on_upgrade(move |s| live_socket(state, s))
}
async fn live_socket(state: Arc<AppState>, mut socket: WebSocket) {
    let mut rx = state.monitor.subscribe();
    while let Ok(ev) = rx.recv().await {
        if socket
            .send(Message::Text(serde_json::to_string(&ev).unwrap().into()))
            .await
            .is_err()
        {
            break;
        }
    }
}

const HTML: &str = r#"<!doctype html><html><head><meta charset=utf-8><meta name=viewport content='width=device-width,initial-scale=1'><title>TETRA Network</title><style>
:root{font-family:Inter,system-ui,sans-serif;color:#e7edf5;background:#09111c}*{box-sizing:border-box}body{margin:0}header{padding:22px 28px;border-bottom:1px solid #203047;display:flex;justify-content:space-between;align-items:center}h1{font-size:20px;margin:0}.muted{color:#8fa2b8}.wrap{padding:24px;max-width:1500px;margin:auto}.cards{display:grid;grid-template-columns:repeat(6,1fr);gap:12px}.card,.panel{background:#101b2a;border:1px solid #203047;border-radius:12px}.card{padding:16px}.n{font-size:28px;font-weight:700;margin-top:6px}.panel{margin-top:16px;padding:18px}h2{font-size:14px;text-transform:uppercase;letter-spacing:.08em;color:#8fa2b8;margin:0 0 14px}table{width:100%;border-collapse:collapse}th,td{text-align:left;padding:10px;border-bottom:1px solid #1c2a3c;font-size:13px}th{color:#8fa2b8}.pill{padding:3px 8px;border-radius:99px;background:#203047}.live{display:inline-block;width:8px;height:8px;border-radius:50%;background:#52d273;margin-right:7px}@media(max-width:900px){.cards{grid-template-columns:repeat(2,1fr)}.wrap{padding:12px}}
</style></head><body><header><h1>TETRA NETWORK MONITOR</h1><div><span class=live></span><span id=status>Live</span></div></header><main class=wrap><section class=cards><div class=card><div class=muted>BlueStations</div><div class=n id=bs>-</div></div><div class=card><div class=muted>Subscribers</div><div class=n id=subs>-</div></div><div class=card><div class=muted>Groups</div><div class=n id=groups>-</div></div><div class=card><div class=muted>Active calls</div><div class=n id=active>-</div></div><div class=card><div class=muted>Total calls</div><div class=n id=calls>-</div></div><div class=card><div class=muted>SDS</div><div class=n id=sds>-</div></div></section><section class=panel><h2>Live calls</h2><table><thead><tr><th>Type</th><th>From</th><th>To</th><th>Priority</th><th>Duration</th><th>Voice frames</th><th>UUID</th></tr></thead><tbody id=livecalls></tbody></table></section><section class=panel><h2>Recent SDS</h2><table><thead><tr><th>Time</th><th>From</th><th>To</th><th>Reports</th><th>UUID</th></tr></thead><tbody id=sdstable></tbody></table></section><section class=panel><h2>Recent calls</h2><table><thead><tr><th>Type</th><th>From</th><th>To</th><th>Start</th><th>Duration</th><th>Frames</th></tr></thead><tbody id=history></tbody></table></section></main><script>
let snap=null;const $=id=>document.getElementById(id);const dt=x=>new Date(x).toLocaleTimeString();const dur=(a,b)=>Math.max(0,Math.floor(((b||Date.now())-a)/1000))+'s';
function render(s){snap=s;$('bs').textContent=s.connected_bluestations;$('subs').textContent=s.subscribers;$('groups').textContent=s.groups;$('active').textContent=s.active_calls.length;$('calls').textContent=s.total_calls;$('sds').textContent=s.total_sds;$('livecalls').innerHTML=s.active_calls.map(c=>`<tr><td><span class=pill>${c.kind}</span></td><td>${c.source}</td><td>${c.destination}</td><td>${c.priority}</td><td>${dur(c.started_at_ms)}</td><td>${c.voice_frames}</td><td class=muted>${c.uuid.slice(0,8)}</td></tr>`).join('')||'<tr><td colspan=7 class=muted>No active calls</td></tr>';$('sdstable').innerHTML=s.recent_sds.map(x=>`<tr><td>${dt(x.at_ms)}</td><td>${x.source}</td><td>${x.destination}</td><td>${x.reports}</td><td class=muted>${x.uuid.slice(0,8)}</td></tr>`).join('')||'<tr><td colspan=5 class=muted>No SDS yet</td></tr>';$('history').innerHTML=s.recent_calls.map(c=>`<tr><td>${c.kind}</td><td>${c.source}</td><td>${c.destination}</td><td>${dt(c.started_at_ms)}</td><td>${dur(c.started_at_ms,c.ended_at_ms)}</td><td>${c.voice_frames}</td></tr>`).join('')||'<tr><td colspan=6 class=muted>No completed calls</td></tr>';}
async function refresh(){try{render(await(await fetch('/api/status')).json())}catch(e){$('status').textContent='Disconnected'}}refresh();setInterval(refresh,2000);let ws=new WebSocket((location.protocol==='https:'?'wss://':'ws://')+location.host+'/api/live');ws.onmessage=()=>refresh();ws.onclose=()=>{$('status').textContent='Reconnecting';setTimeout(()=>location.reload(),3000)};
</script></body></html>"#;
