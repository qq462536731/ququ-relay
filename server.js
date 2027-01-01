// ququ-chat 自建中继 (Render/Serv00/任意Node) — 只转发AES密文,不解密
// 协议: wss://host/ws?role=app|bridge&token=SECRET
// 客户端发 {"id":"唯一id","to":"app|bridge","payload":"密文字符串"}
// 中继回 {"type":"ack","id":...} 给发送方;对方在线直推 {"type":"msg","id","payload"}
// 对方回 {"type":"ack","id"} 后删队列;不在线存内存队列(上限2000条/7天),上线补发
// 注意:Render免费版文件系统临时,重启丢内存队列——靠app/桥两端outbox未ACK重发兜底
const http = require('http');
const { WebSocketServer } = require('ws');
const SECRET = process.env.RELAY_SECRET || '';
const PORT = process.env.PORT || 8080;
const queues = { app: new Map(), bridge: new Map() }; // id -> {payload, ts}
const peers = { app: new Set(), bridge: new Set() };
const TTL = 7 * 24 * 3600e3, CAP = 2000;

const server = http.createServer((req, res) => {
  if (req.url === '/health') { res.end('ok'); return; }
  res.writeHead(404); res.end();
});
const wss = new WebSocketServer({ noServer: true });
server.on('upgrade', (req, socket, head) => {
  const u = new URL(req.url, 'http://x');
  const role = u.searchParams.get('role');
  if (u.pathname !== '/ws' || !['app', 'bridge'].includes(role) ||
      (SECRET && u.searchParams.get('token') !== SECRET)) { socket.destroy(); return; }
  wss.handleUpgrade(req, socket, head, ws => { ws.role = role; wss.emit('connection', ws); });
});
wss.on('connection', ws => {
  peers[ws.role].add(ws);
  for (const [id, m] of queues[ws.role])
    ws.send(JSON.stringify({ type: 'msg', id, payload: m.payload }));
  ws.on('message', raw => {
    let o; try { o = JSON.parse(raw); } catch { return; }
    if (o.type === 'ack') { queues[ws.role].delete(o.id); return; }
    if (o.type === 'ping') { ws.send('{"type":"pong"}'); return; }
    const to = o.to === 'app' ? 'app' : 'bridge';
    if (!o.id || typeof o.payload !== 'string' || o.payload.length > 512 * 1024) return;
    const q = queues[to];
    if (q.size >= CAP) q.delete(q.keys().next().value);
    q.set(o.id, { payload: o.payload, ts: Date.now() });
    for (const p of peers[to]) if (p.readyState === 1)
      p.send(JSON.stringify({ type: 'msg', id: o.id, payload: o.payload }));
    ws.send(JSON.stringify({ type: 'ack', id: o.id })); // 已入队确认
  });
  ws.on('close', () => peers[ws.role].delete(ws));
});
setInterval(() => { const now = Date.now();
  for (const q of Object.values(queues))
    for (const [id, m] of q) if (now - m.ts > TTL) q.delete(id);
}, 3600e3);
server.listen(PORT, () => console.log('relay on', PORT));
