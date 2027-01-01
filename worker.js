// Cloudflare Workers + Durable Object 版
export class Relay {
  constructor(ctx, env) { this.ctx = ctx; this.env = env;
    ctx.storage.sql.exec(`CREATE TABLE IF NOT EXISTS q(
      id TEXT PRIMARY KEY, dest TEXT, payload TEXT, ts INTEGER)`); }
  async fetch(req) {
    const u = new URL(req.url), role = u.searchParams.get('role');
    if (!['app', 'bridge'].includes(role) ||
        (this.env.RELAY_SECRET && u.searchParams.get('token') !== this.env.RELAY_SECRET))
      return new Response('no', { status: 403 });
    const pair = new WebSocketPair(), [client, server] = Object.values(pair);
    this.ctx.acceptWebSocket(server, [role]);
    for (const r of this.ctx.storage.sql.exec(
        'SELECT id,payload FROM q WHERE dest=? ORDER BY ts', role))
      server.send(JSON.stringify({ type: 'msg', id: r.id, payload: r.payload }));
    return new Response(null, { status: 101, webSocket: client });
  }
  webSocketMessage(ws, raw) {
    const role = this.ctx.getTags(ws)[0]; let o;
    try { o = JSON.parse(raw); } catch { return; }
    if (o.type === 'ack') {
      this.ctx.storage.sql.exec('DELETE FROM q WHERE id=? AND dest=?', o.id, role); return; }
    if (o.type === 'ping') { ws.send('{"type":"pong"}'); return; }
    const to = o.to === 'app' ? 'app' : 'bridge';
    if (!o.id || typeof o.payload !== 'string' || o.payload.length > 512 * 1024) return;
    this.ctx.storage.sql.exec(
      'INSERT OR REPLACE INTO q VALUES(?,?,?,?)', o.id, to, o.payload, Date.now());
    this.ctx.storage.sql.exec('DELETE FROM q WHERE ts<?', Date.now() - 7 * 24 * 3600e3);
    for (const p of this.ctx.getWebSockets(to))
      p.send(JSON.stringify({ type: 'msg', id: o.id, payload: o.payload }));
    ws.send(JSON.stringify({ type: 'ack', id: o.id }));
  }
}
export default { fetch(req, env) {
  const u = new URL(req.url);
  if (u.pathname === '/health') return new Response('ok');
  if (u.pathname !== '/ws') return new Response('no', { status: 404 });
  return env.RELAY.get(env.RELAY.idFromName('ququ')).fetch(req);
} };
