import { DurableObject } from "cloudflare:workers";
const MAX = 6, TICK = 30000, CH = 600000;
export default {
  async fetch(req, env) {
    const u = new URL(req.url);
    if (u.pathname === "/ws") {
      const code = u.searchParams.get("room") || "";
      if (!/^\d{6}$/.test(code)) return new Response("bad room", { status: 400 });
      if (req.headers.get("Upgrade") !== "websocket") return new Response("ws only", { status: 426 });
      return env.ROOMS.get(env.ROOMS.idFromName(code)).fetch(req);
    }
    return new Response("Dünya Hakimiyeti sunucusu çalışıyor ✅", { headers: { "access-control-allow-origin": "*" } });
  },
};
export class Room extends DurableObject {
  async st() {
    if (!this.s) this.s = (await this.ctx.storage.get("s")) || { created: false, host: null, o: 0, players: {}, started: false, opts: null, tickAt: 0, turn: 0 };
    return this.s;
  }
  async save() { await this.ctx.storage.put("s", this.s); }
  online() {
    const r = [];
    for (const w of this.ctx.getWebSockets()) { const a = w.deserializeAttachment(); if (a && a.pid) r.push(a.pid); }
    return r;
  }
  leader() {
    const on = this.online(), p = this.s.players;
    return on.filter(x => p[x]).sort((a, b) => p[a].o - p[b].o)[0] || null;
  }
  send(ws, m) { try { ws.send(JSON.stringify(m)); } catch (e) {} }
  wsOf(pid) { return this.ctx.getWebSockets().filter(w => (w.deserializeAttachment() || {}).pid === pid); }
  roomMsg() {
    const s = this.s, on = this.online();
    return { t: "room", host: s.host, leader: this.leader(), started: s.started, opts: s.opts, tickAt: s.tickAt, now: Date.now(), max: MAX,
      players: Object.entries(s.players).map(([pid, p]) => ({ pid, name: p.name, c: p.c, on: on.includes(pid) })) };
  }
  bcast(m, except) { for (const w of this.ctx.getWebSockets()) if (w !== except) this.send(w, m); }
  async fetch(req) {
    const u = new URL(req.url), s = await this.st();
    const pid = (u.searchParams.get("pid") || "").slice(0, 40), name = (u.searchParams.get("name") || "Oyuncu").slice(0, 14);
    const mk = u.searchParams.get("create") === "1";
    const pair = new WebSocketPair(), [cl, sv] = Object.values(pair);
    const err = (m) => { sv.accept(); sv.send(JSON.stringify({ t: "err", m })); sv.close(1000, m); return new Response(null, { status: 101, webSocket: cl }); };
    if (!pid) return err("Kimlik yok");
    if (mk) { if (s.created) return err("Bu kod kullanımda, tekrar dene"); s.created = true; s.host = pid; }
    else if (!s.created) return err("Böyle bir sunucu yok");
    if (!s.players[pid]) {
      if (Object.keys(s.players).length >= MAX) return err("Sunucu dolu (6/6)");
      s.players[pid] = { name, c: null, o: ++s.o };
    } else s.players[pid].name = name;
    if (!s.players[s.host]) s.host = pid;
    await this.save();
    this.ctx.acceptWebSocket(sv);
    sv.serializeAttachment({ pid });
    if (s.started) {
      const snap = await this.ctx.storage.get("snap");
      if (snap) this.sendSnap(sv, snap);
      if (!s.tickAt || s.tickAt < Date.now() - TICK) await this.arm();
    }
    this.bcast(this.roomMsg());
    return new Response(null, { status: 101, webSocket: cl });
  }
  sendSnap(ws, z) {
    const id = "s" + Date.now(), n = Math.ceil(z.length / CH) || 1;
    for (let i = 0; i < n; i++) this.send(ws, { t: "snap", id, i, n, d: z.slice(i * CH, (i + 1) * CH) });
  }
  async flush() { if (this.pending) { const z = this.pending; this.pending = null; this.lastPut = Date.now(); await this.ctx.storage.put("snap", z); } }
  async arm() { this.s.tickAt = Date.now() + TICK; await this.save(); await this.ctx.storage.setAlarm(this.s.tickAt); }
  async alarm() {
    const s = await this.st();
    if (!s.started || !this.online().length) { s.tickAt = 0; await this.save(); this.bcast(this.roomMsg()); return; }
    await this.flush(); s.turn++; await this.arm();
    this.bcast({ t: "tick", n: s.turn, tickAt: s.tickAt, now: Date.now() });
  }
  async webSocketMessage(ws, raw) {
    const s = await this.st(), a = ws.deserializeAttachment() || {}, pid = a.pid, p = s.players[pid];
    if (!p || typeof raw !== "string") return;
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    const lead = this.leader();
    if (m.t === "pick") {
      const c = String(m.c || "").slice(0, 8);
      if (Object.entries(s.players).some(([k, q]) => k !== pid && q.c === c)) return this.send(ws, { t: "err", m: "Bu ülkeyi başka oyuncu seçti" });
      if (s.started && p.c && p.c !== c) return this.send(ws, { t: "err", m: "Oyun başladı, ülke değiştirilemez" });
      p.c = c; await this.save(); this.bcast(this.roomMsg());
    } else if (m.t === "start") {
      if (pid !== s.host || s.started || !p.c) return;
      s.started = true; s.opts = m.opts || {}; await this.arm(); this.bcast(this.roomMsg());
    } else if (m.t === "snap") {
      if (!(pid === lead || (!s.started && pid === s.host))) return;
      this.buf = this.buf || {};
      const b = this.buf[m.id] || (this.buf[m.id] = { n: m.n, parts: [], save: !!m.save, k: 0 });
      b.parts[m.i] = m.d; b.k++;
      this.bcast(m, ws);
      if (b.k >= b.n) {
        const z = b.parts.join(""); delete this.buf[m.id];
        this.pending = z;
        if (b.save || Date.now() - (this.lastPut || 0) > 10000) await this.flush();
        if (b.save) { await this.ctx.storage.put("saved", z); this.bcast({ t: "saved" }); }
      }
    } else if (m.t === "act") {
      if (!s.started || !p.c) return;
      const lw = lead && this.wsOf(lead)[0];
      if (lw && lead !== pid) this.send(lw, { t: "act", c: p.c, k: m.k, ds: m.ds, sel: m.sel, id: m.id, mv: m.mv });
    } else if (m.t === "save") {
      const lw = lead && this.wsOf(lead)[0];
      if (lw) this.send(lw, { t: "reqsnap", save: true });
    } else if (m.t === "leave") {
      if (!s.started) { delete s.players[pid]; if (s.host === pid) s.host = Object.keys(s.players)[0] || null; await this.save(); }
      try { ws.close(1000, "bye"); } catch (e) {}
      this.bcast(this.roomMsg());
    }
  }
  async webSocketClose(ws) { try { ws.close(); } catch (e) {} await this.flush(); await this.st(); this.bcast(this.roomMsg()); }
  async webSocketError(ws) { await this.webSocketClose(ws); }
}
