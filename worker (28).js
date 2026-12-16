import { DurableObject } from "cloudflare:workers";
const MAX = 6, TICK = 30000, CH = 600000, TICKS = [3000, 5000, 10000, 15000, 20000, 25000, 30000, 60000];
const CORS = { "access-control-allow-origin": "*" };
const hash = async (p) => [...new Uint8Array(await crypto.subtle.digest("SHA-256", new TextEncoder().encode("wg:" + p)))].map((b) => b.toString(16).padStart(2, "0")).join("");
export default {
  async fetch(req, env) {
    const u = new URL(req.url);
    if (u.pathname === "/ws") {
      const code = u.searchParams.get("room") || "";
      if (!/^\d{6}$/.test(code)) return new Response("bad room", { status: 400 });
      if (req.headers.get("Upgrade") !== "websocket") return new Response("ws only", { status: 426 });
      return env.ROOMS.get(env.ROOMS.idFromName(code)).fetch(req);
    }
    if (u.pathname === "/rooms") return env.LOBBY.get(env.LOBBY.idFromName("main")).fetch(new Request("https://l/list"));
    return new Response("Dünya Hakimiyeti sunucusu çalışıyor ✅", { headers: CORS });
  },
};
export class Lobby extends DurableObject {
  async fetch(req) {
    if (req.method === "POST") {
      const b = await req.json();
      if (b.del) await this.ctx.storage.delete("r:" + b.code);
      else await this.ctx.storage.put("r:" + b.code, { ...b, ts: Date.now() });
      return new Response("ok");
    }
    const all = await this.ctx.storage.list({ prefix: "r:" }), now = Date.now(), out = [];
    for (const [k, v] of all) {
      if (now - v.ts > 6 * 3600e3) { await this.ctx.storage.delete(k); continue; }
      if (v.pub && v.on > 0) out.push({ code: v.code, host: v.host, n: v.n, max: v.max, on: v.on, started: v.started, pw: v.pw });
    }
    return new Response(JSON.stringify(out), { headers: { "content-type": "application/json", ...CORS } });
  }
}
export class Room extends DurableObject {
  async st() {
    if (!this.s) this.s = (await this.ctx.storage.get("s")) || { created: false, host: null, o: 0, players: {}, started: false, opts: null, tickAt: 0, turn: 0, tick: TICK, max: MAX, pub: false, pw: "", ban: [], code: "" };
    return this.s;
  }
  async save() { await this.ctx.storage.put("s", this.s); }
  online() {
    const r = [];
    for (const w of this.ctx.getWebSockets()) { if (w === this.gone) continue; const a = w.deserializeAttachment(); if (a && a.pid) r.push(a.pid); }
    return r;
  }
  leader() {
    const on = this.online(), p = this.s.players;
    return on.filter((x) => p[x]).sort((a, b) => p[a].o - p[b].o)[0] || null;
  }
  send(ws, m) { try { ws.send(JSON.stringify(m)); } catch (e) {} }
  wsOf(pid) { return this.ctx.getWebSockets().filter((w) => (w.deserializeAttachment() || {}).pid === pid); }
  roomMsg() {
    const s = this.s, on = this.online();
    return { t: "room", host: s.host, leader: this.leader(), started: s.started, opts: s.opts, tickAt: s.tickAt, tick: s.tick || TICK, now: Date.now(), max: s.max || MAX, pw: !!s.pw,
      players: Object.entries(s.players).map(([pid, p]) => ({ pid, name: p.name, c: p.c, r: !!p.r, on: on.includes(pid) })) };
  }
  bcast(m, except) { for (const w of this.ctx.getWebSockets()) if (w !== except && w !== this.gone) this.send(w, m); }
  async reg() {
    const s = this.s;
    if (!s || !s.pub || !s.code || !this.env.LOBBY) return;
    const h = s.players[s.host];
    try {
      await this.env.LOBBY.get(this.env.LOBBY.idFromName("main")).fetch("https://l/upd", { method: "POST",
        body: JSON.stringify({ code: s.code, host: h ? h.name : "?", n: Object.keys(s.players).length, max: s.max || MAX, on: this.online().length, started: s.started, pw: !!s.pw, pub: true }) });
    } catch (e) {}
  }
  push() { this.bcast(this.roomMsg()); this.ctx.waitUntil(this.reg()); }
  async fetch(req) {
    const u = new URL(req.url), s = await this.st();
    const pid = (u.searchParams.get("pid") || "").slice(0, 40), name = (u.searchParams.get("name") || "Oyuncu").slice(0, 14);
    const mk = u.searchParams.get("create") === "1", pw = (u.searchParams.get("pw") || "").slice(0, 40);
    const pair = new WebSocketPair(), [cl, sv] = Object.values(pair);
    const err = (m) => { sv.accept(); sv.send(JSON.stringify({ t: "err", m })); sv.close(1000, m); return new Response(null, { status: 101, webSocket: cl }); };
    if (!pid) return err("Kimlik yok");
    if (mk) {
      if (s.created) return err("Bu kod kullanımda, tekrar dene");
      if (pw && pw.length < 6) return err("Şifre en az 6 karakter olmalı");
      s.created = true; s.host = pid; s.code = u.searchParams.get("room");
      s.max = Math.min(MAX, Math.max(2, parseInt(u.searchParams.get("max")) || MAX));
      s.pub = u.searchParams.get("pub") === "1"; s.pw = pw ? await hash(pw) : ""; s.ban = [];
    } else if (!s.created) return err("Böyle bir sunucu yok");
    if ((s.ban || []).includes(pid)) return err("Bu sunucudan atıldın");
    if (!s.players[pid]) {
      if (s.pw && (await hash(pw)) !== s.pw) return err(pw ? "Şifre yanlış" : "Bu sunucu şifreli");
      if (Object.keys(s.players).length >= (s.max || MAX)) return err("Sunucu dolu (" + (s.max || MAX) + "/" + (s.max || MAX) + ")");
      s.players[pid] = { name, c: null, o: ++s.o, r: false };
    } else s.players[pid].name = name;
    if (!s.players[s.host]) s.host = pid;
    await this.save();
    for (const o of this.wsOf(pid)) { try { o.close(4000, "Başka yerden bağlandın"); } catch (e) {} }
    this.ctx.acceptWebSocket(sv);
    sv.serializeAttachment({ pid });
    if (s.started) {
      const snap = await this.ctx.storage.get("snap");
      if (snap) this.sendSnap(sv, snap);
      if (!s.tickAt || s.tickAt < Date.now() - (s.tick || TICK)) await this.arm();
    }
    this.push();
    return new Response(null, { status: 101, webSocket: cl });
  }
  sendSnap(ws, z) {
    const id = "s" + Date.now(), n = Math.ceil(z.length / CH) || 1;
    for (let i = 0; i < n; i++) this.send(ws, { t: "snap", id, i, n, d: z.slice(i * CH, (i + 1) * CH) });
  }
  async flush() { if (this.pending) { const z = this.pending; this.pending = null; this.lastPut = Date.now(); await this.ctx.storage.put("snap", z); } }
  async arm() { this.s.tickAt = Date.now() + (this.s.tick || TICK); await this.save(); await this.ctx.storage.setAlarm(this.s.tickAt); }
  async alarm() {
    const s = await this.st();
    if (!s.started || !this.online().length) { s.tickAt = 0; await this.save(); this.push(); return; }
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
      p.c = c; await this.save(); this.push();
    } else if (m.t === "ready") {
      p.r = !!m.r; await this.save(); this.push();
    } else if (m.t === "cfg") {
      if (pid !== s.host || !TICKS.includes(m.tick)) return;
      s.tick = m.tick;
      if (s.started) await this.arm(); else await this.save();
      this.push();
    } else if (m.t === "kick") {
      const t = s.players[m.pid];
      if (pid !== s.host || !t || m.pid === pid) return;
      delete s.players[m.pid]; s.ban = [...(s.ban || []), m.pid]; await this.save();
      for (const w of this.wsOf(m.pid)) { this.send(w, { t: "kicked" }); try { w.close(4001, "Atıldın"); } catch (e) {} }
      this.push();
    } else if (m.t === "host") {
      if (pid !== s.host || !s.players[m.pid] || m.pid === pid) return;
      s.host = m.pid; await this.save(); this.push();
    } else if (m.t === "start") {
      if (pid !== s.host || s.started || !p.c) return;
      const on = this.online();
      if (Object.entries(s.players).some(([k, q]) => on.includes(k) && k !== s.host && !(q.r && q.c))) return this.send(ws, { t: "err", m: "Herkes ülke seçip hazır olmalı" });
      s.started = true; s.opts = m.opts || {}; await this.arm(); this.push();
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
      if (lw && lead !== pid) this.send(lw, { t: "act", c: p.c, k: m.k, ds: m.ds, sel: m.sel, id: m.id, mv: m.mv, ok: m.ok, type: m.type, to: m.to, n: m.n, ui: m.ui });
    } else if (m.t === "save") {
      const lw = lead && this.wsOf(lead)[0];
      if (lw) this.send(lw, { t: "reqsnap", save: true });
    } else if (m.t === "leave") {
      if (!s.started) {
        delete s.players[pid];
        if (s.host === pid) s.host = Object.keys(s.players)[0] || null;
        await this.save();
      }
      try { ws.close(1000, "bye"); } catch (e) {}
      this.gone = ws; this.push();
    }
  }
  async webSocketClose(ws) {
    try { ws.close(); } catch (e) {}
    this.gone = ws; await this.flush(); await this.st(); this.push();
  }
  async webSocketError(ws) { await this.webSocketClose(ws); }
}
