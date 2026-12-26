// Skitter relay: keeps an encrypted record of each game and passes new entries to everyone in the room.
// The phones encrypt every entry with a key from the game link, so this can't read them. It only notes which seat
// wrote each one. Every phone checks the moves against the rules for itself and ignores any that break them.
import { DurableObject } from "cloudflare:workers";

const ALLOWED = /^https:\/\/[a-z0-9-]+\.github\.io$/i; // to lock it to your site: /^https:\/\/YOURNAME\.github\.io$/i
const KEEP_DAYS = 30; // a game nobody has touched for this long is deleted
const MAX_SOCKETS = 20, MAX_ENTRY = 1500, MAX_ENTRIES = 4000;

export default {
  async fetch(request, env) {
    const url = new URL(request.url), m = url.pathname.match(/^\/r\/([a-z0-9]{10})\/play$/);
    if (!m) return new Response("Skitter relay is running", { status: url.pathname === "/" ? 200 : 404 });
    if (request.headers.get("Upgrade") !== "websocket") return new Response("Expected a WebSocket", { status: 426 });
    if (!ALLOWED.test(request.headers.get("Origin") || "")) return new Response("Not allowed from this site", { status: 403 });
    return env.ROOMS.get(env.ROOMS.idFromName(m[1])).fetch(request);
  }
};

const send = (ws, m) => { try { ws.send(JSON.stringify(m)); } catch {} };
const end = (ws, code, why) => { try { ws.close(code, why); } catch {} };
const hash = async s => [...new Uint8Array(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(s)))].map(b => b.toString(16).padStart(2, "0")).join("");
const slot = i => "e" + String(i).padStart(5, "0"), DAY = 864e5;
const isEntry = d => typeof d === "string" && d.length > 0 && d.length <= MAX_ENTRY;

export class Room extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.rate = new Map();
    // "are you there?" checks are answered without waking this object, so it can sleep between moves
    ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping", "pong"));
  }
  // meta: { a: creator's key hash, b: friend's key hash or null }. count: entries stored so far
  async open() {
    if (this.meta) return;
    const meta = await this.ctx.storage.get("meta"), last = await this.ctx.storage.list({ prefix: "e", reverse: true, limit: 1 });
    this.count = last.size ? Number([...last.keys()][0].slice(1)) + 1 : 0;
    this.meta = meta || null;
  }
  seat(h) { return !this.meta || !h ? null : h === this.meta.a ? "a" : h === this.meta.b ? "b" : null; }
  people(not) {
    return this.ctx.getWebSockets().filter(ws => ws !== not).map(ws => ({ ws, me: ws.deserializeAttachment() || {} })).filter(p => p.me.h);
  }
  here(not) {
    const now = Date.now(), r = { a: false, b: false, w: 0, taken: !!this.meta.b };
    for (const { ws, me } of this.people(not)) {
      const seen = this.ctx.getWebSocketAutoResponseTimestamp(ws);
      if (now - Math.max(me.at, seen ? seen.getTime() : 0) > 45000) continue; // a phone that went to sleep
      const s = this.seat(me.h); if (s) r[s] = true; else r.w++;
    }
    return r;
  }
  all(m, not) { for (const p of this.people(not)) send(p.ws, typeof m === "function" ? m(p.me) : m); }
  async keep() { // put the deletion date back, at most once a day
    const now = Date.now(), at = await this.ctx.storage.getAlarm();
    if (!at || at < now + (KEEP_DAYS - 1) * DAY) await this.ctx.storage.setAlarm(now + KEEP_DAYS * DAY);
  }

  async fetch() {
    const pair = new WebSocketPair(), client = pair[0], ws = pair[1], now = Date.now();
    // make room by closing connections that never said who they were, or belong to phones that went to sleep
    let open = 0;
    for (const s of this.ctx.getWebSockets()) {
      const me = s.deserializeAttachment() || {}, seen = this.ctx.getWebSocketAutoResponseTimestamp(s);
      if (now - Math.max(me.at || 0, seen ? seen.getTime() : 0) > (me.h ? 120000 : 10000)) end(s, 4008, "idle"); else open++;
    }
    const full = open >= MAX_SOCKETS;
    this.ctx.acceptWebSocket(ws);
    ws.serializeAttachment({ at: now });
    if (full) { send(ws, { k: "full" }); end(ws, 4004, "room full"); }
    return new Response(null, { status: 101, webSocket: client });
  }

  tooFast(ws) {
    const now = Date.now(); let r = this.rate.get(ws);
    if (!r || now - r.t > 10000) this.rate.set(ws, r = { t: now, n: 0 });
    return ++r.n > 40;
  }

  async webSocketMessage(ws, data) {
    if (data === "ping") return void ws.send("pong");
    if (typeof data !== "string" || data.length > 4096 || this.tooFast(ws)) return this.drop(ws);
    let m; try { m = JSON.parse(data); } catch { return this.drop(ws); }
    if (!m || typeof m !== "object") return this.drop(ws);
    const me = ws.deserializeAttachment() || {};

    if (m.k === "hi") {
      if (me.h || typeof m.key !== "string" || m.key.length < 16 || m.key.length > 64) return this.drop(ws);
      const h = await hash(m.key);
      await this.open();
      if (!this.meta) {
        if (!isEntry(m.create)) { send(ws, { k: "none" }); return end(ws, 4004, "no such game"); }
        this.meta = { a: h, b: null }; this.count = 1;
        await this.ctx.storage.put({ meta: this.meta, [slot(0)]: { by: "a", d: m.create } });
      }
      const from = Number.isInteger(m.since) && m.since >= 0 && m.since <= this.count ? m.since : 0;
      const rows = from < this.count ? await this.ctx.storage.list({ start: slot(from), end: "f" }) : new Map();
      ws.serializeAttachment({ h, at: Date.now() });
      if (this.seat(h)) await this.keep();
      const here = this.here();
      send(ws, { k: "ok", seat: this.seat(h), from, log: [...rows.values()].map(e => [e.by, e.d]), here });
      this.all({ k: "here", here }, ws);
      return;
    }
    if (!me.h) return this.drop(ws);
    await this.open();
    if (!this.meta) return this.drop(ws);
    const seat = this.seat(me.h);

    if (m.k === "sit" && !seat && !this.meta.b) {
      this.meta.b = me.h;
      await this.ctx.storage.put("meta", this.meta);
      await this.keep();
      this.seats();
    } else if (m.k === "free" && seat === "a") { // the creator hands the other seat to a watcher, or leaves it open
      const w = this.people().find(p => !this.seat(p.me.h));
      this.meta.b = w ? w.me.h : null;
      await this.ctx.storage.put("meta", this.meta);
      this.seats();
    } else if (m.k === "del" && seat === "a") { // only the creator can delete a game, and it goes for everyone
      const people = this.people();
      this.meta = null; this.count = 0;
      await this.ctx.storage.deleteAll();
      for (const p of people) { p.ws.serializeAttachment({ at: 0 }); send(p.ws, { k: p.ws === ws ? "deleted" : "none" }); end(p.ws, 4004, "deleted"); }
    } else if (m.k === "add" && seat) {
      if (!isEntry(m.d)) return this.drop(ws);
      if (this.count >= MAX_ENTRIES) return send(ws, { k: "worn" });
      const i = this.count++;
      await this.ctx.storage.put(slot(i), { by: seat, d: m.d });
      await this.keep();
      this.all({ k: "e", i, by: seat, d: m.d, here: this.here() });
    }
  }
  seats() { const here = this.here(); this.all(me => ({ k: "seat", seat: this.seat(me.h), here })); }

  drop(ws) { this.rate.delete(ws); end(ws, 4009, "dropped"); }
  async webSocketClose(ws) {
    this.rate.delete(ws); end(ws);
    await this.open();
    if (this.meta) this.all({ k: "here", here: this.here(ws) }, ws);
  }
  async webSocketError(ws) { return this.webSocketClose(ws); }
  async alarm() {
    if (this.people().length) return this.ctx.storage.setAlarm(Date.now() + KEEP_DAYS * DAY);
    await this.ctx.storage.deleteAll();
    this.meta = undefined;
  }
}
