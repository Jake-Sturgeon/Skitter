// Skitter relay: passes messages between the host's phone and everyone in the room.
// Messages are encrypted by the phones, so it can't read them, and it never decides moves. The host's phone is still the referee.
import { DurableObject } from "cloudflare:workers";

const ALLOWED = /^https:\/\/[a-z0-9-]+\.github\.io$/i; // to lock it to your site: /^https:\/\/YOURNAME\.github\.io$/i
const MAX_GUESTS = 12, MAX_SOCKETS = 20, MAX_BYTES = 65536, KEEP_DAYS = 30;

export default {
  async fetch(request, env) {
    const url = new URL(request.url), m = url.pathname.match(/^\/r\/([a-z0-9]{10})\/(host|guest)$/);
    if (!m) return new Response("Skitter relay is running", { status: url.pathname === "/" ? 200 : 404 });
    if (request.headers.get("Upgrade") !== "websocket") return new Response("Expected a WebSocket", { status: 426 });
    if (!ALLOWED.test(request.headers.get("Origin") || "")) return new Response("Not allowed from this site", { status: 403 });
    return env.ROOMS.get(env.ROOMS.idFromName(m[1])).fetch(request);
  }
};

const send = (ws, m) => { try { ws.send(JSON.stringify(m)); } catch {} };
const end = (ws, code, why) => { try { ws.close(code, why); } catch {} };
const hash = async s => [...new Uint8Array(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(s)))].map(b => b.toString(16).padStart(2, "0")).join("");

export class Room extends DurableObject {
  constructor(ctx, env) { super(ctx, env); this.rate = new Map(); }
  // role: "new" (host not proven yet), "host", "guest" or "gone"
  list(role) { return this.ctx.getWebSockets().filter(ws => (ws.deserializeAttachment() || {}).role === role); }

  async fetch(request) {
    const guest = new URL(request.url).pathname.endsWith("/guest"), now = Date.now();
    for (const ws of this.list("new")) if (now - ws.deserializeAttachment().at > 10000) end(ws, 4008, "too slow");
    const pair = new WebSocketPair(), client = pair[0], ws = pair[1];
    const full = this.ctx.getWebSockets().length >= MAX_SOCKETS || (guest && this.list("guest").length >= MAX_GUESTS);
    const host = this.list("host")[0];
    this.ctx.acceptWebSocket(ws);
    const id = crypto.randomUUID();
    if (full || (guest && !host)) {
      ws.serializeAttachment({ role: "gone" });
      send(ws, { k: full ? "full" : "nohost" });
      end(ws, 4004, "unavailable");
    } else if (guest) {
      ws.serializeAttachment({ role: "guest", id });
      send(ws, { k: "ok", id });
      send(host, { k: "in", id });
    } else ws.serializeAttachment({ role: "new", id, at: now });
    return new Response(null, { status: 101, webSocket: client });
  }

  tooFast(ws, max) {
    const now = Date.now(); let r = this.rate.get(ws);
    if (!r || now - r.t > 10000) this.rate.set(ws, r = { t: now, n: 0 });
    return ++r.n > max;
  }

  async webSocketMessage(ws, data) {
    const me = ws.deserializeAttachment() || {};
    if (me.role === "gone") return;
    if (typeof data !== "string" || data.length > MAX_BYTES || this.tooFast(ws, me.role === "host" ? 600 : 80)) return this.drop(ws, 4009);
    let m; try { m = JSON.parse(data); } catch { return this.drop(ws, 4009); }
    if (!m || typeof m !== "object") return;

    if (me.role === "new") {
      // the first host to use a code owns it, and must show the same key to come back
      if (m.k !== "host" || typeof m.key !== "string" || m.key.length < 16 || m.key.length > 64) return this.drop(ws, 4003);
      const h = await hash(m.key), owner = await this.ctx.storage.get("owner");
      if (owner && owner !== h) { send(ws, { k: "taken" }); return this.drop(ws, 4003); }
      if (!owner) await this.ctx.storage.put("owner", h);
      await this.ctx.storage.setAlarm(Date.now() + KEEP_DAYS * 864e5);
      for (const old of this.list("host")) { old.serializeAttachment({ role: "gone" }); end(old, 4001, "replaced"); }
      for (const g of this.list("guest")) { g.serializeAttachment({ role: "gone" }); end(g, 4001, "host restarted"); }
      ws.serializeAttachment({ role: "host", id: me.id });
      send(ws, { k: "ok" });
    } else if (me.role === "host") {
      const g = this.list("guest").find(g => g.deserializeAttachment().id === m.id);
      if (!g) return;
      if (m.k === "m") send(g, { k: "m", m: m.m });
      else if (m.k === "kick") { g.serializeAttachment({ role: "gone" }); end(g, 4001, "closed by host"); }
    } else if (me.role === "guest" && m.k === "m") {
      const host = this.list("host")[0];
      if (host) send(host, { k: "m", id: me.id, m: m.m });
    }
  }

  drop(ws, code) { this.left(ws); end(ws, code, "dropped"); }
  left(ws) {
    const me = ws.deserializeAttachment() || {};
    this.rate.delete(ws);
    try { ws.serializeAttachment({ role: "gone" }); } catch {}
    const host = this.list("host").find(h => h !== ws);
    if (!host) for (const g of this.list("guest")) { g.serializeAttachment({ role: "gone" }); end(g, 4001, "host left"); }
    else if (me.role === "guest") send(host, { k: "out", id: me.id });
    else if (!me.role) send(host, { k: "here", ids: this.list("guest").map(g => g.deserializeAttachment().id) });
  }
  async webSocketClose(ws) { this.left(ws); try { ws.close(); } catch {} }
  async webSocketError(ws) { this.left(ws); }
  async alarm() { // forget rooms nobody has hosted for a month
    if (this.ctx.getWebSockets().length) await this.ctx.storage.setAlarm(Date.now() + KEEP_DAYS * 864e5);
    else await this.ctx.storage.deleteAll();
  }
}
