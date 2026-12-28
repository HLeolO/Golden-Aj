/**
 * Aero Brainrot Feed — Cloudflare Worker + Durable Object
 * ---------------------------------------------------------------------------
 * Relay 24/7 (serverless, sem PC) + logs no Discord por webhook, de minuto
 * em minuto, via Cron Trigger. NÃO precisa de bot do Discord.
 *
 * Endpoints:
 *   POST /api/report         X-Feed-Key          body = finding JSON
 *   GET  /api/feed?since=TS   X-Feed-Key / ?key= -> { findings:[], users:N }
 *   GET  /api/feed/ws?key=K                       -> WebSocket (push)
 *   GET  /api/stats                               -> { users, buffered }
 *   (interno) GET /api/flush  X-Feed-Key          -> findings desde o último flush
 *
 * Cron (ver wrangler.toml, "* * * * *"): o handler scheduled() pede o lote do
 * último minuto ao Durable Object e envia-o ao webhook do Discord.
 *
 * Secrets:  wrangler secret put FEED_KEY
 *           wrangler secret put DISCORD_WEBHOOK   (opcional; sem ele não há logs)
 *
 * finding = { name, income, players, max, placeId, jobId, by }
 * O servidor carimba t (unix seconds) e ignora o t do cliente.
 */

const MAX_BUFFER = 300;
const MAX_AGE_MS = 120 * 1000;
const DISCORD_MAX_LINES = 15;

export default {
  async fetch(request, env) {
    const id = env.FEED_ROOM.idFromName("global");
    return env.FEED_ROOM.get(id).fetch(request);
  },

  // Corre a cada minuto (Cron Trigger). Puxa o lote do minuto e manda ao Discord.
  async scheduled(event, env, ctx) {
    ctx.waitUntil(flushToDiscord(env));
  },
};

async function flushToDiscord(env) {
  const webhook = env.DISCORD_WEBHOOK;
  if (!webhook) return; // sem webhook configurado, não faz nada

  const id = env.FEED_ROOM.idFromName("global");
  const stub = env.FEED_ROOM.get(id);
  const res = await stub.fetch("https://do/api/flush", {
    headers: { "X-Feed-Key": env.FEED_KEY || "" },
  });
  if (!res.ok) return;
  const data = await res.json();
  const findings = data.findings || [];
  if (findings.length === 0) return; // nada novo este minuto -> não spamma o canal

  const payload = buildDiscordPayload(findings);
  await fetch(webhook, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
}

function formatNum(n) {
  n = Number(n) || 0;
  return n.toString().replace(/\B(?=(\d{3})+(?!\d))/g, ",");
}

export function buildDiscordPayload(findings) {
  const sorted = [...findings].sort((a, b) => (b.income || 0) - (a.income || 0));
  const shown = sorted.slice(0, DISCORD_MAX_LINES);
  const lines = shown.map((f) => {
    const link = `https://www.roblox.com/games/start?placeId=${f.placeId}&gameInstanceId=${encodeURIComponent(f.jobId)}`;
    const safeName = String(f.name).replace(/[`*_~|]/g, "").slice(0, 48);
    return `**${safeName}** — $${formatNum(f.income)}/s · ${f.players || "?"}/${f.max || "?"} · [join](${link})`;
  });
  const extra = sorted.length - shown.length;
  if (extra > 0) lines.push(`_+${extra} mais…_`);

  return {
    username: "Aero Brainrot Feed",
    embeds: [
      {
        title: `Brainrots no último minuto (${findings.length})`,
        description: lines.join("\n").slice(0, 4000),
        color: 0xffb428,
        timestamp: new Date().toISOString(),
      },
    ],
  };
}

export class FeedRoom {
  constructor(state, env) {
    this.state = state;
    this.env = env;
    this.buffer = [];
    this.sockets = new Set();
    this.seq = 0;          // id monotónico por finding (robusto a relógio de 1s)
    this.lastFlushSeq = 0; // findings com _seq > lastFlushSeq ainda não foram ao Discord
  }

  key(request, url) {
    return request.headers.get("X-Feed-Key") || url.searchParams.get("key") || "";
  }
  authed(request, url) {
    const expected = this.env.FEED_KEY || "";
    if (!expected) return true;
    return this.key(request, url) === expected;
  }
  prune(now) {
    const cutoff = now - MAX_AGE_MS;
    this.buffer = this.buffer.filter((f) => f.t * 1000 >= cutoff);
    if (this.buffer.length > MAX_BUFFER) this.buffer = this.buffer.slice(-MAX_BUFFER);
  }
  broadcast(payload) {
    const text = JSON.stringify(payload);
    for (const ws of this.sockets) {
      try { ws.send(text); } catch (_) { this.sockets.delete(ws); }
    }
  }
  json(obj, status = 200) {
    return new Response(JSON.stringify(obj), {
      status,
      headers: { "Content-Type": "application/json", "Access-Control-Allow-Origin": "*" },
    });
  }

  async fetch(request) {
    const url = new URL(request.url);
    const path = url.pathname;
    const now = Date.now();

    if (path === "/api/feed/ws") {
      if (!this.authed(request, url)) return new Response("unauthorized", { status: 401 });
      if (request.headers.get("Upgrade") !== "websocket") return new Response("expected websocket", { status: 426 });
      const pair = new WebSocketPair();
      const client = pair[0], server = pair[1];
      server.accept();
      this.sockets.add(server);
      this.prune(now);
      try { server.send(JSON.stringify({ findings: this.buffer, users: this.sockets.size })); } catch (_) {}
      const drop = () => this.sockets.delete(server);
      server.addEventListener("close", drop);
      server.addEventListener("error", drop);
      return new Response(null, { status: 101, webSocket: client });
    }

    if (path === "/api/report" && request.method === "POST") {
      if (!this.authed(request, url)) return this.json({ ok: false, error: "unauthorized" }, 401);
      let body;
      try { body = await request.json(); } catch (_) { return this.json({ ok: false, error: "bad json" }, 400); }

      const name = typeof body.name === "string" ? body.name.slice(0, 80) : "";
      const income = Number(body.income);
      const players = Number(body.players);
      const max = Number(body.max);
      const placeId = Number(body.placeId);
      const jobId = typeof body.jobId === "string" ? body.jobId.slice(0, 80) : "";
      const by = typeof body.by === "string" ? body.by.slice(0, 40) : "";

      if (!name || !jobId || !Number.isFinite(income) || !Number.isFinite(placeId)) {
        return this.json({ ok: false, error: "invalid finding" }, 400);
      }

      const finding = {
        name,
        income: Number.isFinite(income) ? income : 0,
        players: Number.isFinite(players) ? players : 0,
        max: Number.isFinite(max) ? max : 0,
        placeId, jobId, by,
        t: Math.floor(now / 1000),
        _seq: ++this.seq,
      };

      this.buffer = this.buffer.filter((f) => f.jobId !== jobId);
      this.buffer.push(finding);
      this.prune(now);
      this.broadcast({ findings: [finding], users: this.sockets.size });
      return this.json({ ok: true });
    }

    // Interno: devolve findings desde o último flush e avança o marcador.
    if (path === "/api/flush" && request.method === "GET") {
      if (!this.authed(request, url)) return this.json({ ok: false, error: "unauthorized" }, 401);
      this.prune(now);
      const findings = this.buffer.filter((f) => f._seq > this.lastFlushSeq);
      this.lastFlushSeq = this.seq;
      return this.json({ findings });
    }

    if (path === "/api/feed" && request.method === "GET") {
      if (!this.authed(request, url)) return this.json({ ok: false, error: "unauthorized" }, 401);
      this.prune(now);
      const since = Number(url.searchParams.get("since")) || 0;
      const findings = since > 0 ? this.buffer.filter((f) => f.t >= since) : this.buffer;
      return this.json({ findings, users: this.sockets.size });
    }

    if (path === "/api/stats") {
      this.prune(now);
      return this.json({ users: this.sockets.size, buffered: this.buffer.length });
    }

    if (request.method === "OPTIONS") {
      return new Response(null, {
        headers: {
          "Access-Control-Allow-Origin": "*",
          "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
          "Access-Control-Allow-Headers": "Content-Type, X-Feed-Key",
        },
      });
    }

    return new Response("Aero Brainrot Feed", { status: 200 });
  }
}
