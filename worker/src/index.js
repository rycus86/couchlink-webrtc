import { DurableObject } from "cloudflare:workers";

const CORS_HEADERS = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET, OPTIONS",
  "Access-Control-Allow-Headers": "Content-Type"
};

export default {
  async fetch(request, env) {
    const url = new URL(request.url);

    if (request.method === "OPTIONS") {
      return new Response(null, { status: 204, headers: CORS_HEADERS });
    }

    // Health check
    if (url.pathname === "/" || url.pathname === "/health") {
      return Response.json(
        { ok: true, service: "couchlink-relay", mode: "websocket-hibernation" },
        { headers: CORS_HEADERS }
      );
    }

    // WebSocket room endpoint: /ws/FROG?role=host|guest&name=Alex&color=%23E85D4A
    const match = url.pathname.match(/^\/ws\/([A-Za-z0-9_-]{2,16})$/);
    if (!match) {
      return new Response("Not found. Connect via /ws/<ROOM_CODE>.", {
        status: 404,
        headers: CORS_HEADERS
      });
    }

    if (request.headers.get("Upgrade") !== "websocket") {
      return new Response("Expected WebSocket upgrade.", {
        status: 426,
        headers: CORS_HEADERS
      });
    }

    const roomCode = match[1].toUpperCase();
    const id = env.ROOMS.idFromName(roomCode);
    const stub = env.ROOMS.get(id);
    return stub.fetch(request);
  }
};

/**
 * GameRoom Durable Object using the WebSocket Hibernation API.
 * - Zero idle duration cost (hibernates automatically between messages).
 * - Zero SQLite writes (peer metadata stored on WebSocket attachments).
 * - Works cleanly within the Cloudflare Workers Free plan.
 */
export class GameRoom extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    // Built-in auto-response for keepalive pings without waking the isolate
    this.ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping", "pong"));
  }

  async fetch(request) {
    const url = new URL(request.url);
    const role = url.searchParams.get("role") === "host" ? "host" : "guest";
    const name = (url.searchParams.get("name") || (role === "host" ? "Host" : "Player")).slice(0, 16);
    const color = (url.searchParams.get("color") || "#E85D4A").slice(0, 16);
    const peerId = (url.searchParams.get("id") || `${role[0]}_${Math.random().toString(36).slice(2, 8)}`).slice(0, 24);

    const existing = this.ctx.getWebSockets();
    const hasHost = existing.some(ws => {
      const meta = ws.deserializeAttachment();
      return meta && meta.role === "host";
    });

    if (role === "host" && hasHost) {
      // Allow reclaiming host if same peerId or tell caller room is taken
      const sameHost = existing.find(ws => {
        const meta = ws.deserializeAttachment();
        return meta && meta.role === "host" && meta.id === peerId;
      });
      if (!sameHost) {
        return new Response("Room already has an active host.", { status: 409, headers: CORS_HEADERS });
      }
    }

    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);

    this.ctx.acceptWebSocket(server, [role, peerId]);
    server.serializeAttachment({ id: peerId, role, name, color });

    // Notify the newly joined peer of its accepted ID
    this.safeSend(server, {
      type: "relay_welcome",
      yourId: peerId,
      role,
      peerCount: this.ctx.getWebSockets().length
    });

    // If a guest joined, notify the host immediately
    if (role === "guest") {
      this.sendToRole("host", {
        type: "relay_peer_joined",
        peer: { id: peerId, name, color }
      });
    }

    return new Response(null, { status: 101, webSocket: client });
  }

  async webSocketMessage(ws, rawMessage) {
    if (typeof rawMessage !== "string") return;
    const sender = ws.deserializeAttachment();
    if (!sender) return;

    let msg;
    try {
      msg = JSON.parse(rawMessage);
    } catch {
      return;
    }

    // Ping/pong echo with client timestamp so RTT works cleanly
    if (msg.type === "relay_ping" && typeof msg.t === "number") {
      this.safeSend(ws, { type: "relay_pong", t: msg.t });
      return;
    }

    if (sender.role === "host") {
      // Host broadcasts to all guests (or targets one guest if msg._to is set)
      const payload = { ...msg, _from: sender.id };
      delete payload._to;
      if (msg._to) {
        for (const peer of this.ctx.getWebSockets()) {
          const meta = peer.deserializeAttachment();
          if (meta && meta.id === msg._to) {
            this.safeSend(peer, payload);
          }
        }
      } else {
        this.sendToRole("guest", payload);
      }
    } else {
      // Guest messages are always forwarded to the host with sender metadata
      this.sendToRole("host", {
        ...msg,
        _from: sender.id,
        _name: sender.name,
        _color: sender.color
      });
    }
  }

  async webSocketClose(ws) {
    const meta = ws.deserializeAttachment();
    if (!meta) return;
    if (meta.role === "guest") {
      this.sendToRole("host", { type: "relay_peer_left", peerId: meta.id });
    } else if (meta.role === "host") {
      this.sendToRole("guest", { type: "relay_host_left" });
    }
  }

  async webSocketError(ws) {
    await this.webSocketClose(ws);
  }

  sendToRole(role, obj) {
    const str = JSON.stringify(obj);
    for (const ws of this.ctx.getWebSockets(role)) {
      try { ws.send(str); } catch {}
    }
  }

  safeSend(ws, obj) {
    try { ws.send(JSON.stringify(obj)); } catch {}
  }
}
