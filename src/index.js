
const ROOM_ID = "P001";
const MAX_PLAYERS = 10;
const STORAGE_KEY = "game_room_state_v1";

export default {
  async fetch(request, env) {
    const url = new URL(request.url);

    if (url.pathname !== "/ws") {
      return new Response(
        "看四张抢庄 · Cloudflare Worker 已运行。请通过 /ws 建立 WebSocket 连接。",
        { headers: { "content-type": "text/plain; charset=utf-8" } }
      );
    }

    if (request.headers.get("Upgrade") !== "websocket") {
      return new Response("WebSocket upgrade required", { status: 426 });
    }

    const playerId = (url.searchParams.get("player_id") || "").trim();
    const playerName = (url.searchParams.get("name") || "").trim();

    if (!playerId || !playerName) {
      return new Response("Missing player_id or name", { status: 400 });
    }

    const room = env.GAME_ROOM.get(env.GAME_ROOM.idFromName(ROOM_ID));
    return room.fetch(request);
  },
};

export class GameRoom {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
    this.players = new Map();
    this.phase = "等待玩家";
    this.hands = new Map();
    this.votes = new Map();

    this.ready = this.loadState();
  }

  async loadState() {
    const saved = await this.ctx.storage.get(STORAGE_KEY);

    if (!saved) return;

    this.phase = saved.phase || "等待玩家";

    this.players = new Map(
      (saved.players || []).map((player) => [
        player.id,
        { ...player, ws: null },
      ])
    );

    this.hands = new Map(saved.hands || []);
    this.votes = new Map(saved.votes || []);
  }

  async persistState() {
    await this.ctx.storage.put(STORAGE_KEY, {
      phase: this.phase,
      players: Array.from(this.players.values()).map((player) => ({
        id: player.id,
        name: player.name,
        has_voted: player.has_voted,
      })),
      hands: Array.from(this.hands.entries()),
      votes: Array.from(this.votes.entries()),
    });
  }

  async fetch(request) {
    await this.ready;

    const url = new URL(request.url);
    const id = (url.searchParams.get("player_id") || "").trim();
    const name = (url.searchParams.get("name") || "").trim();

    if (!id || !name) {
      return new Response("Missing player_id or name", { status: 400 });
    }

    if (request.headers.get("Upgrade") !== "websocket") {
      return new Response("WebSocket upgrade required", { status: 426 });
    }

    const existing = this.players.get(id);

    if (!existing && this.players.size >= MAX_PLAYERS) {
      return new Response("房间已满，最多 10 人", { status: 409 });
    }

    const pair = new WebSocketPair();
    const client = pair[0];
    const server = pair[1];

    server.accept();

    const player = existing || {
      id,
      name,
      has_voted: false,
      ws: null,
    };

    player.name = name;
    player.ws = server;
    this.players.set(id, player);

    await this.persistState();

    server.addEventListener("message", (event) => {
      void this.onMessage(id, event.data);
    });

    server.addEventListener("close", () => {
      void this.onDisconnect(id, server);
    });

    server.addEventListener("error", () => {
      void this.onDisconnect(id, server);
    });

    this.send(server, {
      type: "event",
      message: "成功加入房间",
    });

    const savedHand = this.hands.get(id);

    if (savedHand) {
      this.send(server, {
        type: "private_hand",
        data: { cards: savedHand },
      });
    }

    this.broadcastRoomState();

    return new Response(null, {
      status: 101,
      webSocket: client,
    });
  }

  async onDisconnect(id, socket) {
    await this.ready;

    const player = this.players.get(id);

    if (!player || player.ws !== socket) return;

    player.ws = null;

    if (this.phase === "等待玩家") {
      this.players.delete(id);
      this.hands.delete(id);
      this.votes.delete(id);
    }

    await this.persistState();
    this.broadcastRoomState();
  }

  async onMessage(id, raw) {
    await this.ready;

    let message;

    try {
      message = JSON.parse(raw);
    } catch {
      this.sendTo(id, {
        type: "error",
        message: "消息格式无效",
      });
      return;
    }

    if (message.type === "join") {
      this.broadcastRoomState();
      return;
    }

    if (message.type === "start") {
      await this.startGame();
      return;
    }

    if (message.type === "banker_vote") {
      if (this.phase !== "抢庄中") {
        this.sendTo(id, {
          type: "error",
          message: "当前还未进入抢庄阶段",
        });
        return;
      }

      const player = this.players.get(id);

      if (!player || !player.ws) return;

      player.has_voted = true;
      this.votes.set(id, message.want === true);

      await this.persistState();
      this.broadcastRoomState();

      const onlinePlayers = Array.from(this.players.values())
        .filter((item) => item.ws);

      const onlineVotes = onlinePlayers.filter(
        (item) => this.votes.has(item.id)
      );

      if (
        onlinePlayers.length > 0 &&
        onlineVotes.length === onlinePlayers.length
      ) {
        this.phase = "意向已收齐";

        await this.persistState();
        this.broadcastRoomState();

        this.broadcast({
          type: "event",
          message: "所有在线玩家已提交抢庄意向。本原型暂不判定庄家或结算积分。",
        });
      }

      return;
    }

    this.sendTo(id, {
      type: "error",
      message: "不支持的操作",
    });
  }

  async startGame() {
    const onlinePlayers = Array.from(this.players.values())
      .filter((player) => player.ws);

    if (onlinePlayers.length === 0) {
      this.broadcast({
        type: "error",
        message: "房间内还没有在线玩家",
      });
      return;
    }

    if (
      this.phase === "发牌中" ||
      this.phase === "抢庄中"
    ) {
      this.broadcast({
        type: "error",
        message: "本局已经开始",
      });
      return;
    }

    const deck = [];

    for (const suit of ["S", "H", "D", "C"]) {
      for (let rank = 1; rank <= 13; rank++) {
        deck.push({ suit, rank });
      }
    }

    for (let i = deck.length - 1; i > 0; i--) {
      const j = Math.floor(Math.random() * (i + 1));
      [deck[i], deck[j]] = [deck[j], deck[i]];
    }

    this.hands.clear();
    this.votes.clear();

    for (const player of onlinePlayers) {
      player.has_voted = false;

      const cards = deck.splice(0, 4);

      this.hands.set(player.id, cards);

      this.send(player.ws, {
        type: "private_hand",
        data: { cards },
      });
    }

    this.phase = "抢庄中";

    await this.persistState();
    this.broadcastRoomState();

    this.broadcast({
      type: "event",
      message: "已为在线玩家发放 4 张牌，可以提交抢庄意向。",
    });
  }

  roomState() {
    return {
      room_id: ROOM_ID,
      phase: this.phase,
      players: Array.from(this.players.values()).map((player) => ({
        id: player.id,
        name: player.name,
        has_voted: player.has_voted,
        online: Boolean(player.ws),
      })),
    };
  }

  broadcastRoomState() {
    this.broadcast({
      type: "room_state",
      data: this.roomState(),
    });
  }

  broadcast(message) {
    for (const player of this.players.values()) {
      if (player.ws) {
        this.send(player.ws, message);
      }
    }
  }

  sendTo(id, message) {
    const player = this.players.get(id);

    if (player && player.ws) {
      this.send(player.ws, message);
    }
  }

  send(socket, message) {
    try {
      socket.send(JSON.stringify(message));
    } catch {
      // 连接关闭时由 close/error 事件处理。
    }
  }
}
