
'use strict';

const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT) || 3000;
const ROOT = __dirname;
const RECORDS_FILE = path.join(ROOT, 'records.json');
const MAX_PLAYERS = 5;
const MAX_BODY_BYTES = 32 * 1024;
const MAX_WS_PAYLOAD = 16 * 1024;
const SNAPSHOT_INTERVAL_MS = 50;
const FIRST_FINISH_WINDOW_MS = 10_000;
const LOBBY_RESET_DELAY_MS = 5_000;

let records = loadRecords();
const rooms = new Map();
const sessions = new Map();

function loadRecords() {
  try {
    const parsed = JSON.parse(fs.readFileSync(RECORDS_FILE, 'utf8'));
    return Array.isArray(parsed) ? parsed : [];
  } catch {
    return [];
  }
}

function saveRecords() {
  try {
    fs.writeFileSync(RECORDS_FILE, JSON.stringify(records, null, 2), 'utf8');
  } catch (error) {
    console.error('기록 저장 실패:', error.message);
  }
}

function jsonResponse(res, status, data) {
  const body = JSON.stringify(data);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(body),
    'cache-control': 'no-store'
  });
  res.end(body);
}

function readRequestBody(req) {
  return new Promise((resolve, reject) => {
    let body = '';
    let size = 0;

    req.on('data', chunk => {
      size += chunk.length;

      if (size > MAX_BODY_BYTES) {
        reject(new Error('요청 크기가 너무 큽니다.'));
        req.destroy();
        return;
      }

      body += chunk.toString('utf8');
    });

    req.on('end', () => {
      if (!body) return resolve({});

      try {
        resolve(JSON.parse(body));
      } catch {
        reject(new Error('JSON 형식이 올바르지 않습니다.'));
      }
    });

    req.on('error', reject);
  });
}

function safeEqual(a, b) {
  const left = Buffer.from(String(a || ''), 'utf8');
  const right = Buffer.from(String(b || ''), 'utf8');

  return left.length === right.length &&
    left.length > 0 &&
    crypto.timingSafeEqual(left, right);
}

function normalizeRecord(raw) {
  if (!raw || typeof raw !== 'object' || !raw.map) return null;

  const time = Number(raw.time);

  if (!Number.isFinite(time) || time <= 0 || time > 24 * 60 * 60) {
    return null;
  }

  return {
    nickname: String(raw.nickname || '플레이어').trim().slice(0, 12) || '플레이어',
    map: String(raw.map).slice(0, 80),
    time,
    stars: Math.max(0, Math.min(5, Number(raw.stars) || 0)),
    car: String(raw.car || '-').slice(0, 40),
    date: Number(raw.date) || Date.now()
  };
}

function mergeRecord(next) {
  const key = `${next.map.toLowerCase()}||${next.nickname.toLowerCase()}`;

  const index = records.findIndex(item =>
    `${String(item.map).toLowerCase()}||${String(item.nickname).toLowerCase()}` === key
  );

  if (index < 0) {
    records.push(next);
  } else if (next.time < Number(records[index].time)) {
    records[index] = next;
  }

  records.sort((a, b) =>
    Number(a.time) - Number(b.time) ||
    Number(a.date) - Number(b.date)
  );

  if (records.length > 500) {
    records = records.slice(0, 500);
  }

  saveRecords();
}

function getAdminExpectedPassword() {
  return String(process.env.ADMIN_PASSWORD || '');
}

const server = http.createServer(async (req, res) => {
  const method = req.method || 'GET';

  let pathname;

  try {
    pathname = new URL(req.url || '/', 'http://localhost').pathname;
    pathname = decodeURIComponent(pathname);
  } catch {
    return jsonResponse(res, 400, { error: '잘못된 URL입니다.' });
  }

  if (pathname === '/health') {
    return jsonResponse(res, 200, {
      ok: true,
      rooms: rooms.size,
      maxPlayers: MAX_PLAYERS
    });
  }

  if (pathname === '/api/records' && method === 'GET') {
    return jsonResponse(res, 200, records);
  }

  if (pathname === '/api/admin/check' && method === 'POST') {
    try {
      const body = await readRequestBody(req);
      const expected = getAdminExpectedPassword();

      if (!expected) {
        return jsonResponse(res, 503, {
          ok: false,
          error: '서버에 ADMIN_PASSWORD 환경변수가 설정되지 않았습니다.'
        });
      }

      return jsonResponse(res, 200, {
        ok: safeEqual(body.password, expected)
      });
    } catch (error) {
      return jsonResponse(res, 400, {
        ok: false,
        error: error.message
      });
    }
  }

  if (pathname === '/api/records' && method === 'POST') {
    try {
      const body = await readRequestBody(req);
      const record = normalizeRecord(body);

      if (!record) {
        return jsonResponse(res, 400, {
          error: '기록 데이터가 올바르지 않습니다.'
        });
      }

      mergeRecord(record);
      return jsonResponse(res, 200, records);
    } catch (error) {
      return jsonResponse(res, 400, {
        error: error.message
      });
    }
  }

  if (pathname === '/api/records' && method === 'DELETE') {
    try {
      const body = await readRequestBody(req);
      const expected = getAdminExpectedPassword();

      if (!expected || !safeEqual(body.password, expected)) {
        return jsonResponse(res, 403, {
          error: '관리자 인증에 실패했습니다.'
        });
      }

      const mapName = String(body.map || '').slice(0, 80).toLowerCase();
      const nickname = String(body.nickname || '').slice(0, 12).toLowerCase();

      records = records.filter(item =>
        !(
          String(item.map).toLowerCase() === mapName &&
          String(item.nickname).toLowerCase() === nickname
        )
      );

      saveRecords();
      return jsonResponse(res, 200, records);
    } catch (error) {
      return jsonResponse(res, 400, {
        error: error.message
      });
    }
  }

  if (method !== 'GET' && method !== 'HEAD') {
    return jsonResponse(res, 405, {
      error: '허용되지 않은 요청입니다.'
    });
  }

  const relativePath = pathname === '/'
    ? 'index.html'
    : pathname.replace(/^\/+/, '');

  const filePath = path.resolve(ROOT, relativePath);

  if (filePath !== ROOT && !filePath.startsWith(ROOT + path.sep)) {
    res.writeHead(403);
    return res.end('Forbidden');
  }

  fs.stat(filePath, (statError, stat) => {
    if (statError || !stat.isFile()) {
      res.writeHead(404, {
        'content-type': 'text/plain; charset=utf-8'
      });

      return res.end('Not found');
    }

    const ext = path.extname(filePath).toLowerCase();

    const mime = {
      '.html': 'text/html; charset=utf-8',
      '.js': 'text/javascript; charset=utf-8',
      '.css': 'text/css; charset=utf-8',
      '.json': 'application/json; charset=utf-8',
      '.svg': 'image/svg+xml',
      '.png': 'image/png',
      '.jpg': 'image/jpeg',
      '.jpeg': 'image/jpeg',
      '.webp': 'image/webp',
      '.ico': 'image/x-icon'
    }[ext] || 'application/octet-stream';

    res.writeHead(200, {
      'content-type': mime,
      'content-length': stat.size,
      'cache-control': ext === '.html'
        ? 'no-cache'
        : 'public, max-age=3600'
    });

    if (method === 'HEAD') return res.end();

    fs.createReadStream(filePath).pipe(res);
  });
});

const wss = new WebSocketServer({
  noServer: true,
  perMessageDeflate: false,
  maxPayload: MAX_WS_PAYLOAD
});

server.on('upgrade', (req, socket, head) => {
  let pathname = '/';

  try {
    pathname = new URL(req.url || '/', 'http://localhost').pathname;
  } catch {}

  if (pathname !== '/' && pathname !== '/ws') {
    socket.destroy();
    return;
  }

  wss.handleUpgrade(req, socket, head, ws => {
    wss.emit('connection', ws, req);
  });
});

function send(ws, message) {
  if (!ws || ws.readyState !== WebSocket.OPEN) return;

  if (ws.bufferedAmount > 256 * 1024) {
    ws.close(1013, '전송 대기 데이터가 너무 많습니다.');
    return;
  }

  try {
    ws.send(JSON.stringify(message));
  } catch {}
}

function broadcast(room, message) {
  const payload = JSON.stringify(message);

  for (const player of room.players.values()) {
    const ws = player.ws;

    if (ws.readyState !== WebSocket.OPEN) continue;

    if (ws.bufferedAmount > 256 * 1024) {
      ws.close(1013, '전송 대기 데이터가 너무 많습니다.');
      continue;
    }

    try {
      ws.send(payload);
    } catch {}
  }
}

function createRoomCode() {
  const alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';

  let code;

  do {
    const bytes = crypto.randomBytes(5);

    code = Array.from(
      bytes,
      b => alphabet[b % alphabet.length]
    ).join('');
  } while (rooms.has(code));

  return code;
}

function cleanName(value) {
  return String(value || '플레이어')
    .replace(/[<>\u0000-\u001f]/g, '')
    .trim()
    .slice(0, 12) || '플레이어';
}

function intInRange(value, min, max, fallback) {
  const number = Number(value);

  return Number.isInteger(number)
    ? Math.max(min, Math.min(max, number))
    : fallback;
}

function lobbyPlayers(room) {
  return [...room.players.values()].map(p => ({
    id: p.id,
    name: p.name,
    carId: p.carId,
    ready: !!p.ready,
    host: p.id === room.hostId
  }));
}

function sendRoom(room, player) {
  send(player.ws, {
    type: 'room',
    code: room.code,
    hostId: room.hostId,
    mapId: room.mapId,
    maxPlayers: MAX_PLAYERS,
    players: lobbyPlayers(room)
  });
}

function broadcastPlayers(room) {
  broadcast(room, {
    type: 'players',
    code: room.code,
    hostId: room.hostId,
    mapId: room.mapId,
    maxPlayers: MAX_PLAYERS,
    players: lobbyPlayers(room)
  });
}

function clearRoomTimers(room) {
  if (room.finishTimer) clearTimeout(room.finishTimer);
  if (room.resetTimer) clearTimeout(room.resetTimer);

  room.finishTimer = null;
  room.resetTimer = null;
}

function resetRoomToLobby(room) {
  room.state = 'lobby';
  room.firstFinishAt = 0;

  room.players.forEach(p => {
    p.ready = false;
    p.finished = false;
    p.finishTime = null;
    p.state = null;
    p.lap = 1;
    p.lapProgressAccum = 0;
    p.lastStateAt = 0;
  });

  room.finishTimer = null;
  room.resetTimer = null;

  broadcastPlayers(room);
}

function rankRoom(room) {
  const entries = [...room.players.values()];

  entries.sort((a, b) => {
    if (!!a.finished !== !!b.finished) {
      return a.finished ? -1 : 1;
    }

    if (a.finished && b.finished) {
      return (
        (Number(a.finishTime) || Infinity) -
        (Number(b.finishTime) || Infinity)
      );
    }

    const aLap = Number(a.lap) || 1;
    const bLap = Number(b.lap) || 1;

    const aProgress = Number(a.state?.progress) || 0;
    const bProgress = Number(b.state?.progress) || 0;

    return bLap - aLap || bProgress - aProgress;
  });

  return entries.map((p, index) => ({
    rank: index + 1,
    id: p.id,
    name: p.name,
    finished: !!p.finished,
    time: p.finished ? Number(p.finishTime) : null,
    car: [
      '레드 볼트',
      '블루 스톰',
      '퍼플 드리프터',
      '그린 스프린터',
      '블랙 가디언'
    ][p.carId] || '카트',
    lap: Number(p.lap) || 1,
    progress: Number(p.state?.progress) || 0
  }));
}

function finishRoom(room) {
  if (!room || room.state !== 'racing') return;

  room.state = 'finished';

  if (room.finishTimer) {
    clearTimeout(room.finishTimer);
  }

  room.finishTimer = null;

  broadcast(room, {
    type: 'raceEnd',
    rankings: rankRoom(room)
  });

  room.resetTimer = setTimeout(() => {
    if (
      rooms.get(room.code) === room &&
      room.state === 'finished'
    ) {
      resetRoomToLobby(room);
    }
  }, LOBBY_RESET_DELAY_MS);
}

function detachPlayer(player) {
  const room = player.roomCode
    ? rooms.get(player.roomCode)
    : null;

  if (!room) return;

  room.players.delete(player.id);
  player.roomCode = '';

  if (room.players.size === 0) {
    clearRoomTimers(room);
    rooms.delete(room.code);
    return;
  }

  if (room.hostId === player.id) {
    room.hostId = room.players.keys().next().value;
  }

  if (room.state === 'lobby') {
    broadcastPlayers(room);
  } else if (room.state === 'racing') {
    broadcast(room, {
      type: 'snapshot',
      players: snapshotPlayers(room)
    });

    if ([...room.players.values()].every(p => p.finished)) {
      finishRoom(room);
    }
  }
}

function snapshotPlayers(room) {
  return [...room.players.values()].map(p => {
    const s = p.state || {};

    return {
      id: p.id,
      name: p.name,
      carId: p.carId,
      x: Number.isFinite(s.x) ? s.x : null,
      y: Number.isFinite(s.y) ? s.y : 0.08,
      z: Number.isFinite(s.z) ? s.z : null,
      rot: Number.isFinite(s.rot) ? s.rot : 0,
      color: Number.isFinite(s.color) ? s.color : null,
      lap: Number(p.lap) || 1,
      progress: Number(s.progress) || 0,
      speed: Number(s.speed) || 0,
      finished: !!p.finished,
      time: p.finished ? Number(p.finishTime) : null
    };
  });
}

/*
 * 실제 코스 진행량 누적.
 * 뒤로 이동하면 진행량이 감소하므로
 * 출발선 뒤로 갔다가 다시 통과하는 것만으로는
 * 한 바퀴가 인정되지 않는다.
 */
function advanceVerifiedLap(player, nextProgress) {
  const previous = Number.isFinite(player.state?.progress)
    ? player.state.progress
    : null;

  if (previous === null) return;

  let step = nextProgress - previous;

  if (step > 0.5) {
    step -= 1;
  } else if (step < -0.5) {
    step += 1;
  }

  // 갑작스러운 위치 투영 점프는 무시한다.
  if (Math.abs(step) >= 0.08) return;

  player.lapProgressAccum =
    (Number(player.lapProgressAccum) || 0) + step;

  if (player.lapProgressAccum >= 1) {
    player.lap = Math.min(
      99,
      (Number(player.lap) || 1) + 1
    );

    player.lapProgressAccum -= 1;
  }
}

function handleMessage(player, raw) {
  let message;

  try {
    message = JSON.parse(raw.toString());
  } catch {
    return;
  }

  if (
    !message ||
    typeof message !== 'object' ||
    typeof message.type !== 'string'
  ) {
    return;
  }

  if (message.type === 'createRoom') {
    detachPlayer(player);

    const code = createRoomCode();

    const room = {
      code,
      hostId: player.id,
      mapId: intInRange(message.mapId, 0, 12, 0),
      state: 'lobby',
      firstFinishAt: 0,
      finishTimer: null,
      resetTimer: null,
      players: new Map()
    };

    player.roomCode = code;
    player.name = cleanName(message.name);
    player.carId = intInRange(message.carId, 0, 4, 0);
    player.ready = false;
    player.finished = false;
    player.finishTime = null;
    player.state = null;
    player.lap = 1;
    player.lapProgressAccum = 0;

    room.players.set(player.id, player);
    rooms.set(code, room);

    sendRoom(room, player);
    return;
  }

  if (message.type === 'joinRoom') {
    const code = String(message.code || '')
      .trim()
      .toUpperCase()
      .slice(0, 5);

    const room = rooms.get(code);

    if (!room) {
      return send(player.ws, {
        type: 'error',
        message: '방을 찾을 수 없습니다. 방 코드를 확인하세요.'
      });
    }

    if (room.state !== 'lobby') {
      return send(player.ws, {
        type: 'error',
        message: '이미 레이스가 시작된 방입니다.'
      });
    }

    if (room.players.size >= MAX_PLAYERS) {
      return send(player.ws, {
        type: 'error',
        message: '방 정원이 가득 찼습니다. 최대 5명까지 참가할 수 있습니다.'
      });
    }

    detachPlayer(player);

    player.roomCode = code;
    player.name = cleanName(message.name);
    player.carId = intInRange(message.carId, 0, 4, 0);
    player.ready = false;
    player.finished = false;
    player.finishTime = null;
    player.state = null;
    player.lap = 1;
    player.lapProgressAccum = 0;

    room.players.set(player.id, player);

    sendRoom(room, player);
    broadcastPlayers(room);
    return;
  }

  const room = player.roomCode
    ? rooms.get(player.roomCode)
    : null;

  if (!room) return;

  if (message.type === 'carSelect' && room.state === 'lobby') {
    player.carId = intInRange(
      message.carId,
      0,
      4,
      player.carId
    );

    player.ready = false;
    broadcastPlayers(room);
    return;
  }

  if (message.type === 'ready' && room.state === 'lobby') {
    player.carId = intInRange(
      message.carId,
      0,
      4,
      player.carId
    );

    player.ready = !!message.ready;
    broadcastPlayers(room);
    return;
  }

  if (message.type === 'mapSelect' && room.state === 'lobby') {
    if (player.id !== room.hostId) {
      return send(player.ws, {
        type: 'error',
        message: '방장만 맵을 변경할 수 있습니다.'
      });
    }

    room.mapId = intInRange(
      message.mapId,
      0,
      12,
      room.mapId
    );

    broadcast(room, {
      type: 'mapSelected',
      mapId: room.mapId,
      players: lobbyPlayers(room)
    });

    return;
  }

  if (message.type === 'startRace' && room.state === 'lobby') {
    if (player.id !== room.hostId) {
      return send(player.ws, {
        type: 'error',
        message: '방장만 레이스를 시작할 수 있습니다.'
      });
    }

    if (
      room.players.size === 0 ||
      ![...room.players.values()].every(p => p.ready)
    ) {
      return send(player.ws, {
        type: 'error',
        message: '모든 플레이어가 준비 완료해야 시작할 수 있습니다.'
      });
    }

    room.mapId = intInRange(
      message.mapId,
      0,
      12,
      room.mapId
    );

    room.state = 'racing';
    room.firstFinishAt = 0;

    for (const p of room.players.values()) {
      p.finished = false;
      p.finishTime = null;
      p.state = null;
      p.lap = 1;
      p.lapProgressAccum = 0;
      p.lastStateAt = 0;
    }

    broadcast(room, {
      type: 'raceStart',
      mapId: room.mapId
    });

    return;
  }

  if (
    message.type === 'state' &&
    room.state === 'racing' &&
    !player.finished
  ) {
    const now = Date.now();

    // 초당 약 20개까지만 반영한다.
    if (
      player.lastStateAt &&
      now - player.lastStateAt < 24
    ) {
      return;
    }

    player.lastStateAt = now;

    const finite = (value, fallback, min, max) => {
      const n = Number(value);

      return Number.isFinite(n)
        ? Math.max(min, Math.min(max, n))
        : fallback;
    };

    player.carId = intInRange(
      message.carId,
      0,
      4,
      player.carId
    );

    const nextProgress = finite(
      message.progress,
      0,
      0,
      1
    );

    advanceVerifiedLap(player, nextProgress);

    player.state = {
      x: finite(message.x, 0, -5000, 5000),
      y: finite(message.y, 0.08, -100, 100),
      z: finite(message.z, 0, -5000, 5000),
      rot: finite(message.rot, 0, -1000, 1000),
      color: finite(message.color, 0xffffff, 0, 0xffffff),
      lap: Number(player.lap) || 1,
      progress: nextProgress,
      speed: finite(message.speed, 0, -200, 250)
    };

    return;
  }

  if (
    message.type === 'finishRace' &&
    room.state === 'racing' &&
    !player.finished
  ) {
    const reportedProgress = Number(message.progress);

    if (
      Number.isFinite(reportedProgress) &&
      reportedProgress >= 0 &&
      reportedProgress <= 1
    ) {
      advanceVerifiedLap(player, reportedProgress);

      if (player.state) {
        player.state.progress = reportedProgress;
      }
    }

    const time = Number(message.time);

    player.finished = true;

    player.finishTime =
      Number.isFinite(time) && time > 0
        ? Math.min(time, 24 * 60 * 60)
        : null;

    if (!room.firstFinishAt) {
      room.firstFinishAt = Date.now();

      broadcast(room, {
        type: 'firstFinish',
        remaining: FIRST_FINISH_WINDOW_MS
      });

      room.finishTimer = setTimeout(
        () => finishRoom(room),
        FIRST_FINISH_WINDOW_MS
      );
    }

    if (
      [...room.players.values()].every(p => p.finished)
    ) {
      finishRoom(room);
    }

    return;
  }
}

wss.on('connection', ws => {
  ws.isAlive = true;

  const player = {
    id: crypto.randomUUID(),
    ws,
    roomCode: '',
    name: '플레이어',
    carId: 0,
    ready: false,
    finished: false,
    finishTime: null,
    state: null,
    lap: 1,
    lapProgressAccum: 0,
    lastStateAt: 0
  };

  sessions.set(ws, player);

  send(ws, {
    type: 'hello',
    id: player.id
  });

  ws.on('pong', () => {
    ws.isAlive = true;
  });

  ws.on('message', raw => {
    handleMessage(player, raw);
  });

  ws.on('close', () => {
    detachPlayer(player);
    sessions.delete(ws);
  });

  ws.on('error', error => {
    if (process.env.NODE_ENV !== 'production') {
      console.error('WebSocket 오류:', error.message);
    }
  });
});

// 초당 20회 스냅샷 전송
const snapshotTimer = setInterval(() => {
  for (const room of rooms.values()) {
    if (room.state !== 'racing') continue;

    broadcast(room, {
      type: 'snapshot',
      players: snapshotPlayers(room)
    });
  }
}, SNAPSHOT_INTERVAL_MS);

snapshotTimer.unref?.();

// 연결 상태 확인
const heartbeatTimer = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      ws.terminate();
      continue;
    }

    ws.isAlive = false;

    try {
      ws.ping();
    } catch {
      ws.terminate();
    }
  }
}, 25_000);

heartbeatTimer.unref?.();

server.listen(PORT, '0.0.0.0', () => {
  console.log(
    `3D 카트 레이싱 서버 실행: ${PORT} (방 최대 ${MAX_PLAYERS}명)`
  );
});

process.on('SIGTERM', () => {
  clearInterval(snapshotTimer);
  clearInterval(heartbeatTimer);

  for (const room of rooms.values()) {
    clearRoomTimers(room);
  }

  server.close(() => process.exit(0));
});
