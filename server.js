// MD_GROUP server, версия v24-12-2241. No dependencies, needs Node.js 18 or newer.
// Run:  node server.js     then open http://localhost:3000
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const PORT = process.env.PORT || 3000;
const DIR = __dirname;
const STORE = process.env.DATA_DIR || DIR; // set DATA_DIR to a persistent disk (for example /var/data on Render)
const DATA = path.join(STORE, 'data.json'), UP = path.join(STORE, 'uploads');
fs.mkdirSync(UP, { recursive: true });

let db = { users: {}, chats: {}, msgs: {}, files: {} };
try { db = Object.assign(db, JSON.parse(fs.readFileSync(DATA, 'utf8'))); } catch (e) {}
let timer = null;
const save = () => { clearTimeout(timer); timer = setTimeout(() => fs.writeFile(DATA, JSON.stringify(db), () => {}), 400); };

const clients = new Map(); // uid -> Set of open event streams
const isOnline = uid => clients.has(uid) && clients.get(uid).size > 0;
const onlineList = () => [...clients.keys()].filter(isOnline);
const rid = n => crypto.randomBytes(n).toString('hex');
const pub = u => ({ id: u.id, name: u.name, username: u.username, hue: u.hue, bio: u.bio || '', subs: u.subs || [], lastSeen: u.lastSeen, createdAt: u.createdAt });
const visible = (c, uid) => c.type === 'channel' || c.members.includes(uid);
const userByToken = t => Object.values(db.users).find(u => u.token === t);

function sendTo(uid, ev, data) {
  const s = clients.get(uid); if (!s) return;
  const p = `event: ${ev}\ndata: ${JSON.stringify(data)}\n\n`;
  s.forEach(r => r.write(p));
}
function bcast(ev, data, filter) { for (const uid of clients.keys()) if (!filter || filter(uid)) sendTo(uid, ev, data); }

const CORS = { 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Headers': 'content-type,x-token,x-name', 'Access-Control-Allow-Methods': 'GET,POST,OPTIONS' };
function json(res, code, obj) { res.writeHead(code, { 'content-type': 'application/json; charset=utf-8', ...CORS }); res.end(JSON.stringify(obj)); }
function body(req, limit) {
  return new Promise((ok, no) => {
    const parts = []; let n = 0;
    req.on('data', d => { n += d.length; if (n > limit) { no(new Error('too big')); req.destroy(); } else parts.push(d); });
    req.on('end', () => ok(Buffer.concat(parts)));
    req.on('error', no);
  });
}
const readJson = async req => { try { return JSON.parse((await body(req, 1e6)).toString() || '{}'); } catch (e) { return {}; } };
const str = (v, n) => String(v == null ? '' : v).trim().slice(0, n);

const MIME_OK = /^(image\/(png|jpeg|gif|webp)|audio\/(webm|mp4|ogg|mpeg|aac|wav|x-m4a)|application\/pdf|text\/plain|video\/mp4)$/;

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, 'http://x');
  const p = url.pathname;
  if (req.method === 'OPTIONS') { res.writeHead(204, CORS); return res.end(); }
  try {
    if (p === '/' || p === '/index.html') {
      const f = path.join(DIR, 'MD_GROUP.html');
      res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' });
      return res.end(fs.readFileSync(f));
    }
    if (p === '/api/ping') return json(res, 200, { ok: true, app: 'md_group' });
    if (p.startsWith('/files/')) {
      const id = p.slice(7), f = db.files[id];
      if (!f || !/^[a-f0-9]{24}$/.test(id)) { res.writeHead(404, CORS); return res.end('not found'); }
      const safeType = MIME_OK.test(f.type) ? f.type : 'application/octet-stream';
      const file = path.join(UP, id), size = fs.statSync(file).size;
      const inline = safeType.startsWith('image/') || safeType.startsWith('audio/');
      const h = { 'content-type': safeType, 'x-content-type-options': 'nosniff', 'content-disposition': (inline ? 'inline' : 'attachment') + "; filename*=UTF-8''" + encodeURIComponent(f.name), 'cache-control': 'public,max-age=31536000', 'accept-ranges': 'bytes', ...CORS };
      const m = /^bytes=(\d*)-(\d*)$/.exec(req.headers.range || '');
      if (m && (m[1] || m[2])) { // partial content: needed so audio can seek and play on iPhone and Safari
        let a = m[1] ? parseInt(m[1], 10) : size - parseInt(m[2], 10), z = m[1] && m[2] ? parseInt(m[2], 10) : size - 1;
        if (a < 0) a = 0; if (z >= size) z = size - 1;
        if (a > z) { res.writeHead(416, { 'content-range': 'bytes */' + size, ...CORS }); return res.end(); }
        res.writeHead(206, { ...h, 'content-range': `bytes ${a}-${z}/${size}`, 'content-length': z - a + 1 });
        return fs.createReadStream(file, { start: a, end: z }).pipe(res);
      }
      res.writeHead(200, { ...h, 'content-length': size });
      return fs.createReadStream(file).pipe(res);
    }
    if (p === '/api/register' && req.method === 'POST') {
      const b = await readJson(req);
      const name = str(b.name, 40), username = str(b.username, 20).replace(/^@/, '').toLowerCase();
      if (name.length < 2) return json(res, 400, { error: 'Введите имя, минимум 2 символа.' });
      if (!/^[a-z0-9_]{3,20}$/.test(username)) return json(res, 400, { error: 'Username: 3–20 символов, латиница, цифры и _.' });
      if (Object.values(db.users).some(u => u.username === username)) return json(res, 409, { error: 'Этот username уже занят.' });
      const id = rid(6), token = rid(24), now = Date.now();
      db.users[id] = { id, token, name, username, hue: Number(b.hue) || 200, bio: '', subs: [], createdAt: now, lastSeen: now };
      db.chats['saved-' + id] = { id: 'saved-' + id, type: 'saved', members: [id], owner: id, by: id, createdAt: now };
      save();
      bcast('people', pub(db.users[id]));
      return json(res, 200, { token });
    }
    // everything below needs a token
    const token = req.headers['x-token'] || url.searchParams.get('t');
    const me = userByToken(token);
    if (!me) return json(res, 401, { error: 'Нужен вход.' });

    if (p === '/api/events') {
      res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache', connection: 'keep-alive', ...CORS });
      res.write('retry: 2500\n\n');
      if (!clients.has(me.id)) clients.set(me.id, new Set());
      clients.get(me.id).add(res);
      res.write(`event: init\ndata: ${JSON.stringify({
        me: me.id, people: Object.values(db.users).map(pub),
        chats: Object.values(db.chats).filter(c => visible(c, me.id)), online: onlineList()
      })}\n\n`);
      me.lastSeen = Date.now(); save();
      bcast('online', onlineList()); bcast('people', pub(me));
      const ping = setInterval(() => res.write(': ping\n\n'), 25000);
      req.on('close', () => {
        clearInterval(ping);
        const s = clients.get(me.id); if (s) { s.delete(res); if (!s.size) clients.delete(me.id); }
        me.lastSeen = Date.now(); save();
        bcast('online', onlineList()); bcast('people', pub(me));
      });
      return;
    }
    if (p === '/api/me') return json(res, 200, { id: me.id, token: me.token });

    if (p === '/api/profile' && req.method === 'POST') {
      const b = await readJson(req);
      const name = str(b.name, 40), username = str(b.username, 20).replace(/^@/, '').toLowerCase();
      if (name.length < 2) return json(res, 400, { error: 'Имя: минимум 2 символа.' });
      if (!/^[a-z0-9_]{3,20}$/.test(username)) return json(res, 400, { error: 'Username: 3–20 символов, латиница, цифры и _.' });
      if (Object.values(db.users).some(u => u.id !== me.id && u.username === username)) return json(res, 409, { error: 'Этот username уже занят.' });
      Object.assign(me, { name, username, hue: Number(b.hue) || me.hue, bio: str(b.bio, 80) });
      save(); bcast('people', pub(me)); return json(res, 200, pub(me));
    }
    if (p === '/api/dm' && req.method === 'POST') {
      const b = await readJson(req), other = db.users[b.uid];
      if (!other || other.id === me.id) return json(res, 400, { error: 'Нет такого человека.' });
      const [x, y] = [me.id, other.id].sort(), id = `dm-${x}-${y}`;
      if (!db.chats[id]) { db.chats[id] = { id, type: 'dm', members: [x, y], by: me.id, createdAt: Date.now() }; save(); }
      const c = db.chats[id];
      bcast('chat', c, uid => visible(c, uid));
      return json(res, 200, c);
    }
    if (p === '/api/chat' && req.method === 'POST') {
      const b = await readJson(req), name = str(b.name, 40), now = Date.now();
      if (name.length < 2) return json(res, 400, { error: 'Введите название, минимум 2 символа.' });
      const id = (b.type === 'channel' ? 'ch-' : 'g-') + rid(5);
      let c;
      if (b.type === 'channel') c = { id, type: 'channel', name, desc: str(b.desc, 100), hue: Number(b.hue) || 200, members: [me.id], owner: me.id, by: me.id, public: true, createdAt: now };
      else {
        const mem = [me.id, ...(Array.isArray(b.members) ? b.members : []).filter(u => db.users[u] && u !== me.id)];
        c = { id, type: 'group', name, hue: Number(b.hue) || 200, members: [...new Set(mem)], owner: me.id, by: me.id, createdAt: now };
      }
      db.chats[id] = c; db.msgs[id] = [];
      if (c.type === 'group') {
        const m = { id: rid(6), from: me.id, t: now, text: 'Группа создана.', att: [] };
        db.msgs[id].push(m); c.last = { t: now, from: me.id, text: m.text };
      }
      save(); bcast('chat', c, uid => visible(c, uid));
      return json(res, 200, c);
    }
    if (p === '/api/join' && req.method === 'POST') {
      const b = await readJson(req), c = db.chats[b.chat];
      if (!c || c.type !== 'channel') return json(res, 400, { error: 'Нет такого канала.' });
      me.subs = [...new Set([...(me.subs || []), c.id])]; save(); bcast('people', pub(me));
      return json(res, 200, { ok: true });
    }
    if (p === '/api/send' && req.method === 'POST') {
      const b = await readJson(req), c = db.chats[b.chat];
      if (!c || !c.members.includes(me.id) && c.type !== 'channel') return json(res, 403, { error: 'Нет доступа к чату.' });
      if (c.type === 'channel' && c.owner !== me.id) return json(res, 403, { error: 'В канал пишет только автор.' });
      const text = str(b.text, 4000);
      const att = (Array.isArray(b.att) ? b.att : []).slice(0, 10).filter(a => a && db.files[a.id]).map(a => ({ id: a.id, name: db.files[a.id].name, size: db.files[a.id].size, image: /^image\/(png|jpeg|gif|webp)$/.test(db.files[a.id].type), audio: /^audio\//.test(db.files[a.id].type) && MIME_OK.test(db.files[a.id].type) }));
      if (!text && !att.length) return json(res, 400, { error: 'Пустое сообщение.' });
      const m = { id: rid(6), from: me.id, t: Date.now(), text, att };
      const list = db.msgs[c.id] = db.msgs[c.id] || [];
      list.push(m); if (list.length > 2000) list.splice(0, list.length - 2000);
      c.last = { t: m.t, from: me.id, text: text.slice(0, 120) };
      if (att.length) { c.last.att = att[0].image ? 'img' : att[0].audio ? 'voice' : 'file'; c.last.name = att[0].name; }
      me.lastSeen = m.t; save();
      bcast('msg', { chat: c.id, msg: m }, uid => visible(c, uid));
      bcast('chat', c, uid => visible(c, uid));
      return json(res, 200, { msg: m });
    }
    if (p === '/api/history') {
      const c = db.chats[url.searchParams.get('chat')];
      if (!c || !visible(c, me.id)) return json(res, 403, { error: 'Нет доступа.' });
      return json(res, 200, { msgs: (db.msgs[c.id] || []).slice(-150) });
    }
    if (p === '/api/typing' && req.method === 'POST') {
      const b = await readJson(req), c = db.chats[b.chat];
      if (c && c.type !== 'channel' && c.members.includes(me.id)) c.members.forEach(u => { if (u !== me.id) sendTo(u, 'typing', { chat: c.id, uid: me.id }); });
      return json(res, 200, { ok: true });
    }
    if (p === '/api/upload' && req.method === 'POST') {
      const buf = await body(req, 8 * 1048576);
      const id = rid(12), type = str(req.headers['content-type'], 80).split(';')[0].toLowerCase();
      let name = 'file'; try { name = decodeURIComponent(str(req.headers['x-name'], 300)) || 'file'; } catch (e) {}
      fs.writeFileSync(path.join(UP, id), buf);
      db.files[id] = { type, name: name.slice(0, 120), size: buf.length, by: me.id }; save();
      return json(res, 200, { id });
    }
    return json(res, 404, { error: 'Не найдено.' });
  } catch (e) {
    if (!res.headersSent) json(res, 500, { error: 'Ошибка сервера.' });
  }
});
server.listen(PORT, () => console.log(`MD_GROUP (версия v24-12-2241) запущен: http://localhost:${PORT}`));
