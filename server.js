const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 3000;
const CONCURRENCY = 3;
const MAX_ATTEMPTS = 6;
const TIMEOUT_MS = 20000;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const UA = 'Mozilla/5.0 (compatible; ExtractShopifyProduct/1.0)';
const jobs = new Map();
const settings = { retryDelaySec: 0 };

function normalizeStore(input) {
  let s = String(input || '').trim();
  if (!s) throw new Error('Store URL is required');
  if (!/^https?:\/\//i.test(s)) s = 'https://' + s;
  return new URL(s).origin;
}

function curlFor(url) {
  return `curl -sL -A '${UA}' '${url}'`;
}

class FetchError extends Error {
  constructor(message, status, reason, retryAfterMs) {
    super(message);
    this.status = status;
    this.reason = reason;
    this.retryAfterMs = retryAfterMs;
  }
}

function classify(status) {
  if (status === 429) return 'Rate limited (429)';
  if (status === 404) return 'Not found (404) - unpublished/deleted or stale sitemap';
  if (status === 401 || status === 403) return `Blocked (${status})`;
  if (status >= 500) return `Server error (${status})`;
  return `HTTP ${status}`;
}

async function fetchOnce(url) {
  let res;
  try {
    res = await fetch(url, { headers: { 'User-Agent': UA, Accept: '*/*' }, redirect: 'follow', signal: AbortSignal.timeout(TIMEOUT_MS) });
  } catch (e) {
    const timeout = e.name === 'TimeoutError' || e.name === 'AbortError';
    throw new FetchError(e.message, 0, timeout ? 'Timeout' : 'Network error');
  }
  if (!res.ok) {
    const ra = Number(res.headers.get('retry-after'));
    throw new FetchError(`HTTP ${res.status}`, res.status, classify(res.status), ra > 0 ? ra * 1000 : 0);
  }
  return res;
}

const retryable = (e) => e.status === 429 || e.status >= 500 || e.status === 0;

// Retries transient failures with exponential backoff; a 429 pauses all workers of the job.
async function get(url, job) {
  if (job.commands.length < 5) job.commands.push(curlFor(url));
  job.current.add(url);
  try {
    return await getWithRetry(url, job);
  } finally {
    job.current.delete(url);
  }
}

// Wait time is re-evaluated against the live settings on every tick, so changing the retry pause takes effect immediately.
function pauseWaitMs(p) {
  const d = settings.retryDelaySec * 1000;
  return d > 0 ? Math.max(p.retryAfterMs, d) : Math.max(p.retryAfterMs, p.backoff) + p.jitter;
}

async function waitPause(p, isActive = () => true) {
  for (;;) {
    const remaining = p.since + pauseWaitMs(p) - Date.now();
    if (remaining <= 0 || !isActive()) return;
    await sleep(Math.min(remaining, 300));
  }
}

async function getWithRetry(url, job) {
  let attempt = 0;
  for (;;) {
    attempt++;
    while (job.userPaused) await sleep(300);
    if (job.pause) {
      const p = job.pause;
      await waitPause(p, () => job.pause === p);
      if (job.pause === p) job.pause = null;
    }
    try {
      const res = await fetchOnce(url);
      return { res, attempts: attempt };
    } catch (e) {
      e.attempts = attempt;
      if (!retryable(e) || attempt >= MAX_ATTEMPTS) throw e;
      const p = { since: Date.now(), retryAfterMs: e.retryAfterMs || 0, backoff: Math.min(30000, 1000 * 2 ** (attempt - 1)), jitter: Math.random() * 500 };
      job.retries++;
      if (e.status === 429) {
        job.rateLimitHits++;
        if (!job.pause || p.since + pauseWaitMs(p) > job.pause.since + pauseWaitMs(job.pause)) job.pause = p;
      } else {
        await waitPause(p);
      }
    }
  }
}

function extractLocs(xml) {
  const out = [];
  const re = /<loc>\s*(?:<!\[CDATA\[)?\s*([^<\]]+?)\s*(?:\]\]>)?\s*<\/loc>/gi;
  let m;
  while ((m = re.exec(xml))) out.push(m[1].replace(/&amp;/g, '&'));
  return out;
}

async function collectProductUrls(origin, job) {
  const rootLocs = extractLocs(await (await get(origin + '/sitemap.xml', job)).res.text());
  const productSitemaps = rootLocs.filter((l) => /sitemap_products/i.test(l));
  job.productSitemaps = productSitemaps;
  const urls = new Set();
  const addProducts = (locs) => locs.filter((l) => /\/products\/[^/]+$/.test(l.split('?')[0])).forEach((l) => urls.add(l));
  if (!productSitemaps.length) addProducts(rootLocs);
  for (const sm of productSitemaps) {
    addProducts(extractLocs(await (await get(sm, job)).res.text()));
  }
  return [...urls];
}

function imageOf(data) {
  const img = data.featured_image || (Array.isArray(data.images) && data.images[0]) || '';
  const src = typeof img === 'string' ? img : (img && img.src) || '';
  return src.startsWith('//') ? 'https:' + src : src;
}

async function worker(job) {
  while (job.queue.length) {
    while (job.userPaused) await sleep(300);
    const url = job.queue.shift();
    if (!url) break;
    const jsUrl = url.split('?')[0].replace(/\/$/, '') + '.js';
    try {
      const { res, attempts } = await get(jsUrl, job);
      let data;
      try { data = await res.json(); } catch { throw new FetchError('Invalid JSON', 200, 'Invalid JSON response'); }
      job.products.push({
        url, jsUrl, id: data.id, title: data.title,
        variantCount: Array.isArray(data.variants) ? data.variants.length : 0,
        image: imageOf(data), attempts, json: data,
      });
    } catch (e) {
      job.errors.push({ url, jsUrl, status: e.status ?? 0, reason: e.reason || 'Error', message: e.message, attempts: e.attempts || 1 });
    }
    job.loaded++;
  }
}

function startWorkers(job) {
  while (job.workers < CONCURRENCY) {
    job.workers++;
    worker(job).finally(() => {
      job.workers--;
      if (job.queue.length) startWorkers(job);
      else if (!job.workers && job.status === 'loading') job.status = 'done';
    });
  }
}

const MYSHOPIFY_RE = /[a-z0-9][a-z0-9-]*\.myshopify\.com/i;

async function probe(url) {
  try {
    const res = await fetch(url, { headers: { 'User-Agent': UA, Accept: 'text/html,*/*' }, redirect: 'follow', signal: AbortSignal.timeout(TIMEOUT_MS) });
    return { res, body: await res.text() };
  } catch (e) {
    return { error: e };
  }
}

// Shopify if the homepage source references *.myshopify.com, or {origin}/admin lands on a Shopify admin/login page.
async function assertShopify(origin, job) {
  job.commands.push(curlFor(origin + '/'));
  const home = await probe(origin + '/');
  if (home.body && MYSHOPIFY_RE.test(home.body)) return;

  job.commands.push(curlFor(origin + '/admin'));
  const admin = await probe(origin + '/admin');
  if (admin.res) {
    const finalHost = new URL(admin.res.url).hostname;
    const shopifyHost = /(^|\.)myshopify\.com$/i.test(finalHost) || /(^|\.)shopify\.com$/i.test(finalHost);
    if (shopifyHost || (/\/admin/.test(new URL(admin.res.url).pathname) && MYSHOPIFY_RE.test(admin.body))) return;
  }

  if (home.error && admin.error) {
    throw new Error(`Cannot reach ${origin} (${home.error.cause?.code || home.error.message}). Check the domain and try again.`);
  }
  throw new Error(`${new URL(origin).hostname} is a non-Shopify website: no *.myshopify.com found in its source code and ${origin}/admin is not a Shopify admin page.`);
}

async function runJob(job) {
  try {
    job.status = 'discovering';
    await assertShopify(job.origin, job);
    const urls = await collectProductUrls(job.origin, job);
    job.total = urls.length;
    if (!urls.length) throw new Error('No product URLs found in sitemap.xml');
    job.status = 'loading';
    job.queue = urls.slice();
    startWorkers(job);
  } catch (e) {
    job.status = 'error';
    job.error = e.message;
  }
}

function retryFailed(job, reason) {
  const sel = job.errors.filter((e) => !reason || e.reason === reason);
  job.errors = job.errors.filter((e) => !sel.includes(e));
  job.loaded -= sel.length;
  job.queue.push(...sel.map((e) => e.url));
  job.status = 'loading';
  startWorkers(job);
  return sel.length;
}

function failureBreakdown(job) {
  const out = {};
  for (const e of job.errors) out[e.reason] = (out[e.reason] || 0) + 1;
  return out;
}

function progressOf(job) {
  return {
    id: job.id, origin: job.origin, status: job.status, error: job.error,
    total: job.total, loaded: job.loaded, errorCount: job.errors.length,
    failureBreakdown: failureBreakdown(job), retries: job.retries, rateLimitHits: job.rateLimitHits,
    paused: !!job.pause, userPaused: job.userPaused,
    productSitemaps: job.productSitemaps,
    commands: job.commands.slice(0, 5),
    current: [...job.current],
  };
}

function sendJson(res, code, obj) {
  res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8' });
  res.end(JSON.stringify(obj));
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    let b = '';
    req.on('data', (c) => { b += c; if (b.length > 1e6) req.destroy(); });
    req.on('end', () => resolve(b));
    req.on('error', reject);
  });
}

const PUBLIC = path.join(__dirname, 'public');

const server = http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url, 'http://localhost');

    if (url.pathname === '/api/settings') {
      if (req.method === 'GET') return sendJson(res, 200, settings);
      if (req.method === 'POST') {
        const n = Number(JSON.parse((await readBody(req)) || '{}').retryDelaySec);
        if (!Number.isFinite(n) || n < 0 || n > 3600) return sendJson(res, 400, { error: 'retryDelaySec must be a number between 0 and 3600' });
        settings.retryDelaySec = n;
        return sendJson(res, 200, settings);
      }
    }

    if (req.method === 'POST' && url.pathname === '/api/start') {
      const body = JSON.parse((await readBody(req)) || '{}');
      let origin;
      try { origin = normalizeStore(body.url); } catch (e) { return sendJson(res, 400, { error: e.message }); }
      const id = crypto.randomUUID();
      const job = {
        id, origin, status: 'queued', total: 0, loaded: 0,
        products: [], errors: [], queue: [], workers: 0, commands: [], productSitemaps: [],
        retries: 0, rateLimitHits: 0, pause: null, userPaused: false, current: new Set(),
      };
      jobs.set(id, job);
      runJob(job);
      return sendJson(res, 200, { id });
    }

    const rt = url.pathname.match(/^\/api\/jobs\/([\w-]+)\/retry$/);
    if (req.method === 'POST' && rt) {
      const job = jobs.get(rt[1]);
      if (!job) return sendJson(res, 404, { error: 'Job not found' });
      let reason;
      try { reason = JSON.parse((await readBody(req)) || '{}').reason; } catch {}
      if (!['loading', 'done'].includes(job.status) || !job.errors.some((e) => !reason || e.reason === reason)) return sendJson(res, 400, { error: 'Nothing to retry' });
      return sendJson(res, 200, { ok: true, requeued: retryFailed(job, reason) });
    }

    const er = url.pathname.match(/^\/api\/jobs\/([\w-]+)\/errors$/);
    if (req.method === 'GET' && er) {
      const job = jobs.get(er[1]);
      if (!job) return sendJson(res, 404, { error: 'Job not found' });
      const reason = url.searchParams.get('reason');
      const list = job.errors.filter((e) => !reason || e.reason === reason);
      return sendJson(res, 200, { total: list.length, errors: list.slice(0, 500) });
    }

    const ctl = url.pathname.match(/^\/api\/jobs\/([\w-]+)\/(pause|resume)$/);
    if (req.method === 'POST' && ctl) {
      const job = jobs.get(ctl[1]);
      if (!job) return sendJson(res, 404, { error: 'Job not found' });
      job.userPaused = ctl[2] === 'pause';
      return sendJson(res, 200, { userPaused: job.userPaused });
    }

    const snap = url.pathname.match(/^\/api\/jobs\/([\w-]+)\/results$/);
    if (req.method === 'GET' && snap) {
      const job = jobs.get(snap[1]);
      if (!job) return sendJson(res, 404, { error: 'Job not found' });
      return sendJson(res, 200, {
        id: job.id, origin: job.origin, status: job.status, total: job.total, loaded: job.loaded,
        userPaused: job.userPaused,
        products: job.products.map(({ json, ...rest }) => rest),
        errors: job.errors,
      });
    }

    const m = url.pathname.match(/^\/api\/jobs\/([\w-]+)$/);
    if (req.method === 'GET' && m) {
      const job = jobs.get(m[1]);
      if (!job) return sendJson(res, 404, { error: 'Job not found' });
      const summary = progressOf(job);
      if (job.status === 'done') {
        summary.products = job.products.map(({ json, ...rest }) => rest);
      }
      if (job.status === 'done') summary.errors = job.errors;
      return sendJson(res, 200, summary);
    }

    const p = url.pathname.match(/^\/api\/jobs\/([\w-]+)\/products\/(\d+)$/);
    if (req.method === 'GET' && p) {
      const job = jobs.get(p[1]);
      const prod = job && job.products.find((x) => String(x.id) === p[2]);
      if (!prod) return sendJson(res, 404, { error: 'Not found' });
      return sendJson(res, 200, prod.json);
    }

    if (req.method === 'GET') {
      const file = url.pathname === '/' ? '/index.html' : url.pathname;
      const full = path.join(PUBLIC, path.normalize(file));
      if (!full.startsWith(PUBLIC)) { res.writeHead(403); return res.end(); }
      return fs.readFile(full, (err, data) => {
        if (err) { res.writeHead(404); return res.end('Not found'); }
        const types = { '.html': 'text/html', '.js': 'text/javascript', '.css': 'text/css' };
        res.writeHead(200, { 'Content-Type': (types[path.extname(full)] || 'application/octet-stream') + '; charset=utf-8' });
        res.end(data);
      });
    }
    res.writeHead(405); res.end();
  } catch (e) {
    sendJson(res, 500, { error: e.message });
  }
});

const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const wsClients = new Set();

function wsFrame(opcode, payload) {
  const len = payload.length;
  const head = len < 126 ? Buffer.from([0x80 | opcode, len])
    : len < 65536 ? Buffer.from([0x80 | opcode, 126, len >> 8, len & 255])
    : Buffer.concat([Buffer.from([0x80 | opcode, 127, 0, 0, 0, 0]), Buffer.from([len >>> 24, (len >> 16) & 255, (len >> 8) & 255, len & 255])]);
  return Buffer.concat([head, payload]);
}

server.on('upgrade', (req, socket) => {
  const u = new URL(req.url, 'http://localhost');
  const key = req.headers['sec-websocket-key'];
  if (u.pathname !== '/ws' || !key) return socket.destroy();
  const accept = crypto.createHash('sha1').update(key + WS_GUID).digest('base64');
  socket.write(`HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\n\r\n`);
  const client = { socket, jobId: u.searchParams.get('job') };
  wsClients.add(client);
  const drop = () => { wsClients.delete(client); socket.destroy(); };
  socket.on('data', (buf) => {
    const op = buf[0] & 0x0f;
    if (op === 0x8) { socket.end(wsFrame(0x8, Buffer.alloc(0))); drop(); }
    else if (op === 0x9) socket.write(wsFrame(0xa, Buffer.alloc(0)));
  });
  socket.on('close', drop);
  socket.on('error', drop);
});

setInterval(() => {
  for (const c of wsClients) {
    const job = jobs.get(c.jobId);
    if (job) c.socket.write(wsFrame(0x1, Buffer.from(JSON.stringify(progressOf(job)))));
  }
}, 250);

server.listen(PORT, () => console.log(`Open http://localhost:${PORT}`));
