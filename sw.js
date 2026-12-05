// MeiKongProject 分片拼装 Service Worker
// 拦截 /Build/index.html.data 与 /Build/index.html.wasm，多镜像有序并发流式拼装
// v3: 首块 8s 探测（连上不出数据立即换源） + {file} 直连 + 并发 12
const CONFIG_URL = './slices.json';
const PART_CACHE = 'mk-parts-v10';
let CFG = null;
let cfgAt = 0;

const CONCURRENCY = 6;
const HDR_TIMEOUT = 15000;
const FIRST_TIMEOUT = 10000;
const PART_TIMEOUT = 300000;
const CHUNK_TIMEOUT = 45000;
const MAX_RETRY = 8;

async function getCfg(force) {
  if (CFG && !force && Date.now() - cfgAt < 60000) return CFG;
  try {
    const r = await fetch(CONFIG_URL + '?t=' + Date.now(), { cache: 'no-store' });
    if (!r.ok) throw new Error('cfg ' + r.status);
    CFG = await r.json();
    cfgAt = Date.now();
  } catch (e) {
    CFG = null;
  }
  return CFG;
}

function partUrl(cfg, mirror, kind, name) {
  if (mirror.indexOf('{file}') >= 0) return mirror.replace('{file}', name);
  if (cfg.pin && cfg.ref) {
    return mirror + '/gh/' + cfg.owner + '/' + cfg.repo + '@' + cfg.ref + '/' + cfg.dir + '/' + name;
  }
  return mirror + '/gh/' + cfg.owner + '/' + cfg.repo + '/' + cfg.dir + '/' + name;
}

function timeout(p, ms, msg) {
  let t;
  const killer = new Promise((_, rej) => { t = setTimeout(() => rej(new Error(msg)), ms); });
  return Promise.race([p, killer]).finally(() => clearTimeout(t));
}

function wrapFirst(firstValue, reader) {
  return new ReadableStream({
    start(c) { try { c.enqueue(firstValue); } catch (e) {} },
    async pull(c) {
      try {
        const r = await reader.read();
        if (r.done) { c.close(); return; }
        c.enqueue(r.value);
      } catch (e) { try { c.error(e); } catch (_) {} }
    },
    cancel(reason) { try { reader.cancel(reason); } catch (e) {} }
  });
}

async function fetchPart(cfg, kind, idx, rounds) {
  const name = cfg.parts[kind].files[idx].name;
  const mirrors = cfg.mirrors;
  const _n = mirrors.length;
  const _start = idx % _n;
  let lastErr = null;

  let cache = null;
  try { cache = await caches.open(PART_CACHE); } catch (e) { cache = null; }
  const key = self.location.origin + '/__mkpart__/' + kind + '/' + idx;

  if (cache) {
    try {
      const hit = await cache.match(key);
      if (hit) {
        return new Response(hit.body, {
          status: 200,
          headers: { 'Content-Type': 'application/octet-stream', 'X-Src': 'local-cache' }
        });
      }
    } catch (e) {}
  }

  for (let attempt = 0; attempt < (rounds || 3); attempt++) {
    for (let _k = 0; _k < _n; _k++) {
      const m = mirrors[(_start + _k) % _n];
      const ac = new AbortController();
      const t = setTimeout(() => { try { ac.abort(); } catch (e) {} }, HDR_TIMEOUT);
      let reader = null;
      try {
        const r = await fetch(partUrl(cfg, m, kind, name), {
          cache: 'no-store', mode: 'cors', signal: ac.signal
        });
        clearTimeout(t);
        if (!r.ok || !r.body) {
          lastErr = new Error(name + ' http' + r.status + ' @' + m);
          try { r.body && r.body.cancel(); } catch (e) {}
          continue;
        }
        reader = r.body.getReader();
        const first = await timeout(reader.read(), FIRST_TIMEOUT, 'stall ' + name + ' @' + m);
        if (first.done) {
          lastErr = new Error(name + ' empty @' + m);
          try { reader.cancel(); } catch (e) {}
          continue;
        }

        const chunks = [first.value];
        const src = new ReadableStream({
          start(c) { c.enqueue(first.value); },
          async pull(c) {
            try {
              const rr = await reader.read();
              if (rr.done) {
                let got = 0;
                for (let _i = 0; _i < chunks.length; _i++) got += chunks[_i].byteLength;
                const want = cfg.parts[kind].files[idx].bytes;
                if (got !== want) {
                  throw new Error('part ' + name + ' short ' + got + '/' + want);
                }
                c.close();
                if (cache) {
                  try {
                    const blob = new Blob(chunks, { type: 'application/octet-stream' });
                    await cache.put(key, new Response(blob, {
                      headers: { 'Content-Type': 'application/octet-stream' }
                    }));
                  } catch (e) {}
                }
                return;
              }
              chunks.push(rr.value);
              c.enqueue(rr.value);
            } catch (e) {
              try { c.error(e); } catch (_) {}
            }
          },
          cancel() { try { reader.cancel(); } catch (e) {} }
        });

        return new Response(src, {
          status: 200,
          headers: { 'Content-Type': 'application/octet-stream', 'X-Src': m }
        });
      } catch (e) {
        clearTimeout(t);
        lastErr = e;
        try { ac.abort(); } catch (_) {}
        try { reader && reader.cancel(); } catch (_) {}
      }
    }
    await new Promise(res => setTimeout(res, 250 * (attempt + 1)));
  }
  throw lastErr || new Error('part fail ' + name);
}

async function streamAssembled(kind, clientId) {
  const cfg = await getCfg();
  if (!cfg || !cfg.owner || !cfg.repo || !cfg.parts || !cfg.parts[kind]) return null;

  const total = cfg.parts[kind].total;
  const chunks = cfg.parts[kind].chunks;
  let loaded = 0;
  let cursor = 0;
  let reader = null;
  const inflight = new Map();
  const tries = new Map();

  const launch = (i) => {
    if (i >= chunks || inflight.has(i)) return;
    inflight.set(i, fetchPart(cfg, kind, i, 2));
  };
  const fill = () => {
    for (let k = 0; k < CONCURRENCY; k++) launch(cursor + k);
  };
  fill();

  let lastNotify = 0;
  const notify = () => {
    const now = Date.now();
    if (now - lastNotify < 200) return;
    lastNotify = now;
    try {
      if (clientId) self.clients.get(clientId).then(c => {
        if (c) c.postMessage({ type: 'slice-progress', kind: kind, loaded: loaded, total: total });
      });
    } catch (e) {}
  };

  const dropAndRetry = (i, err) => {
    inflight.delete(i);
    const t = (tries.get(i) || 0) + 1;
    tries.set(i, t);
    if (t > MAX_RETRY) throw err;
    launch(i);
  };

  const stream = new ReadableStream({
    async pull(controller) {
      for (;;) {
        if (reader) {
          let res;
          try {
            res = await timeout(reader.read(), CHUNK_TIMEOUT, 'chunk timeout ' + cursor);
          } catch (e) {
            try { await reader.cancel(); } catch (_) {}
            reader = null;
            try { dropAndRetry(cursor, e); } catch (f) { controller.error(f); return; }
            continue;
          }
          if (!res.done) {
            loaded += res.value.byteLength;
            controller.enqueue(res.value);
            notify();
            return;
          }
          reader = null;
          inflight.delete(cursor);
          cursor++;
          fill();
          continue;
        }
        if (cursor >= chunks) { controller.close(); return; }
        if (!inflight.has(cursor)) { launch(cursor); }
        let r;
        try {
          r = await timeout(inflight.get(cursor), PART_TIMEOUT, 'part timeout ' + cursor);
        } catch (e) {
          try { dropAndRetry(cursor, e); } catch (f) { controller.error(f); return; }
          continue;
        }
        reader = r.body.getReader();
      }
    },
    cancel() {
      for (const p of inflight.values()) {
        try { p.then(r => { try { r.body.cancel(); } catch (e) {} }).catch(() => {}); } catch (e) {}
      }
      inflight.clear();
      if (reader) { try { reader.cancel(); } catch (e) {} }
      reader = null;
    }
  });

  return new Response(stream, {
    status: 200,
    headers: {
      'Content-Type': kind === 'wasm' ? 'application/wasm' : 'application/octet-stream',
      'Content-Length': String(total),
      'Cache-Control': 'public, max-age=86400',
      'X-Assembled': 'slices-v10'
    }
  });
}

self.addEventListener('install', e => { self.skipWaiting(); });

self.addEventListener('activate', e => {
  e.waitUntil((async () => {
    try {
      const ks = await caches.keys();
      await Promise.all(ks.filter(k => k.indexOf('mk-parts-') === 0 && k !== PART_CACHE).map(k => caches.delete(k)));
    } catch (_) {}
    try { await self.clients.claim(); } catch (_) {}
  })());
});

self.addEventListener('fetch', event => {
  const req = event.request;
  if (req.method !== 'GET') return;
  const url = new URL(req.url);
  if (url.origin !== self.location.origin) return;

  let kind = null;
  if (url.pathname.endsWith('/Build/index.html.data')) kind = 'data';
  if (!kind) return;

  const clientId = event.clientId || (event.resultingClientId || '');
  event.respondWith((async () => {
    const res = await streamAssembled(kind, clientId);
    if (res) return res;
    return fetch(req, { cache: 'no-store' });
  })());
});
