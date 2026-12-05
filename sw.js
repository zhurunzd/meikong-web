// MeiKongProject 分片拼装 Service Worker
// 拦截 /Build/index.html.data 与 /Build/index.html.wasm，从 jsDelivr 多镜像有序并发流式拼装
const CONFIG_URL = './slices.json';
let CFG = null;
let cfgAt = 0;

const CONCURRENCY = 12;       // 并行预取窗口
const HDR_TIMEOUT = 10000;   // 单次请求等响应头
const PART_TIMEOUT = 60000;  // 等某片可读
const CHUNK_TIMEOUT = 30000; // 两块之间的最大空档
const MAX_RETRY = 4;         // 单片累积重试上限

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
  if (mirror.indexOf("{file}") >= 0) return mirror.replace("{file}", name);
  // jsDelivr 对 "@ref" 形式会做整包体积校验，>50MB 直接 403；
  // 单文件路径（不带 @ref）不受该限制，跟随默认分支，对不可变分片完全等价。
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

// 单片下载：多镜像轮换 + 重试，响应头阶段有硬超时
async function fetchPart(cfg, kind, idx, rounds) {
  const name = cfg.parts[kind].files[idx].name;
  const mirrors = cfg.mirrors;
  let lastErr = null;
  for (let attempt = 0; attempt < (rounds || 3); attempt++) {
    for (const m of mirrors) {
      const ac = new AbortController();
      const t = setTimeout(() => { try { ac.abort(); } catch (e) {} }, HDR_TIMEOUT);
      try {
        const r = await fetch(partUrl(cfg, m, kind, name), {
          cache: 'no-store', mode: 'cors', signal: ac.signal
        });
        clearTimeout(t);
        if (r.ok) return r;
        lastErr = new Error(name + ' ' + r.status);
        try { r.body && r.body.cancel(); } catch (e) {}
      } catch (e) {
        clearTimeout(t);
        lastErr = e;
      }
    }
    await new Promise(res => setTimeout(res, 300 * (attempt + 1)));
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
  const inflight = new Map();   // idx -> Promise<Response>
  const tries = new Map();      // idx -> 已重试次数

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
    if (now - lastNotify < 250) return;
    lastNotify = now;
    try {
      if (clientId) self.clients.get(clientId).then(c => {
        if (c) c.postMessage({ type: 'slice-progress', kind: kind, loaded: loaded, total: total });
      });
    } catch (e) {}
  };

  // 当前片失败：换镜像重取；超过上限才真正抛错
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
      'X-Assembled': 'jsdelivr'
    }
  });
}

self.addEventListener('install', e => { self.skipWaiting(); });

self.addEventListener('activate', e => { e.waitUntil(self.clients.claim()); });

self.addEventListener('fetch', event => {
  const req = event.request;
  if (req.method !== 'GET') return;
  const url = new URL(req.url);
  if (url.origin !== self.location.origin) return;

  let kind = null;
  if (url.pathname.endsWith('/Build/index.html.data')) kind = 'data';
  else if (url.pathname.endsWith('/Build/index.html.wasm')) kind = 'wasm';
  if (!kind) return;

  const clientId = event.clientId || (event.resultingClientId || '');
  event.respondWith((async () => {
    const res = await streamAssembled(kind, clientId);
    if (res) return res;
    // 配置缺失或分片不可用时回退本地源站（SW 内的 fetch 不会再次触发自身）
    return fetch(req, { cache: 'no-store' });
  })());
});
