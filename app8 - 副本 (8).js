const express = require('express');
const { spawn, execSync } = require('child_process');
const http = require('http');
const net = require('net');
const axios = require('axios');
const { SocksProxyAgent } = require('socks-proxy-agent');
const fs = require('fs');
const path = require('path');
const os = require('os');

const app = express();
const PORT = 9988;
const SOCKS5_PROXY = 'socks5h://127.0.0.1:10808';
const USE_PROXY = !!SOCKS5_PROXY && SOCKS5_PROXY !== 'socks5h://127.0.0.1:0';
const socksAgent = USE_PROXY ? new SocksProxyAgent(SOCKS5_PROXY, {
  keepAlive: true,       // 复用 TCP 隧道，HLS 同一 CDN 分片免重复握手
  keepAliveMsecs: 60000,
  maxSockets: 20,        // 连接池上限，防多路直播 TCP 风暴
  maxFreeSockets: 5,
  timeout: 30000,
}) : undefined;

// ========== 常量 ==========
const USER_AGENT = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36';
const CACHE_TTL_INFO = 900_000;     // VOD 信息缓存 15min
const CACHE_TTL_LIVE = 30_000;      // 直播信息缓存 30s
const CACHE_TTL_SIDX = 3_600_000;   // sidx 字节范围缓存 1h
const STREAM_TIMEOUT = 30 * 60 * 1000; // 单次推流超时 30min

// ========== LRU 缓存（防内存无限增长）==========
class LRUMap extends Map {
  constructor(maxSize = 200) {
    super();
    this.maxSize = maxSize;
    this.accessOrder = [];
  }
  set(key, value) {
    if (this.size >= this.maxSize && !this.has(key)) {
      const oldest = this.accessOrder.shift();
      this.delete(oldest);
    }
    super.set(key, value);
    this._touch(key);
    return this;
  }
  get(key) {
    if (this.has(key)) this._touch(key);
    return super.get(key);
  }
  _touch(key) {
    this.accessOrder = this.accessOrder.filter(k => k !== key);
    this.accessOrder.push(key);
  }
}

// ========== 全局 Axios 实例（复用连接池，减少重复配置）==========
const apiClient = axios.create({
  httpsAgent: socksAgent,
  httpAgent: socksAgent,
  timeout: 30000,
  headers: { 'User-Agent': USER_AGENT, 'Referer': 'https://www.youtube.com/' },
});

// ========== 代理环境变量帮助函数（消除重复代码）==========
function createProxyEnv(extra = {}) {
  if (!USE_PROXY) return { ...process.env, ...extra };
  return {
    ...process.env,
    HTTP_PROXY: SOCKS5_PROXY,
    HTTPS_PROXY: SOCKS5_PROXY,
    http_proxy: SOCKS5_PROXY,
    https_proxy: SOCKS5_PROXY,
    ALL_PROXY: SOCKS5_PROXY,
    all_proxy: SOCKS5_PROXY,
    ...extra,
  };
}

// ========== 本地 HTTP→SOCKS5 代理桥 ==========
// ffmpeg 不支持 SOCKS5 代理，只认 HTTP_PROXY 环境变量/-http_proxy 参数
// 所以启动一个本地 HTTP 代理，手动通过 net.Socket 走 SOCKS5 协议连接目标
let localProxyPort = 0;
let localProxyServer = null;

function socks5Connect(targetHost, targetPort, timeout, callback) {
  const proxyMatch = SOCKS5_PROXY.match(/^socks5h?:\/\/([^:]+):(\d+)$/);
  if (!proxyMatch) return callback(new Error('Invalid SOCKS5 proxy'));
  const [, pxyHost, pxyPortStr] = proxyMatch;
  const pxyPort = parseInt(pxyPortStr);

  const sock = new net.Socket();
  sock.setTimeout(timeout || 15000);

  sock.connect(pxyPort, pxyHost, () => {
    // Step 1: SOCKS5 握手 — 无认证
    sock.write(Buffer.from([0x05, 0x01, 0x00]));
  });

  let handshakeBuf = Buffer.alloc(0);
  let state = 0; // 0=waiting auth, 1=waiting connect

  const onData = (chunk) => {
    handshakeBuf = Buffer.concat([handshakeBuf, chunk]);

    if (state === 0 && handshakeBuf.length >= 2) {
      if (handshakeBuf[0] !== 0x05 || handshakeBuf[1] !== 0x00) {
        sock.destroy();
        return callback(new Error('SOCKS5 认证失败'));
      }
      // Step 2: 发送 CONNECT 请求（域名模式 0x03）
      const hostBuf = Buffer.from(targetHost, 'utf8');
      const reqBuf = Buffer.alloc(7 + hostBuf.length);
      reqBuf[0] = 0x05; reqBuf[1] = 0x01; reqBuf[2] = 0x00; reqBuf[3] = 0x03;
      reqBuf[4] = hostBuf.length;
      hostBuf.copy(reqBuf, 5);
      reqBuf.writeUInt16BE(targetPort, 5 + hostBuf.length);
      sock.write(reqBuf);

      state = 1;
      handshakeBuf = Buffer.alloc(0);
      return;
    }

    if (state === 1 && handshakeBuf.length >= 10) {
      if (handshakeBuf[0] !== 0x05 || handshakeBuf[1] !== 0x00) {
        const codes = ['OK','general','not allowed','network unreachable','host unreachable','refused','TTL expired','command not supported','addr type not supported'];
        const msg = codes[handshakeBuf[1]] || `code ${handshakeBuf[1]}`;
        sock.destroy();
        return callback(new Error(`SOCKS5 连接失败: ${msg}`));
      }
      sock.removeListener('data', onData);
      sock.setTimeout(0);
      callback(null, sock);
    }
  };

  sock.on('data', onData);
  sock.on('error', (err) => { sock.removeListener('data', onData); callback(err); });
  sock.on('timeout', () => { sock.removeListener('data', onData); sock.destroy(); callback(new Error('SOCKS5 超时')); });
}

function initProxyBridge() {
  return new Promise((resolve, reject) => {
    if (localProxyServer) return resolve(localProxyPort);

    localProxyServer = http.createServer();

    // ⚡ CONNECT 隧道：ffmpeg 通过 HTTP 代理连 manifest.googlevideo.com
    localProxyServer.on('connect', (req, clientSocket, head) => {
    const [host, portStr] = req.url.split(':');
    const targetPort = parseInt(portStr) || 443;

    log(`🔌 CONNECT 隧道: ${host}:${targetPort}`);

    socks5Connect(host, targetPort, 30000, (err, remoteSocket) => {
      if (err) {
        logError(`CONNECT 失败 ${host}:${targetPort}: ${err.message}`);
        try { clientSocket.end('HTTP/1.1 502 Bad Gateway\r\n\r\n'); } catch (e) {}
        return;
      }

      clientSocket.write('HTTP/1.1 200 Connection Established\r\n\r\n');
      if (head.length > 0) remoteSocket.write(head);

      remoteSocket.on('error', () => {});
      clientSocket.on('error', () => {});
      remoteSocket.pipe(clientSocket);
      clientSocket.pipe(remoteSocket);
    });
  });

  // 普通 HTTP 请求 → 通过 SOCKS5
  localProxyServer.on('request', (req, res) => {
    const targetHost = req.headers.host?.split(':')[0] || 'localhost';
    const targetPort = parseInt(req.headers.host?.split(':')[1] || '80');

    socks5Connect(targetHost, targetPort, 15000, (err, tunnel) => {
      if (err) { res.writeHead(502).end(err.message); return; }

      // 构建 HTTP 请求
      let reqStr = `${req.method} ${req.url} HTTP/1.1\r\n`;
      for (const [k, v] of Object.entries(req.headers)) {
        if (k !== 'host' && k !== 'connection') reqStr += `${k}: ${v}\r\n`;
      }
      reqStr += `Host: ${targetHost}\r\nConnection: close\r\n\r\n`;
      tunnel.write(reqStr);
      req.pipe(tunnel);

      // 解析响应
      let resBuf = Buffer.alloc(0);
      const onData = (chunk) => {
        resBuf = Buffer.concat([resBuf, chunk]);
        const idx = resBuf.indexOf('\r\n\r\n');
        if (idx >= 0) {
          const headerStr = resBuf.slice(0, idx).toString();
          const lines = headerStr.split('\r\n');
          const statusLine = lines[0];
          const statusCode = parseInt(statusLine.split(' ')[1]) || 200;
          const headers = {};
          for (let i = 1; i < lines.length; i++) {
            const colon = lines[i].indexOf(':');
            if (colon > 0) headers[lines[i].slice(0, colon).trim().toLowerCase()] = lines[i].slice(colon + 1).trim();
          }
          res.writeHead(statusCode, headers);
          const body = resBuf.slice(idx + 4);
          if (body.length > 0) res.write(body);
          tunnel.removeListener('data', onData); // ⬅️ 移除监听器，防止 body 数据累积泄漏
          tunnel.pipe(res);
        }
      };
      tunnel.on('data', onData);
      tunnel.on('error', () => {});
    });
  });

    localProxyServer.listen(0, '127.0.0.1', () => {
      localProxyPort = localProxyServer.address().port;
      log(`🔌 HTTP→SOCKS5 代理桥启动: 127.0.0.1:${localProxyPort} → ${SOCKS5_PROXY}`);
      resolve(localProxyPort);
    });
    localProxyServer.on('error', (err) => reject(err));
  });
}

function getLocalHttpProxyUrl() {
  return `http://127.0.0.1:${localProxyPort}`;
}

const YTDLP_PATH = path.join(__dirname, 'yt-dlp.exe');

const MAX_CONCURRENT = 6;
let currentConnections = 0;

const videoCache = new LRUMap(200);
const sidxCache = new LRUMap(100); // format_url → { initRange, indexRange }

function log(msg, ...args) {
  const ts = new Date().toISOString();
  console.log(`[${ts}] ${msg}`, ...args);
}

function logError(msg, ...args) {
  const ts = new Date().toISOString();
  console.error(`[${ts}] ❌ ${msg}`, ...args);
}

async function getVideoInfo(videoId, debug = false) {
  const cacheKey = `yt_${videoId}`;
  const cached = videoCache.get(cacheKey);

  if (cached && Date.now() - cached.timestamp < (cached.isLive ? CACHE_TTL_LIVE : CACHE_TTL_INFO)) {
    if (debug) console.log(`[CACHE] Hit for ${videoId}`);
    return cached.data;
  }

  return new Promise((resolve, reject) => {
    const args = [
      '--no-warnings',
      '--no-playlist',
      '--js-runtime', 'node',
       '--cookies', 'cookies.txt',
      '--dump-json',
      '--socket-timeout', '20',
      '--extractor-args', 'youtube:player_client=web,default',
    ];

    if (USE_PROXY) args.push('--proxy', SOCKS5_PROXY);
    args.push(`https://www.youtube.com/watch?v=${videoId}`);

    const spawnOpts = { timeout: 45000, env: createProxyEnv() };
    const ytdlp = spawn(YTDLP_PATH, args, spawnOpts);
    let stdout = '', stderr = '';
    const startTime = Date.now();

    ytdlp.stdout.on('data', data => stdout += data.toString());
    ytdlp.stderr.on('data', data => {
      const str = data.toString();
      stderr += str;
      if (str.includes('ERROR:') || str.includes('Unable to')) {
        console.warn(`[yt-dlp] ${str.trim()}`);
      }
    });

    ytdlp.on('close', code => {
      const duration = Date.now() - startTime;
      log(`yt-dlp exit code ${code} in ${duration}ms for ${videoId}`);

      if (code !== 0) {
        let errorMsg = stderr || 'Unknown error';
        reject(new Error(`yt-dlp failed (${code}): ${errorMsg.substring(0, 200)}`));
        return;
      }

      try {
        const info = JSON.parse(stdout);
        const liveFlag = info.is_live || info.was_live;

        videoCache.set(cacheKey, {
          data: info,
          timestamp: Date.now(),
          isLive: liveFlag
        });

        log(`✅ ${liveFlag ? '🔴 LIVE' : '🎬 VOD'} "${info.title?.substring(0, 40) || 'Unknown'}..."`);
        resolve(info);
      } catch (e) {
        reject(new Error(`JSON parse failed: ${e.message}`));
      }
    });

    ytdlp.on('error', err => {
      reject(new Error(`yt-dlp spawn error: ${err.message}`));
    });
  });
}

function isLive(info) {
  return info.is_live || info.was_live ||
    (info.formats && info.formats.some(f =>
      f.format_note?.toLowerCase().includes('live') ||
      f.protocol?.includes('live')
    ));
}

// ISOBMFF 盒子解析：在 buffer 中递归查找指定类型的盒子
function findBox(buffer, targetType, startOffset, endOffset) {
  let offset = startOffset;
  endOffset = endOffset || buffer.length;
  while (offset + 8 <= Math.min(endOffset, buffer.length)) {
    let size = buffer.readUInt32BE(offset);
    const type = buffer.toString('ascii', offset + 4, offset + 8);

    if (size === 1) {
      // 64-bit 扩展大小
      if (offset + 16 > buffer.length) break;
      size = Number(buffer.readBigUInt64BE(offset + 8));
    }
    if (size < 8 || offset + size > endOffset + 8) break;

    if (type === targetType) return { offset, size };

    // 容器盒子：递归查找
    const containerTypes = ['moov', 'trak', 'mdia', 'minf', 'stbl', 'mvex', 'udta', 'moof', 'edts', 'dinf'];
    if (containerTypes.includes(type)) {
      const found = findBox(buffer, targetType, offset + (size === 1 ? 16 : 8), Math.min(offset + size - 1, endOffset));
      if (found) return found;
    }

    offset += (size === 1) ? 16 : (size === 0 ? 8 : size);
    if (size === 0) break;
  }
  return null;
}

// 获取 MP4 文件的 sidx 盒子位置，用于 DASH SegmentBase
async function getSidxRanges(formatUrl) {
  // 带 TTL 的缓存读取
  const cached = sidxCache.get(formatUrl);
  if (cached) {
    if (Date.now() - cached.ts < CACHE_TTL_SIDX) return cached.data;
    sidxCache.delete(formatUrl);
  }
  try {
    const response = await apiClient({
      url: formatUrl,
      headers: { 'Range': 'bytes=0-8191' },
      responseType: 'arraybuffer',
      timeout: 8000,
    });
    const buffer = Buffer.from(response.data);
    const sidx = findBox(buffer, 'sidx', 0);
    if (sidx && sidx.offset > 0) {
      const info = {
        initRange: `0-${sidx.offset - 1}`,
        indexRange: `${sidx.offset}-${sidx.offset + sidx.size - 1}`,
      };
      log(`📐 sidx found @ ${info.indexRange} for format`);
      sidxCache.set(formatUrl, { data: info, ts: Date.now() });
      return info;
    }
  } catch (e) {
    // sidx not found or download failed — use SegmentTemplate fallback
  }
  sidxCache.set(formatUrl, { data: null, ts: Date.now() });
  return null;
}

function selectQuality(formats, qualityParam, isLive, pMode) {
  const valid = formats.filter(f => f.vcodec !== 'none' && f.height > 0)
    .sort((a, b) => (b.height || 0) - (a.height || 0));
  if (valid.length === 0) return [];

  const defaultQualities = {
    dash: isLive ? 'best' : 'best',
    hls: isLive ? 720 : 360,
    vod: isLive ? 720 : 360,
    auto: isLive ? 720 : 'best'
  };

  let target = qualityParam || defaultQualities[pMode || 'auto'];

  if (target === 'best' || target === 'all') return valid.slice(0, target === 'all' ? 5 : 1);
  if (target === 'worst') return [valid[valid.length - 1]];

  const height = parseInt(target);
  if (isNaN(height)) return [valid[0]];

  const exact = valid.filter(f => f.height === height);
  if (exact.length > 0) return exact;

  const lower = valid.filter(f => f.height <= height);
  return lower.length > 0 ? [lower[0]] : [valid[valid.length - 1]];
}

async function generateDash(info, videoId, isLiveFlag, quality, pMode) {
  if (isLiveFlag) {
    const mixed = info.formats.filter(f => f.vcodec !== 'none' && f.acodec !== 'none')
      .sort((a, b) => (b.height || 0) - (a.height || 0));
    if (mixed.length === 0) throw new Error('No mixed stream for live');

    const selected = selectQuality(mixed, quality, true, pMode);
    const reps = selected.map(f => `
      <Representation id="${f.format_id}" bandwidth="${Math.round((f.tbr || 1000) * 1000)}" codecs="${f.codecs || f.vcodec}" width="${f.width || 1280}" height="${f.height || 720}" frameRate="${f.fps || 30}">
        <BaseURL>/proxy/${videoId}/${f.format_id}</BaseURL>
      </Representation>`).join('\n');

    return `<?xml version="1.0" encoding="utf-8"?>
<MPD xmlns="urn:mpeg:dash:schema:mpd:2011" type="dynamic" minimumUpdatePeriod="PT5S" timeShiftBufferDepth="PT300S" profiles="urn:mpeg:dash:profile:isoff-live:2011">
  <Period>
    <AdaptationSet mimeType="video/mp4" startWithSAP="1">
${reps}
    </AdaptationSet>
  </Period>
</MPD>`;
  }

  // VOD: 获取真实 sidx 字节范围用于 SegmentBase，实现按需分段下载
  const videos = info.formats.filter(f => f.vcodec !== 'none' && f.acodec === 'none');
  const audios = info.formats.filter(f => f.acodec !== 'none' && f.vcodec === 'none');
  if (videos.length === 0) throw new Error('No video stream');
  if (audios.length === 0) {
    const mixed = info.formats.find(f => f.vcodec !== 'none' && f.acodec !== 'none');
    if (!mixed) throw new Error('No audio stream available');
    audios.push({ ...mixed, format_id: mixed.format_id + '_audio' });
  }

  const selectedVideos = selectQuality(videos, quality, false, pMode);
  const selectedAudios = audios.slice(0, 1);

  // 并行获取所有选中格式的真实 sidx 范围
  const allFormats = [...selectedVideos, ...selectedAudios];
  const sidxPromises = allFormats.map(async (f) => {
    if (!f.url) return { f, ranges: null };
    const ranges = await getSidxRanges(f.url);
    return { f, ranges };
  });
  const sidxResults = await Promise.all(sidxPromises);

  // 构建 Representation（含真实 SegmentBase）
  const buildRep = (f, prefix, extraAttrs, innerXML = '') => {
    const result = sidxResults.find(r => r.f === f);
    const ranges = result?.ranges;
    const segBase = ranges
      ? `\n        <SegmentBase indexRange="${ranges.indexRange}">\n          <Initialization range="${ranges.initRange}"/>\n        </SegmentBase>`
      : '';

    return `      <Representation id="${prefix}${f.format_id}" bandwidth="${Math.round((f.tbr || f.abr || 1000) * 1000)}" codecs="${f.codecs || f.vcodec || f.acodec}"${extraAttrs}>
${innerXML}        <BaseURL>/proxy/${videoId}/${f.format_id}</BaseURL>${segBase}
      </Representation>`;
  };

  const vReps = selectedVideos.map(f =>
    buildRep(f, 'v', ` width="${f.width}" height="${f.height}" frameRate="${f.fps || 30}"`)
  ).join('\n');

  const aReps = selectedAudios.map(f =>
    buildRep(f, 'a', ` audioSamplingRate="${f.asr || 48000}"`,
      '        <AudioChannelConfiguration schemeIdUri="urn:mpeg:dash:23003:3:audio_channel_configuration:2011" value="2"/>\n')
  ).join('\n');

  // 有 sidx → on-demand 分段；无 sidx → full 模式
  const hasSidx = sidxResults.some(r => r.ranges);
  const profile = hasSidx
    ? 'urn:mpeg:dash:profile:isoff-on-demand:2011'
    : 'urn:mpeg:dash:profile:full:2011';

  const duration = info.duration || 0;
  return `<?xml version="1.0" encoding="utf-8"?>
<MPD xmlns="urn:mpeg:dash:schema:mpd:2011" type="static" mediaPresentationDuration="PT${duration}S" minBufferTime="PT2S" profiles="${profile}">
  <Period>
    <AdaptationSet mimeType="video/mp4" startWithSAP="1">
${vReps}
    </AdaptationSet>
    <AdaptationSet mimeType="audio/mp4" lang="eng">
${aReps}
    </AdaptationSet>
  </Period>
</MPD>`;
}

app.use((req, res, next) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  next();
});

app.get('/channel', (req, res) => {
  const handle = req.query.handle;
  if (!handle) return res.status(400).json({ error: 'Missing handle parameter' });

  const page = parseInt(req.query.page) || 1;
  const itemsPerPage = 20;
  const startItem = (page - 1) * itemsPerPage + 1;
  const endItem = page * itemsPerPage;

  log(`📺 频道解析: ${handle} | 页码: ${page}`);

  const spawnOpts = { env: createProxyEnv({ YTDLP_ALL_PROXY: SOCKS5_PROXY }) };

  const ytdlp = spawn(YTDLP_PATH, [
    '--proxy', SOCKS5_PROXY,
    '--flat-playlist',
    '--get-id', '--get-title',
    '--js-runtime', 'node',
    '--playlist-start', startItem.toString(),
    '--playlist-end', endItem.toString(),
    `https://www.youtube.com/${handle}/videos`
  ], spawnOpts);

  let output = '';
  ytdlp.stdout.on('data', data => output += data.toString());

  ytdlp.on('close', () => {
    const lines = output.trim().split('\n');
    const videos = [];
    for (let i = 0; i < lines.length; i += 2) {
      if (lines[i] && lines[i + 1]) {
        videos.push({
          index: startItem + Math.floor(i / 2),
          title: lines[i],
          id: lines[i + 1],
          play_url: `http://${req.headers.host}/play?id=${lines[i + 1]}`
        });
      }
    }

    res.json({
      handle: handle,
      current_page: page,
      total_results: videos.length,
      results: videos
    });
  });
});

app.get('/play', async (req, res) => {
  const videoId = req.query.id;
  const quality = (req.query.quality || '').replace(/p$/, '');
  const pMode = (req.query.p || 'dash').toLowerCase();

  if (!videoId) return res.status(400).json({ error: 'Missing id' });

  if ((pMode === 'vod' || pMode === 'hls') && currentConnections >= MAX_CONCURRENT) {
    log(`❌ 并发已满 (${currentConnections}/${MAX_CONCURRENT})`);
    return res.status(503).json({ error: '服务器达到最大连接数' });
  }

  try {
    log(`\n📡 REQUEST: id=${videoId} p=${pMode} quality=${quality || 'default'}`);

    const info = await getVideoInfo(videoId);
    const isLiveFlag = isLive(info);

    if (pMode === 'dash') {
      if (isLiveFlag) {
        return res.status(400).json({
          error: 'Live stream not supported in DASH mode',
          tip: 'Use p=hls for live streams'
        });
      }
      log('DASH mode');
      const content = await generateDash(info, videoId, false, quality, 'dash');
      res.setHeader('Content-Type', 'application/dash+xml');
      res.send(content);
    } else if (pMode === 'vod') {
      await handleYtdlpStream(req, res, videoId, quality, 720);
    } else if (pMode === 'hls') {
      // HLS: 直接代理 m3u8 播放列表+分片，不走 yt-dlp 下载
      const hlsFormats = info.formats.filter(f =>
        f.vcodec !== 'none' && f.acodec !== 'none' &&
        (f.protocol === 'm3u8_native' || f.protocol === 'm3u8') && f.url
      ).sort((a, b) => (b.height || 0) - (a.height || 0));

      if (hlsFormats.length === 0) {
        log('⚠️ 无 HLS 合并流，降级 yt-dlp');
        await handleYtdlpStream(req, res, videoId, quality, isLiveFlag ? 720 : 360);
      } else {
        const targetH = parseInt(quality) || (isLiveFlag ? 720 : 360);
        const hls = hlsFormats.find(f => f.height <= targetH) || hlsFormats[hlsFormats.length - 1];
        const m3u8Url = encodeURIComponent(hls.url);
        log(`📡 HLS ${videoId} | ${hls.height}p → 代理 m3u8`);
        res.redirect(`/hls-playlist.m3u8?id=${videoId}&url=${m3u8Url}`);
      }
    } else {
      res.status(400).json({ error: 'Invalid p parameter. Use: dash/vod/hls' });
    }

  } catch (err) {
    logError(`错误: ${err.message}`);
    if (!res.headersSent) res.status(500).json({ error: err.message });
  }
});

function getYtdlpFormatSpec(quality, defaultQuality, pMode) {
  // 非数字画质如 'best', 'worst' 直接透传
  if (quality && isNaN(parseInt(quality))) {
    return quality;
  }

  const targetHeight = parseInt(quality) || parseInt(defaultQuality) || 360;

  // HLS 直播/点播：单流（音视频已合并），不需要 DASH 合流
  if (pMode === 'hls') {
    if (targetHeight >= 1080) return 'best[height<=1080]/best';
    if (targetHeight >= 720)  return 'best[height<=720]/best';
    return `best[height<=${targetHeight}]/best`;
  }

  // VOD: ≥720p DASH 分流 (bestvideo+bestaudio) → ffmpeg 合流
  // 排除 AV1（av01），很多 TV 盒子不支持硬件解码；无其他编码时降级到 AV1
  // <720p 预合并格式 (18=360p, H.264)
  if (targetHeight >= 1080) {
    return 'bestvideo[height<=1080][vcodec!=av01]+bestaudio/bestvideo[height<=1080]+bestaudio/bestvideo+bestaudio/best[height<=1080]/best';
  } else if (targetHeight >= 720) {
    return 'bestvideo[height<=720][vcodec!=av01]+bestaudio/bestvideo[height<=720]+bestaudio/bestvideo+bestaudio/best[height<=720]/best';
  } else if (targetHeight >= 480) {
    return 'bestvideo[height<=480][vcodec!=av01]+bestaudio/18/best[height<=480]/best';
  } else if (targetHeight >= 360) {
    return '18/best[height<=360]/best';
  } else {
    return `18/best[height<=${targetHeight}]/best`;
  }
}

async function handleYtdlpStream(req, res, videoId, quality, defaultQuality) {
  currentConnections++;
  const startTime = Date.now();
  const mode = req.query.p;
  const streamQuality = quality || defaultQuality;

  // 请求超时保护：防止僵尸连接
  const requestTimeout = setTimeout(() => {
    if (!res.writableEnded) {
      log(`⏰ 流超时 ${mode.toUpperCase()} ${videoId}`);
      res.status(408).end('Stream timeout');
    }
  }, STREAM_TIMEOUT);

  try {
    log(`🔴 ${mode.toUpperCase()} ${videoId} | 画质: ${streamQuality} | 连接数: ${currentConnections}`);

    const info = await getVideoInfo(videoId);

    // 方案 A: 找到预合并格式 + 直链 URL（排除 HLS 协议），通过 Node.js SOCKS5 直接代理
    const mergedWithUrl = info.formats.filter(f =>
      f.vcodec !== 'none' && f.acodec !== 'none' && f.url && f.protocol === 'https'
    ).sort((a, b) => (b.height || 0) - (a.height || 0));

    log(`📊 ${videoId} 预合并直链格式数: ${mergedWithUrl.length} | 总格式数: ${info.formats.length}`);

    const requestedQuality = quality || defaultQuality || 360;
    const targetH = parseInt(requestedQuality);
    const needStrictQuality = !isNaN(targetH) && targetH > 360;

    if (mergedWithUrl.length > 0) {
      let selected;
      if (quality === 'best' || !quality) {
        selected = mergedWithUrl[0];
      } else if (quality === 'worst') {
        selected = mergedWithUrl[mergedWithUrl.length - 1];
      } else {
        selected = mergedWithUrl.find(f => f.height <= targetH) || mergedWithUrl[mergedWithUrl.length - 1];
      }

      if (needStrictQuality && selected && selected.height < targetH && selected.height < 480) {
        log(`⚠️ ${videoId} 直链仅 ${selected.height}p < 请求 ${targetH}p，降级 yt-dlp DASH合流`);
      } else {
        log(`📥 ${mode.toUpperCase()} ${videoId} | 直链代理 ${selected.height}p | format_id: ${selected.format_id}`);

        const response = await apiClient({
          url: selected.url,
          method: 'get',
          responseType: 'stream',
          timeout: 120000,
          validateStatus: s => s >= 200 && s < 500,
          headers: {
            ...(req.headers.range ? { 'Range': req.headers.range } : {}),
          },
        });

        res.writeHead(response.status, {
          'Content-Type': response.headers['content-type'] || 'video/mp4',
          'Content-Length': response.headers['content-length'] || '',
          'Access-Control-Allow-Origin': '*',
          'Cache-Control': 'no-cache',
          'Connection': 'keep-alive',
          ...(response.headers['content-range'] ? { 'Content-Range': response.headers['content-range'] } : {}),
          ...(response.headers['accept-ranges'] ? { 'Accept-Ranges': response.headers['accept-ranges'] } : {}),
        });

        // 方案 A: 等待流完成后再进入 finally（确保连接计数正确）
        response.data.pipe(res);
        let bytesSent = 0;
        response.data.on('data', chunk => bytesSent += chunk.length);
        // 客户端断开时销毁 axios 流，避免继续拉取 YouTube CDN 数据
        res.on('close', () => response.data.destroy?.());
        await new Promise((resolve) => {
          response.data.on('end', resolve);
          res.on('close', resolve);
          response.data.on('error', resolve);
        });
        const duration = ((Date.now() - startTime) / 1000).toFixed(1);
        log(`✅ 完成 ${mode.toUpperCase()} ${videoId} | 时长: ${duration}s | 发送: ${(bytesSent / 1024 / 1024).toFixed(2)}MB`);
        return; // 方案 A 成功
      }
    }

    // 方案 B: 无直链可用 → 用 yt-dlp + 本地 HTTP 代理桥（返回的 Promise 在流完成时 resolve）
    log(`⚠️ ${videoId} 无直链，使用 yt-dlp + HTTP 代理桥`);
    await spawnYtdlpWithProxy(res, videoId, quality, defaultQuality, startTime, mode);

  } catch (err) {
    if (!res.headersSent) {
      log(`⚠️ 直链代理失败 (${err.message})，降级到 yt-dlp`);
      try {
        await spawnYtdlpWithProxy(res, videoId, quality, defaultQuality, startTime, mode);
      } catch (fallbackErr) {
        logError(`错误: ${fallbackErr.message}`);
        if (!res.headersSent) res.status(500).json({ error: fallbackErr.message });
      }
    } else {
      logError(`代理错误: ${err.message}`);
    }
  } finally {
    clearTimeout(requestTimeout);
    currentConnections--;
  }
}

// 备用方案：通过 yt-dlp 推流
// DASH 合流 → ffmpeg 下载到临时文件，边写边读（标准 MP4，兼容所有播放器）
// 单格式 → native 下载器直连 stdout
function spawnYtdlpWithProxy(res, videoId, quality, defaultQuality, startTime, mode) {
  const formatSpec = getYtdlpFormatSpec(quality, defaultQuality, mode);
  const isDashMerge = formatSpec.includes('+');

  const spawnEnv = { ...process.env };

  if (isDashMerge) {
    // ── DASH 合流：ffmpeg 写入临时文件，同时轮询读取推流 ──
    const tmpFile = path.join(os.tmpdir(), `ytdlp-${videoId}-${Date.now()}.mp4`);
    const args = [
      '-f', formatSpec,
      '-o', tmpFile,
      '--no-warnings', '--no-playlist', '--js-runtime', 'node',
      '--socket-timeout', '30',
      '--no-part',                     // 禁止 .part 后缀，直接写目标文件名
      '--merge-output-format', 'mp4',
      '--downloader', 'ffmpeg',
    ];
    if (USE_PROXY) {
      const localProxyUrl = getLocalHttpProxyUrl();
      // -flush_packets 1 让 ffmpeg 每帧都刷盘
      // -movflags +frag_keyframe+empty_moov+default_base_moof 输出 fMP4
      // fMP4 的 moov 在文件头，播放器收到开头就知编码参数，无需等文件下载完
      args.push('--downloader-args', `ffmpeg:-http_proxy ${localProxyUrl} -flush_packets 1 -movflags +frag_keyframe+empty_moov+default_base_moof -f mp4`);
      spawnEnv.HTTP_PROXY = localProxyUrl;
      spawnEnv.HTTPS_PROXY = localProxyUrl;
    } else {
      args.push('--downloader-args', 'ffmpeg:-flush_packets 1 -movflags +frag_keyframe+empty_moov+default_base_moof -f mp4');
    }
    args.push(`https://www.youtube.com/watch?v=${videoId}`);

    log(`执行 yt-dlp: ${args.join(' ')} [临时文件]`);

    const ytdlp = spawn(YTDLP_PATH, args, { env: spawnEnv, windowsHide: true });

    return new Promise((resolve) => {
      let bytesSent = 0;
      let stopped = false;
      let safetyTimeout = null;
      let lastReadSize = 0;

      // 立即发响应头
      res.writeHead(200, {
        'Content-Type': 'video/mp4',
        'Access-Control-Allow-Origin': '*',
        'Cache-Control': 'no-cache',
        'Connection': 'keep-alive',
        'Transfer-Encoding': 'chunked',
      });

      const cleanup = (reason) => {
        if (stopped || ytdlp.killed) return;
        stopped = true;
        clearTimeout(safetyTimeout);
        clearInterval(pollTimer);
        const duration = ((Date.now() - startTime) / 1000).toFixed(1);
        const reasonStr = reason ? ` | 原因: ${reason}` : '';
        log(`🔴 退出 ${mode.toUpperCase()} ${videoId} | 时长: ${duration}s | 发送: ${(bytesSent / 1024 / 1024).toFixed(2)}MB${reasonStr}`);
        ytdlp.kill('SIGKILL');
        // Windows 下同步杀进程树（execSync 会等待执行完成）
        // yt-dlp 可能已死，但 ffmpeg 子进程可能还活着
        try { execSync(`taskkill /pid ${ytdlp.pid} /f /t`, { stdio: 'ignore' }); } catch (e) { }
        try { execSync('taskkill /im ffmpeg.exe /f', { stdio: 'ignore' }); } catch (e) { }
        if (!res.writableEnded) { try { res.end(); } catch (e) { } }
        if (tmpFile) { try { fs.unlink(tmpFile, () => {}); } catch (e) { } }
        resolve();
      };

      safetyTimeout = setTimeout(() => {
        if (!stopped && !ytdlp.killed) {
          log(`⚠️ 安全超时，强制终止 ${mode.toUpperCase()} ${videoId}`);
          cleanup('安全超时');
        }
      }, 30 * 60 * 1000);

      ytdlp.stderr.on('data', data => {
        const msg = data.toString().trim();
        if (msg) log(`yt-dlp: ${msg}`);
      });

      // 轮询临时文件，有新数据就推给客户端
      const pollTimer = setInterval(() => {
        if (stopped) return;
        try {
          if (!fs.existsSync(tmpFile)) return;
          const stat = fs.statSync(tmpFile);
          if (stat.size > lastReadSize) {
            const stream = fs.createReadStream(tmpFile, { start: lastReadSize, end: stat.size - 1 });
            stream.on('data', chunk => {
              bytesSent += chunk.length;
              if (!res.writableEnded) res.write(chunk);
            });
            lastReadSize = stat.size;
          }
        } catch (e) { /* 文件被占用时跳过 */ }
      }, 500);

      ytdlp.on('exit', () => {
        // 最后一次读出残留数据
        setTimeout(() => {
          try {
            if (fs.existsSync(tmpFile)) {
              const stat = fs.statSync(tmpFile);
              if (stat.size > lastReadSize) {
                const stream = fs.createReadStream(tmpFile, { start: lastReadSize });
                stream.on('data', chunk => {
                  bytesSent += chunk.length;
                  if (!res.writableEnded) res.write(chunk);
                });
                stream.on('end', () => cleanup('下载完成'));
                return;
              }
            }
          } catch (e) { }
          cleanup('下载完成');
        }, 1000);
      });

      ytdlp.on('error', err => {
        logError(`yt-dlp error: ${err.message}`);
        cleanup(`错误: ${err.message}`);
      });

      res.on('close', () => {
        if (!res.writableFinished && !stopped && !ytdlp.killed) {
          cleanup('客户端断开');
        }
      });
    });
  }

  // ── 单格式流：native 下载器 → stdout → pipe ──
  const args = [
    '-f', formatSpec,
    '-o', '-',
    '--no-warnings', '--no-playlist', '--js-runtime', 'node',
    '--socket-timeout', '30',
    '--merge-output-format', 'mp4',
  ];
  if (mode === 'hls') args.push('--downloader', 'native');
  if (USE_PROXY) args.push('--proxy', SOCKS5_PROXY);
  args.push(`https://www.youtube.com/watch?v=${videoId}`);

  log(`执行 yt-dlp: ${args.join(' ')}`);

  const ytdlp = spawn(YTDLP_PATH, args, { env: spawnEnv, windowsHide: true });

  return new Promise((resolve) => {
    let bytesSent = 0;
    let stopped = false;
    let safetyTimeout = null;

    const cleanup = (reason) => {
      if (stopped || ytdlp.killed) return;
      stopped = true;
      clearTimeout(safetyTimeout);
      const duration = ((Date.now() - startTime) / 1000).toFixed(1);
      const reasonStr = reason ? ` | 原因: ${reason}` : '';
      log(`🔴 退出 ${mode.toUpperCase()} ${videoId} | 时长: ${duration}s | 发送: ${(bytesSent / 1024 / 1024).toFixed(2)}MB${reasonStr}`);
      ytdlp.kill('SIGKILL');
      try { execSync(`taskkill /pid ${ytdlp.pid} /f /t`, { stdio: 'ignore' }); } catch (e) { }
      try { execSync('taskkill /im ffmpeg.exe /f', { stdio: 'ignore' }); } catch (e) { }
      if (!res.writableEnded) { try { res.end(); } catch (e) { } }
      resolve();
    };

    safetyTimeout = setTimeout(() => {
      if (!stopped && !ytdlp.killed) {
        log(`⚠️ 安全超时，强制终止 ${mode.toUpperCase()} ${videoId}`);
        cleanup('安全超时');
      }
    }, 30 * 60 * 1000);

    res.writeHead(200, {
      'Content-Type': 'video/mp4',
      'Access-Control-Allow-Origin': '*',
      'Cache-Control': 'no-cache',
      'Connection': 'keep-alive',
      'Transfer-Encoding': 'chunked',
    });

    ytdlp.stderr.on('data', data => {
      const msg = data.toString().trim();
      if (msg) log(`yt-dlp: ${msg}`);
    });

    ytdlp.stdout.on('data', chunk => {
      bytesSent += chunk.length;
      if (!res.writableEnded) res.write(chunk);
    });

    ytdlp.stdout.on('end', () => {
      if (!res.writableEnded) { try { res.end(); } catch (e) { } }
      cleanup('下载完成');
    });

    ytdlp.stdout.on('error', err => cleanup(`stdout 错误: ${err.message}`));

    res.on('close', () => {
      if (!res.writableFinished && !stopped && !ytdlp.killed) {
        cleanup('客户端断开');
      }
    });

    ytdlp.on('error', err => {
      logError(`yt-dlp error: ${err.message}`);
      cleanup(`错误: ${err.message}`);
    });
  });
}

app.get('/proxy/:videoId/:formatId', async (req, res) => {
  const { videoId, formatId } = req.params;

  try {
    const info = await getVideoInfo(videoId);
    const format = info.formats.find(f => f.format_id === formatId);
    if (!format?.url) return res.status(404).send('Format not found');

    const response = await apiClient({
      url: format.url,
      method: 'get',
      headers: {
        ...(req.headers.range ? { 'Range': req.headers.range } : {})
      },
      responseType: 'stream',
      timeout: 60000,
      validateStatus: s => s >= 200 && s < 500
    });

    ['content-type', 'content-length', 'content-range', 'accept-ranges'].forEach(k => {
      if (response.headers[k]) res.setHeader(k, response.headers[k]);
    });

    res.status(response.status || (req.headers.range ? 206 : 200));
    response.data.pipe(res);

    res.on('close', () => response.data.destroy?.());

  } catch (err) {
    logError(`代理错误: ${err.message}`);
    if (!res.headersSent) res.status(502).send(err.message);
  }
});

// ── HLS 直播代理：播放列表 + 分片 ──
app.get('/hls-playlist.m3u8', async (req, res) => {
  const { url } = req.query;
  if (!url) return res.status(400).send('Missing url');

  try {
    const response = await apiClient({ url, responseType: 'text', timeout: 30000 });

    const baseUrl = url.replace(/\/index\.m3u8.*$/, '');

    // 重写分片 URL：googlevideo.com 直链 → /hls-segment 代理
    const rewritten = response.data
      .split('\n')
      .map(line => {
        if (line.startsWith('#') || !line.trim()) return line;
        const segUrl = line.startsWith('http') ? line : `${baseUrl}/${line}`;
        return `/hls-segment?url=${encodeURIComponent(segUrl)}`;
      })
      .join('\n');

    res.setHeader('Content-Type', 'application/vnd.apple.mpegurl');
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Cache-Control', 'max-age=2');
    res.send(rewritten);
  } catch (err) {
    logError(`HLS playlist 错误: ${err.message}`);
    if (!res.headersSent) res.status(502).send(err.message);
  }
});

app.get('/hls-segment', async (req, res) => {
  const { url } = req.query;
  if (!url) return res.status(400).send('Missing url');

  try {
    const response = await apiClient({ url, responseType: 'stream', timeout: 30000 });

    res.setHeader('Content-Type', response.headers['content-type'] || 'video/MP2T');
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Cache-Control', 'max-age=2');
    response.data.pipe(res);
    res.on('close', () => response.data.destroy?.());
  } catch (err) {
    logError(`HLS segment 错误: ${err.message}`);
    if (!res.headersSent) res.status(502).send(err.message);
  }
});

app.get('/health', (req, res) => {
  res.json({
    status: 'ok',
    port: PORT,
    max_concurrent: MAX_CONCURRENT,
    current_connections: currentConnections,
    proxy: USE_PROXY ? SOCKS5_PROXY : 'disabled',
    cache_size: videoCache.size,
    yt_dlp: fs.existsSync(YTDLP_PATH) ? '✅' : '❌'
  });
});

app.get('/clear-cache', (req, res) => {
  videoCache.clear();
  res.json({ ok: true, message: 'Cache cleared' });
});

// ⚡ 预启动 HTTP→SOCKS5 代理桥（避免后续 lazy init 竞态导致端口为 0）
initProxyBridge().then(() => {
app.listen(PORT, '::', () => {
  console.log(`\n========================================`);
  console.log(`📺 YouTube 代理服务器 (Port ${PORT})`);
  console.log(`========================================`);
  console.log(`✅ yt-dlp: ${YTDLP_PATH}`);
  console.log(`✅ 无需 cookies`);
  console.log(``);
  console.log(`🎯 使用方式：`);
  console.log(``);
  console.log(`📱 DASH 点播（猫影视，多画质）：`);
  console.log(`   http://IP:${PORT}/play?id=VIDEO_ID&p=dash`);
  console.log(`   http://IP:${PORT}/play?id=VIDEO_ID&quality=1080&p=dash`);
  console.log(``);
  console.log(`💾 点播流（yt-dlp，默认360p）：`);
  console.log(`   http://IP:${PORT}/play?id=VIDEO_ID&p=vod`);
  console.log(`   http://IP:${PORT}/play?id=VIDEO_ID&quality=720&p=vod`);
  console.log(``);
  console.log(`🔴 直播流（yt-dlp，默认720p）：`);
  console.log(`   http://IP:${PORT}/play?id=LIVE_ID&p=hls`);
  console.log(`   http://IP:${PORT}/play?id=LIVE_ID&quality=1080&p=hls`);
  console.log(``);
  console.log(`📺 频道解析：`);
  console.log(`   http://IP:${PORT}/channel?handle=@频道名`);
  console.log(``);
  console.log(`🔧 调试：`);
  console.log(`   /health      - 诊断`);
  console.log(`   /clear-cache - 清除缓存`);
  console.log(``);
  console.log(`💡 最大并发: ${MAX_CONCURRENT} (仅 vod/hls 模式)`);
  console.log(`========================================\n`);
});
}).catch(err => {
  console.error('❌ 代理桥启动失败:', err.message);
  process.exit(1);
});