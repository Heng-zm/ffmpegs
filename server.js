import express from "express";
import rateLimit from "express-rate-limit";
import { createHash, timingSafeEqual, randomBytes } from "node:crypto";
import { MsEdgeTTS, OUTPUT_FORMAT } from "msedge-tts";

// ---------- Config (override via environment variables) ----------
const VERSION = "2.0.0";
const PORT = Number(process.env.PORT) || 3000;
const API_KEY = (process.env.API_KEY || "").trim();           // required: fail closed when empty
const MAX_TEXT = Number(process.env.MAX_TEXT) || 0;           // characters per request, 0 = unlimited
const JSON_LIMIT = process.env.JSON_LIMIT || "5mb";           // max request body size
const RATE_LIMIT = process.env.RATE_LIMIT === undefined ? 30 : Number(process.env.RATE_LIMIT); // requests/min/IP, 0 = off
const MAX_TIMEOUT_MS = Number(process.env.MAX_TIMEOUT_MS) || 600_000; // hard ceiling for one request (10 min)
const CACHE_MAX_BYTES = 2 * 1024 * 1024;                      // clips larger than this are not cached
const CACHE_TOTAL_BYTES = (Number(process.env.CACHE_MB) || 48) * 1024 * 1024; // memory ceiling for the cache
const MAX_CONCURRENT = Number(process.env.MAX_CONCURRENT) || 4;
const MAX_QUEUE = Number(process.env.MAX_QUEUE) || 20;        // requests allowed to wait for a slot
const QUEUE_WAIT_MS = Number(process.env.QUEUE_WAIT_MS) || 30_000; // longest wait in line
const TIMEOUT_MS = Number(process.env.TIMEOUT_MS) || 60_000;  // base timeout; grows with the number of chunks
const CACHE_MAX = Number(process.env.CACHE_MAX) || 200;       // cached clips
const MIN_CHUNK = 10;                                         // never split below this many characters
const CHUNK_MAX = Math.max(MIN_CHUNK, Number(process.env.CHUNK_MAX) || 35); // max characters per Edge request
const CHUNK_PARALLEL = Math.max(1, Number(process.env.CHUNK_PARALLEL) || 1); // 1 = gentlest on Edge
const POOL_IDLE_MS = 20_000;                                  // how long an idle Edge socket is kept warm
const DEBUG = process.env.DEBUG_TTS === "1";                  // verbose msedge-tts protocol logging
const DEFAULT_VOICE = process.env.DEFAULT_VOICE || "km-KH-SreymomNeural";
const VOICE_RE = /^[a-z]{2,3}-[A-Z]{2}-\w+Neural$/;

// Edge read-aloud only offers Opus inside a WebM container and rejects Ogg
// output. We take its WebM Opus stream and remux it to Ogg Opus in pure JS
// below (no ffmpeg, no re-encoding), which is faster and cheaper on Render.
const SOURCE_FORMAT = OUTPUT_FORMAT.WEBM_24KHZ_16BIT_MONO_OPUS || "webm-24khz-16bit-mono-opus";

// ---------- Helpers ----------
const sha = (s) => createHash("sha256").update(s).digest();
const safeEqual = (a, b) => timingSafeEqual(sha(a), sha(b));
// Fail closed: an unset API_KEY must never mean "open to the world".
const authorized = (req) => Boolean(API_KEY) && safeEqual(String(req.get("x-api-key") || req.get("x-tts-secret") || ""), API_KEY);
const len = (s) => [...s].length; // length in code points (Khmer-safe, no split surrogates)
const speakable = (t) => /[\p{L}\p{N}\p{M}]/u.test(t);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// "1.25x" -> "+25%", "0.75x" -> "-25%", clamped to 0.5x–2x
function parseRate(speed) {
  const n = Math.min(2, Math.max(0.5, parseFloat(speed) || 1));
  const pct = Math.round((n - 1) * 100);
  return `${pct >= 0 ? "+" : ""}${pct}%`;
}

// msedge-tts pastes the text straight into SSML/XML without escaping it.
function toSsmlText(text) {
  return text
    .replace(/[\u0000-\u0008\u000B\u000C\u000E-\u001F\uFFFE\uFFFF]/g, "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&apos;");
}

// Edge's server closes the socket on longer inputs for some voices (reported for Thai and
// seen here with Khmer): short requests pass, longer ones fail. So we send short chunks.
let wordSegmenter = null;
try { wordSegmenter = new Intl.Segmenter("km", { granularity: "word" }); } catch {}
const words = (str) => (wordSegmenter ? [...wordSegmenter.segment(str)].map((s) => s.segment) : [...str]);

function cutByLength(str, max) {
  // Prefer word boundaries (Khmer has few spaces); fall back to a plain code-point cut.
  const out = [];
  let cur = "";
  for (const u of words(str)) {
    if (cur && len(cur) + len(u) > max) { out.push(cur); cur = ""; }
    cur += u;
    while (len(cur) > max) { const cp = [...cur]; out.push(cp.slice(0, max).join("")); cur = cp.slice(max).join(""); }
  }
  if (cur) out.push(cur);
  return out;
}

function splitText(text, max = CHUNK_MAX) {
  // Latin punctuation needs a following space, so "3.5" stays whole
  const sentences = text.replace(/\r/g, "")
    .split(/(?<=[។៕\n])\s*|(?<=[.!?])\s+/u)
    .map((s) => s.trim())
    .filter(Boolean);

  const pieces = [];
  for (const s of sentences) {
    if (len(s) <= max) { pieces.push(s); continue; }
    // too long: break on spaces first (so "1,000" stays whole), then by words/length
    let cur = "";
    for (const part of s.split(/(?<=៖)\s*|\s+/u).filter(Boolean)) {
      if (len(part) > max) {
        if (cur) { pieces.push(cur); cur = ""; }
        pieces.push(...cutByLength(part, max));
      } else if (cur && len(cur) + 1 + len(part) > max) {
        pieces.push(cur); cur = part;
      } else {
        cur = cur ? `${cur} ${part}` : part;
      }
    }
    if (cur) pieces.push(cur);
  }

  // merge neighbouring short pieces back together up to `max`
  const merged = [];
  for (const p of pieces) {
    const last = merged[merged.length - 1];
    if (last !== undefined && len(last) + 1 + len(p) <= max) merged[merged.length - 1] = `${last} ${p}`;
    else merged.push(p);
  }
  // drop chunks with nothing speakable (only punctuation/symbols)
  return merged.filter(speakable);
}

// Tiny LRU cache, bounded by entry count and total bytes
const cache = new Map();
let cacheBytes = 0;
function cacheGet(key) {
  const hit = cache.get(key);
  if (hit) { cache.delete(key); cache.set(key, hit); }
  return hit;
}
function cacheSet(key, buf) {
  if (buf.length > CACHE_MAX_BYTES) return;
  cacheBytes += buf.length - (cache.get(key)?.length ?? 0);
  cache.set(key, buf);
  while (cache.size > CACHE_MAX || cacheBytes > CACHE_TOTAL_BYTES) {
    const [oldKey, old] = cache.entries().next().value;
    cache.delete(oldKey);
    cacheBytes -= old.length;
  }
}

async function mapLimit(items, limit, fn, signal) {
  let next = 0, failed = false;
  const worker = async (w) => {
    while (!failed && !signal.aborted && next < items.length) {
      const i = next++;
      try { await fn(items[i], i, w); } catch (e) { failed = true; throw e; }
    }
  };
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, (_, w) => worker(w)));
  if (signal.aborted) throw signal.reason;
}

// Collect an Edge audio stream into one buffer (and always detach the abort listener)
function collect(stream, signal) {
  return new Promise((resolve, reject) => {
    if (signal.aborted) return reject(signal.reason);
    const chunks = [];
    const finish = (fn, value) => { signal.removeEventListener("abort", onAbort); fn(value); };
    const onAbort = () => finish(reject, signal.reason);
    signal.addEventListener("abort", onAbort, { once: true });
    stream.on("data", (c) => chunks.push(c));
    stream.on("error", (e) => finish(reject, e));
    stream.on("end", () => {
      const buf = Buffer.concat(chunks);
      buf.length ? finish(resolve, buf) : finish(reject, new Error("No audio data received"));
    });
  });
}

// WebM (Opus) -> Ogg Opus remuxer.
//
// Microsoft Edge read-aloud only offers Opus inside a WebM container
// ("webm-24khz-16bit-mono-opus") and rejects Ogg output. Telegram voice notes
// need Ogg Opus, so extract the Opus packets from each Edge WebM stream and
// write a single Ogg Opus stream. The audio is not re-encoded.
const EBML_TOP_LEVEL_IDS = new Set([0x18538067, 0x1654ae6b, 0x1549a966, 0x1f43b675, 0x1254c367, 0x1c53bb6b, 0x114d9b74]);

function readEbmlVint(bytes, state, keepMarker) {
  const pos = state.pos;
  if (pos >= state.end) return null;
  const first = bytes[pos];
  let mask = 0x80;
  let length = 1;
  while (length <= 8 && (first & mask) === 0) {
    mask >>= 1;
    length += 1;
  }
  if (length > 8 || pos + length > state.end) return null;
  let value = keepMarker ? first : first & mask - 1;
  let allOnes = (keepMarker ? first : first & mask - 1) === mask - 1;
  for (let i = 1; i < length; i += 1) {
    const byte = bytes[pos + i];
    value = value * 256 + byte;
    if (byte !== 0xff) allOnes = false;
  }
  state.pos = pos + length;
  return { value, length, unknown: !keepMarker && allOnes };
}

function readEbmlElement(bytes, state, end) {
  const headerStart = state.pos;
  const id = readEbmlVint(bytes, state, true);
  if (!id) return null;
  const size = readEbmlVint(bytes, state, false);
  if (!size) return null;
  const dataStart = state.pos;
  const dataEnd = size.unknown ? end : Math.min(end, dataStart + size.value);
  if (dataEnd < dataStart) return null;
  return { id: id.value, headerStart, dataStart, dataEnd };
}

function readEbmlUint(bytes, start, end) {
  let value = 0;
  for (let i = start; i < end; i += 1) value = value * 256 + bytes[i];
  return value;
}

function readEbmlFloat(bytes, start, end) {
  if (end - start === 4) return new DataView(bytes.buffer, bytes.byteOffset + start, 4).getFloat32(0, false);
  if (end - start === 8) return new DataView(bytes.buffer, bytes.byteOffset + start, 8).getFloat64(0, false);
  return 0;
}

function readAscii(bytes, start, end) {
  let out = "";
  for (let i = start; i < end; i += 1) out += String.fromCharCode(bytes[i]);
  return out;
}

function opusPacketSamples(packet) {
  if (!packet || packet.length === 0) return 0;
  const toc = packet[0];
  const config = toc >> 3;
  let frameMs;
  if (config < 12) frameMs = [10, 20, 40, 60][config & 3];
  else if (config < 16) frameMs = [10, 20][config & 1];
  else frameMs = [2.5, 5, 10, 20][config & 3];
  const code = toc & 3;
  let frames = 1;
  if (code === 1 || code === 2) frames = 2;
  else if (code === 3 && packet.length > 1) frames = packet[1] & 0x3f;
  return Math.round(frameMs * 48 * frames);
}

function parseWebmOpus(bytes) {
  const trackNumbers = [];
  const packets = [];
  let opusHead = null;
  let channels = 1;
  let sampleRate = 48000;

  function parseTrackEntry(el) {
    const state = { pos: el.dataStart, end: el.dataEnd };
    let number = 0;
    let type = 0;
    let codecId = "";
    let codecPrivate = null;
    let ch = 0;
    let rate = 0;
    while (state.pos < state.end) {
      const child = readEbmlElement(bytes, state, state.end);
      if (!child) break;
      if (child.id === 0xd7) number = readEbmlUint(bytes, child.dataStart, child.dataEnd);
      else if (child.id === 0x83) type = readEbmlUint(bytes, child.dataStart, child.dataEnd);
      else if (child.id === 0x86) codecId = readAscii(bytes, child.dataStart, child.dataEnd).replace(/\0+$/, "");
      else if (child.id === 0x63a2) codecPrivate = bytes.slice(child.dataStart, child.dataEnd);
      else if (child.id === 0xe1) {
        const sub = { pos: child.dataStart, end: child.dataEnd };
        while (sub.pos < sub.end) {
          const audioEl = readEbmlElement(bytes, sub, sub.end);
          if (!audioEl) break;
          if (audioEl.id === 0x9f) ch = readEbmlUint(bytes, audioEl.dataStart, audioEl.dataEnd);
          else if (audioEl.id === 0xb5) rate = Math.round(readEbmlFloat(bytes, audioEl.dataStart, audioEl.dataEnd));
          sub.pos = audioEl.dataEnd;
        }
      }
      state.pos = child.dataEnd;
      if (child.dataEnd <= child.headerStart) break;
    }
    if (type === 2 && /^A_OPUS/.test(codecId)) {
      trackNumbers.push(number);
      if (!opusHead && codecPrivate) opusHead = codecPrivate;
      if (ch) channels = ch;
      if (rate) sampleRate = rate;
    }
  }

  function parseBlock(el) {
    const state = { pos: el.dataStart, end: el.dataEnd };
    const trackNumber = readEbmlVint(bytes, state, false);
    if (!trackNumber || state.pos + 3 > state.end) return;
    state.pos += 2;
    const flags = bytes[state.pos];
    state.pos += 1;
    if (!trackNumbers.includes(trackNumber.value)) return;
    const lacing = flags >> 1 & 3;
    if (lacing === 0) {
      packets.push(bytes.slice(state.pos, state.end));
      return;
    }
    const frameCount = bytes[state.pos] + 1;
    state.pos += 1;
    if (frameCount <= 0) return;
    if (lacing === 2) {
      const total = state.end - state.pos;
      const size = Math.floor(total / frameCount);
      for (let i = 0; i < frameCount; i += 1) {
        packets.push(bytes.slice(state.pos + i * size, state.pos + (i + 1) * size));
      }
      return;
    }
    const sizes = [];
    if (lacing === 1) {
      for (let i = 0; i < frameCount - 1; i += 1) {
        let size = 0;
        while (state.pos < state.end) {
          const byte = bytes[state.pos];
          state.pos += 1;
          size += byte;
          if (byte !== 255) break;
        }
        sizes.push(size);
      }
    } else {
      let size = 0;
      for (let i = 0; i < frameCount - 1; i += 1) {
        const vint = readEbmlVint(bytes, state, false);
        if (!vint) return;
        if (i === 0) size = vint.value;
        else size += vint.value - (Math.pow(2, 7 * vint.length - 1) - 1);
        sizes.push(size);
      }
    }
    let offset = state.pos;
    for (const size of sizes) {
      packets.push(bytes.slice(offset, offset + size));
      offset += size;
    }
    if (offset <= state.end) packets.push(bytes.slice(offset, state.end));
  }

  function parseBlockGroup(el) {
    const state = { pos: el.dataStart, end: el.dataEnd };
    while (state.pos < state.end) {
      const child = readEbmlElement(bytes, state, state.end);
      if (!child) break;
      if (child.id === 0xa1) parseBlock(child);
      state.pos = child.dataEnd;
      if (child.dataEnd <= child.headerStart) break;
    }
  }

  function parseCluster(el) {
    const state = { pos: el.dataStart, end: el.dataEnd };
    while (state.pos < state.end) {
      const child = readEbmlElement(bytes, state, state.end);
      if (!child) break;
      if (EBML_TOP_LEVEL_IDS.has(child.id)) {
        // An unknown-size Cluster ends where the next top-level element begins.
        return child.headerStart;
      }
      if (child.id === 0xa3) parseBlock(child);
      else if (child.id === 0xa0) parseBlockGroup(child);
      state.pos = child.dataEnd;
      if (child.dataEnd <= child.headerStart) break;
    }
    return state.pos;
  }

  const top = { pos: 0, end: bytes.length };
  let segment = null;
  while (top.pos < top.end) {
    const el = readEbmlElement(bytes, top, top.end);
    if (!el) break;
    if (el.id === 0x18538067) {
      segment = el;
      break;
    }
    top.pos = el.dataEnd;
    if (el.dataEnd <= el.headerStart) break;
  }
  if (!segment) return null;

  let pos = segment.dataStart;
  while (pos < segment.dataEnd) {
    const child = readEbmlElement(bytes, { pos, end: segment.dataEnd }, segment.dataEnd);
    if (!child) break;
    if (child.id === 0x1654ae6b) {
      const tracksState = { pos: child.dataStart, end: child.dataEnd };
      while (tracksState.pos < tracksState.end) {
        const entry = readEbmlElement(bytes, tracksState, tracksState.end);
        if (!entry) break;
        if (entry.id === 0xae) parseTrackEntry(entry);
        tracksState.pos = entry.dataEnd;
        if (entry.dataEnd <= entry.headerStart) break;
      }
      pos = child.dataEnd;
    } else if (child.id === 0x1f43b675) {
      const next = parseCluster(child);
      if (next <= pos) break;
      pos = next;
    } else {
      pos = child.dataEnd;
    }
    if (child.dataEnd <= child.headerStart && child.id !== 0x1f43b675) break;
  }

  return { packets, opusHead, channels, sampleRate };
}

const OGG_CRC_TABLE = (() => {
  const table = new Uint32Array(256);
  for (let i = 0; i < 256; i += 1) {
    let value = (i << 24) >>> 0;
    for (let j = 0; j < 8; j += 1) {
      value = value & 0x80000000 ? ((value << 1) ^ 0x04c11db7) >>> 0 : value << 1 >>> 0;
    }
    table[i] = value >>> 0;
  }
  return table;
})();

function oggCrc32(bytes) {
  let crc = 0;
  for (let i = 0; i < bytes.length; i += 1) {
    crc = (crc << 8 ^ OGG_CRC_TABLE[(crc >>> 24 & 0xff) ^ bytes[i]]) >>> 0;
  }
  return crc >>> 0;
}

function buildDefaultOpusHead(channels, sampleRate) {
  const head = new Uint8Array(19);
  head.set([0x4f, 0x70, 0x75, 0x73, 0x48, 0x65, 0x61, 0x64], 0);
  head[8] = 1;
  head[9] = channels || 1;
  const view = new DataView(head.buffer);
  view.setUint16(10, 312, true);
  view.setUint32(12, sampleRate || 48000, true);
  return head;
}

// Incremental muxer: each Edge chunk is a standalone WebM stream, so packets
// are extracted per chunk and appended to one continuous Ogg Opus stream.
// `emit` (optional) receives each Ogg page as soon as it is ready for streaming.
function createOggOpusMuxer(emit) {
  const serial = randomBytes(4).readUInt32LE(0) >>> 0;
  let sequence = 0;
  let granule = 0;
  let started = false;
  let packetCount = 0;
  const pages = [];
  let pendingSegments = [];
  let pendingData = [];
  let pendingDataLength = 0;
  let pendingPackets = 0;

  function emitPage(headerType, pageGranule, segments, dataLength, dataParts) {
    const page = Buffer.alloc(27 + segments.length + dataLength); // zeroed: byte 4 is version 0
    page.set([0x4f, 0x67, 0x67, 0x53], 0);
    page[5] = headerType;
    page.writeUInt32LE(pageGranule >>> 0, 6);
    page.writeUInt32LE(Math.floor(pageGranule / 4294967296) >>> 0, 10);
    page.writeUInt32LE(serial, 14);
    page.writeUInt32LE(sequence, 18);
    sequence += 1;
    page[26] = segments.length;
    for (let i = 0; i < segments.length; i += 1) page[27 + i] = segments[i];
    let offset = 27 + segments.length;
    for (const part of dataParts) {
      Buffer.from(part.buffer, part.byteOffset, part.byteLength).copy(page, offset);
      offset += part.byteLength;
    }
    page.writeUInt32LE(oggCrc32(page), 22);
    pages.push(page);
    if (emit) emit(page);
  }

  function emitSinglePacketPage(headerType, packet, pageGranule) {
    const segments = [];
    let remaining = packet.length;
    while (remaining >= 255) {
      segments.push(255);
      remaining -= 255;
    }
    segments.push(remaining);
    emitPage(headerType, pageGranule, segments, packet.length, [packet]);
  }

  function flush(headerType) {
    if (pendingPackets === 0) return;
    emitPage(headerType, granule, pendingSegments, pendingDataLength, pendingData);
    pendingSegments = [];
    pendingData = [];
    pendingDataLength = 0;
    pendingPackets = 0;
  }

  function appendPacket(packet) {
    if (!packet || packet.length === 0) return;
    const segments = [];
    let remaining = packet.length;
    while (remaining >= 255) {
      segments.push(255);
      remaining -= 255;
    }
    segments.push(remaining);
    if (pendingPackets > 0 && (pendingSegments.length + segments.length > 255 || pendingPackets >= 50)) {
      flush(0);
    }
    for (const segment of segments) pendingSegments.push(segment);
    pendingData.push(packet);
    pendingDataLength += packet.length;
    granule += opusPacketSamples(packet);
    pendingPackets += 1;
    packetCount += 1;
  }

  function start(opusHead) {
    if (started) return;
    started = true;
    if (!opusHead || opusHead.length < 19 || readAscii(opusHead, 0, 8) !== "OpusHead") {
      opusHead = buildDefaultOpusHead(1, 48000);
    }
    emitSinglePacketPage(2, opusHead, 0);
    const vendor = new TextEncoder().encode("voicekhaibot-edge-tts");
    const tags = new Uint8Array(12 + vendor.length + 4);
    tags.set([0x4f, 0x70, 0x75, 0x73, 0x54, 0x61, 0x67, 0x73], 0);
    const tagsView = new DataView(tags.buffer);
    tagsView.setUint32(8, vendor.length, true);
    tags.set(vendor, 12);
    tagsView.setUint32(12 + vendor.length, 0, true);
    emitSinglePacketPage(0, tags, 0);
  }

  return {
    write(chunk) {
      const parsed = parseWebmOpus(chunk);
      if (!parsed || parsed.packets.length === 0) return;
      if (!started) start(parsed.opusHead || buildDefaultOpusHead(parsed.channels, parsed.sampleRate));
      for (const packet of parsed.packets) appendPacket(packet);
    },
    finish() {
      if (!started || packetCount === 0) throw new Error("No Opus audio packets received");
      flush(4);
      return Buffer.concat(pages);
    },
  };
}

// One WebSocket to Edge, reused across chunks and requests (fewer handshakes = fewer
// connections for Microsoft to throttle). After any failure the socket is discarded.
class EdgeSession {
  constructor(voice) { this.voice = voice; this.tts = null; }
  async speak(text, rate, signal) {
    try {
      signal.throwIfAborted();
      if (!this.tts) {
        this.tts = new MsEdgeTTS({ enableLogger: DEBUG, synthesisTimeoutMs: 20_000 });
        await this.tts.setMetadata(this.voice, SOURCE_FORMAT);
      }
      const { audioStream } = this.tts.toStream(toSsmlText(text), { rate });
      return await collect(audioStream, signal);
    } catch (err) {
      this.close();
      throw err;
    }
  }
  close() {
    try { this.tts?.close(); } catch {}
    this.tts = null;
  }
}

// Warm sessions shared between requests: skips the handshake on back-to-back calls
const pool = new Map(); // voice -> [{ session, timer }]
function acquire(voice) {
  const entry = pool.get(voice)?.pop();
  if (!entry) return new EdgeSession(voice);
  clearTimeout(entry.timer);
  return entry.session;
}
function release(session) {
  if (!session.tts) return; // failed or never connected
  const list = pool.get(session.voice) ?? [];
  if (list.length >= MAX_CONCURRENT) return session.close();
  const entry = { session };
  entry.timer = setTimeout(() => {
    const i = list.indexOf(entry);
    if (i >= 0) list.splice(i, 1);
    session.close();
  }, POOL_IDLE_MS);
  entry.timer.unref();
  list.push(entry);
  pool.set(session.voice, list);
}

// Split a string near its middle, on a word boundary when possible
function halve(text) {
  const units = words(text);
  const half = len(text) / 2;
  let acc = "", i = 0;
  for (; i < units.length; i++) {
    if (acc && len(acc) + len(units[i]) > half) break;
    acc += units[i];
  }
  const a = acc.trim(), b = units.slice(i).join("").trim();
  return a && b && speakable(a) && speakable(b) ? [a, b] : null;
}

// Edge sometimes closes the socket mid-request. Retry the same text once on a fresh socket after a
// short pause; only if that also fails, split it in half (at most two levels deep). Splitting
// immediately would multiply connections and make throttling worse.
async function speakChunk(session, text, rate, signal, depth = 0) {
  let lastErr;
  for (let attempt = 1; attempt <= 2; attempt++) {
    try {
      return await session.speak(text, rate, signal);
    } catch (err) {
      lastErr = err;
      if (signal.aborted) throw err;
      console.warn(`Chunk failed (attempt ${attempt}) len=${len(text)} text=${JSON.stringify(text.slice(0, 40))}`);
      if (attempt < 2) await sleep(700);
    }
  }
  const parts = depth < 2 && len(text) > MIN_CHUNK ? halve(text) : null;
  if (!parts) throw lastErr;
  console.warn(`Splitting chunk len=${len(text)} into ${len(parts[0])}+${len(parts[1])}`);
  const bufs = [];
  for (const part of parts) bufs.push(await speakChunk(session, part, rate, signal, depth + 1));
  return Buffer.concat(bufs);
}

async function synthesize(chunks, voice, rate, signal, onData) {
  if (!chunks.length) throw Object.assign(new Error("Nothing speakable in text"), { status: 400 });

  const stop = new AbortController(); // a failed chunk or mux error cancels the rest
  const sig = AbortSignal.any([signal, stop.signal]);
  const muxer = createOggOpusMuxer(onData);
  const sessions = Array.from({ length: Math.min(CHUNK_PARALLEL, chunks.length) }, () => acquire(voice));
  let ok = false;

  try {
    const ready = new Map();
    let nextToWrite = 0;
    await mapLimit(chunks, CHUNK_PARALLEL, async (chunk, i, w) => {
      ready.set(i, await speakChunk(sessions[w], chunk, rate, sig));
      // chunks finish out of order; mux them strictly in order
      while (ready.has(nextToWrite)) {
        muxer.write(ready.get(nextToWrite));
        ready.delete(nextToWrite++);
      }
    }, sig);
    const opus = muxer.finish();
    ok = true;
    return opus;
  } catch (err) {
    stop.abort(err); // stops sibling workers from retrying on new sockets
    throw err;
  } finally {
    sessions.forEach((x) => (ok ? release(x) : x.close()));
  }
}

// ---------- App ----------
const app = express();
app.disable("x-powered-by");
app.set("trust proxy", 1);
app.use(express.json({ limit: JSON_LIMIT }));

app.get("/", (_req, res) => res.send("Edge TTS -> Ogg Opus service is live."));
app.get("/health", (_req, res) => res.json({ ok: true, version: VERSION, active, queued: queue.length, cached: cache.size, cacheBytes }));

const limiter = RATE_LIMIT > 0
  ? rateLimit({ windowMs: 60_000, limit: RATE_LIMIT, standardHeaders: true, legacyHeaders: false })
  : (_req, _res, next) => next();

let active = 0;
const queue = []; // first come, first served

function takeSlot(signal) {
  if (active < MAX_CONCURRENT) { active++; return Promise.resolve(); }
  return new Promise((resolve, reject) => {
    const onAbort = () => { queue.splice(queue.indexOf(start), 1); reject(signal.reason); };
    const start = () => { signal.removeEventListener("abort", onAbort); resolve(); };
    signal.addEventListener("abort", onAbort, { once: true });
    queue.push(start);
  });
}
function freeSlot() {
  const next = queue.shift();
  if (next) next(); // hand the slot straight to the next in line
  else active--;
}

app.post("/tts", limiter, async (req, res) => {
  if (!API_KEY) return res.status(503).json({ error: "Server misconfigured: API_KEY is not set" });
  if (!authorized(req)) return res.status(401).json({ error: "Unauthorized" });

  const { text, voice = DEFAULT_VOICE, speed = "1.0x", stream = false } = req.body ?? {};
  if (typeof text !== "string" || !text.trim()) return res.status(400).json({ error: "Missing text" });
  if (MAX_TEXT && text.length > MAX_TEXT) return res.status(413).json({ error: `Text exceeds ${MAX_TEXT} characters` });
  if (typeof voice !== "string" || !VOICE_RE.test(voice)) return res.status(400).json({ error: "Invalid voice" });

  const rate = parseRate(speed);
  const key = sha(`${voice}\n${rate}\n${text}`).toString("hex");

  const send = (buf, hit) => {
    res.set({
      "Content-Type": "audio/ogg",
      "Content-Length": buf.length,
      "Cache-Control": "no-store",
      "X-Cache": hit ? "HIT" : "MISS",
    });
    res.end(buf);
  };

  const cached = cacheGet(key);
  if (cached) return send(cached, true);

  const busy = () => {
    res.set("Retry-After", "5");
    return res.status(503).json({ error: "Server busy, retry shortly" });
  };
  if (active >= MAX_CONCURRENT && queue.length >= MAX_QUEUE) return busy();

  const client = new AbortController();
  res.on("close", () => { if (!res.writableFinished) client.abort(new Error("client closed")); });

  try {
    await takeSlot(AbortSignal.any([client.signal, AbortSignal.timeout(QUEUE_WAIT_MS)]));
  } catch {
    if (!res.destroyed) busy();
    return;
  }

  try {
    // someone else may have made the same clip while this request was waiting
    const ready = cacheGet(key);
    if (ready) return send(ready, true);

    const chunks = splitText(text); // split once, used for both the timeout and synthesis
    // timeout grows with text length (~1.5 s per chunk), capped by MAX_TIMEOUT_MS
    const timeoutMs = Math.min(MAX_TIMEOUT_MS, TIMEOUT_MS + chunks.length * 1500);
    const signal = AbortSignal.any([client.signal, AbortSignal.timeout(timeoutMs)]);

    // "stream": true sends audio as it is muxed, so playback can start early
    const onData = stream === true ? (c) => {
      if (res.destroyed) return;
      if (!res.headersSent) res.set({ "Content-Type": "audio/ogg", "Cache-Control": "no-store", "X-Cache": "MISS" });
      res.write(c);
    } : undefined;

    const opus = await synthesize(chunks, voice, rate, signal, onData);
    cacheSet(key, opus);
    if (res.destroyed) return;
    if (res.headersSent) res.end(); // already streamed
    else send(opus, false);
  } catch (err) {
    console.error(`TTS error: ${err.message} (voice=${voice} rate=${rate} len=${len(text)} start=${JSON.stringify(text.slice(0, 40))})`);
    if (!res.headersSent && !res.destroyed) {
      const status = err.status || (err.name === "TimeoutError" ? 504 : 502);
      res.status(status).json({ error: err.status ? err.message : "TTS failed" });
    } else if (!res.writableEnded) {
      res.destroy(); // mid-stream failure: cut off so it is not mistaken for complete audio
    }
  } finally {
    freeSlot();
  }
});

// Self-test. Examples:
//   /diag                                   long Khmer sample, default voice, chunked
//   /diag?voice=km-KH-PisethNeural          try the other Khmer voice
//   /diag?chunk=100000                      same text WITHOUT chunking (to compare)
// Send header x-api-key if API_KEY is set.
app.get("/diag", limiter, async (req, res) => {
  if (!API_KEY) return res.status(503).json({ error: "Server misconfigured: API_KEY is not set" });
  if (!authorized(req)) return res.status(401).json({ error: "Unauthorized" });
  if (process.env.ALLOW_DIAG !== "1") return res.status(404).json({ error: "Not found" });
  const voice = String(req.query.voice || DEFAULT_VOICE);
  if (!VOICE_RE.test(voice)) return res.status(400).json({ error: "Invalid voice" });
  const text = String(req.query.text || "សួស្តី! នេះគឺជាការសាកល្បងបំប្លែងអក្សរជាសំឡេង។ សូមអរគុណសម្រាប់ការប្រើប្រាស់សេវាកម្មនេះ។ សូមឱ្យអ្នកមានថ្ងៃល្អ។").slice(0, 500);
  // a negative value here used to loop forever in cutByLength
  const chunkMax = Math.max(MIN_CHUNK, Math.floor(Number(req.query.chunk)) || CHUNK_MAX);
  const t0 = Date.now();
  try {
    const chunks = splitText(text, chunkMax);
    const opus = await synthesize(chunks, voice, "+0%", AbortSignal.timeout(TIMEOUT_MS));
    res.json({ ok: true, version: VERSION, voice, textLength: len(text), chunkMax, chunks: chunks.length, bytes: opus.length, ms: Date.now() - t0 });
  } catch (err) {
    res.status(502).json({ ok: false, version: VERSION, voice, textLength: len(text), chunkMax, ms: Date.now() - t0, error: err.message });
  }
});

// ---------- Probes: tell us exactly what Microsoft accepts from this server ----------
const SREY = "km-KH-SreymomNeural", PISETH = "km-KH-PisethNeural";
const LONG = "នេះគឺជាការសាកល្បងបំប្លែងអក្សរជាសំឡេងភាសាខ្មែរ។ សូមអរគុណសម្រាប់ការប្រើប្រាស់សេវាកម្មរបស់យើងខ្ញុំក្នុងថ្ងៃនេះ។ សូមឱ្យអ្នកមានថ្ងៃល្អ និងសុខភាពល្អជានិច្ច។ សូមអរគុណ។";
const part = (n) => cutByLength(LONG, n)[0].trim();
const SINGLE_PROBES = [
  ["khmer-short", SREY, "សួស្តី"],
  ["khmer-45", SREY, part(45)],
  ["khmer-60", SREY, part(60)],
  ["khmer-80", SREY, part(80)],
  ["khmer-100", SREY, part(100)],
  ["piseth-45", PISETH, part(45)],
  ["piseth-80", PISETH, part(80)],
];
let lastProbe = null;

async function probeOne(name, voice, text) {
  const t0 = Date.now();
  const session = new EdgeSession(voice);
  try {
    const audio = await session.speak(text, "+0%", AbortSignal.timeout(15_000));
    return { name, voice, chars: len(text), ok: true, audioSec: +(audio.length / 6000).toFixed(1), ms: Date.now() - t0 };
  } catch (err) {
    return { name, voice, chars: len(text), ok: false, ms: Date.now() - t0, error: err.message.slice(0, 60) };
  } finally {
    session.close();
  }
}

// Several 35-char chunks: one socket reused sequentially, and 3 sockets at once
async function probeMulti(name, voice, parallel) {
  const t0 = Date.now();
  const chunks = splitText(LONG, 35).slice(0, parallel ? 3 : 4);
  const sessions = Array.from({ length: parallel ? 3 : 1 }, () => new EdgeSession(voice));
  const signal = AbortSignal.timeout(30_000);
  let okCount = 0;
  try {
    if (parallel) {
      const rs = await Promise.allSettled(chunks.map((c, i) => sessions[i].speak(c, "+0%", signal)));
      okCount = rs.filter((r) => r.status === "fulfilled").length;
    } else {
      for (const c of chunks) {
        try { await sessions[0].speak(c, "+0%", signal); okCount++; } catch {}
      }
    }
  } finally {
    sessions.forEach((x) => x.close());
  }
  return { name, voice, chars: chunks.map(len).join("+"), ok: okCount === chunks.length, okCount, of: chunks.length, ms: Date.now() - t0 };
}

let probing = null; // only one probe run at a time
const runProbes = () => (probing ??= doProbes().finally(() => { probing = null; }));

async function doProbes() {
  const results = [];
  const log = (r) => console.log(
    `PROBE ${r.ok ? "ok  " : "FAIL"} ${r.name.padEnd(14)} ${r.voice} chars=${r.chars}` +
    (r.audioSec !== undefined ? ` audio=${r.audioSec}s` : "") +
    (r.of ? ` ok=${r.okCount}/${r.of}` : "") + ` ${r.ms}ms` + (r.error ? ` (${r.error})` : ""));
  const steps = [
    ...SINGLE_PROBES.map(([n, v, t]) => () => probeOne(n, v, t)),
    () => probeMulti("seq-4x35", SREY, false),
    () => probeMulti("par-3x35", SREY, true),
  ];
  for (const step of steps) {
    const r = await step();
    results.push(r);
    log(r);
    await sleep(1000); // do not hammer Edge while diagnosing it
  }
  lastProbe = { version: VERSION, at: new Date().toISOString(), results };
  return lastProbe;
}

app.get("/probe", limiter, async (req, res) => {
  if (!authorized(req)) return res.status(401).json({ error: "Unauthorized" });
  res.json(req.query.run === "1" || !lastProbe ? await runProbes() : lastProbe);
});

const server = app.listen(PORT, () => {
  console.log(`Server ${VERSION} running on port ${PORT}`);
  // opt-in: on a cold start the probes would compete with the request that woke the server
  if (process.env.PROBE_ON_START === "1") setTimeout(() => runProbes().catch((e) => console.error("probe error", e)), 3000);
});

for (const sig of ["SIGTERM", "SIGINT"]) {
  process.on(sig, () => {
    server.close(() => process.exit(0));
    setTimeout(() => process.exit(1), 10_000).unref();
  });
}
