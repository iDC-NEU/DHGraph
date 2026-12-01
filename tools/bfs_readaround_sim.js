// Replay of BFS body-page reads with kernel-style fault read-around (Node port).
//   node --max-old-space-size=6000 tools/bfs_readaround_sim.js <run dir>/vertices.bin [budgets GiB] [windows in pages] [policies]
// Input: vertices.bin from --bfs_layout_dump_dir: per small vertex {u32 vid, i16 depth, u16 n, n x {u32 fid, u32 begin, u32 end}}.
// Universe: every 4 KiB page 0..max of each SST body file seen in the dump.
// Miss at page p: read every uncached page in [p-W/2, p+W/2) of that file.
// Policy A: plain LRU (read-around pages enter at MRU like used pages).
// Policy B: pages the algorithm never used are evicted before any used page
//   (degenerates once every cached page was used: do not read numbers from it).
// Two BFS repetitions back to back. No properties, index pages or buckets.
const fs = require('fs');
const buf = fs.readFileSync(process.argv[2]);
const N = buf.length;
// pass 1
let nv = 0, nent = 0; const fmax = new Map();
for (let o = 0; o < N;) {
  const n = buf.readUInt16LE(o + 6); o += 8; ++nv;
  for (let i = 0; i < n; ++i, o += 12) {
    const f = buf.readUInt32LE(o), b = buf.readUInt32LE(o + 4), e = buf.readUInt32LE(o + 8);
    if (e <= b) continue;
    const last = ((e - 1) / 4096) | 0; nent += last - ((b / 4096) | 0) + 1;
    const m = fmax.get(f); if (m === undefined || m < last) fmax.set(f, last);
  }
}
const base = new Map(); let universe = 0;
const fids = [...fmax.keys()].sort((a, b) => a - b);
for (const f of fids) { base.set(f, universe); universe += fmax.get(f) + 1; }
const fbeg = new Uint32Array(universe), fend = new Uint32Array(universe);
for (const f of fids) { const b = base.get(f), e = b + fmax.get(f) + 1; fbeg.fill(b, b, e); fend.fill(e, b, e); }
// pass 2
const vid = new Uint32Array(nv), depth = new Int16Array(nv), vstart = new Uint32Array(nv + 1), acc = new Uint32Array(nent);
let k = 0, maxd = 0, maxvid = 0;
for (let o = 0, v = 0; o < N; ++v) {
  vid[v] = buf.readUInt32LE(o); depth[v] = buf.readInt16LE(o + 4); const n = buf.readUInt16LE(o + 6); o += 8;
  if (depth[v] > maxd) maxd = depth[v]; if (vid[v] > maxvid) maxvid = vid[v];
  const first = k;
  for (let i = 0; i < n; ++i, o += 12) {
    const f = buf.readUInt32LE(o), b = buf.readUInt32LE(o + 4), e = buf.readUInt32LE(o + 8);
    if (e <= b) continue;
    const fb = base.get(f), last = ((e - 1) / 4096) | 0;
    for (let pg = (b / 4096) | 0; pg <= last; ++pg) {
      const p = fb + pg; let dup = false;
      for (let j = first; j < k; ++j) if (acc[j] === p) { dup = true; break; }
      if (!dup) acc[k++] = p;
    }
  }
  vstart[v + 1] = k;
}
{ const live = new Uint8Array(universe); let nl = 0; for (let i = 0; i < k; ++i) if (!live[acc[i]]) { live[acc[i]] = 1; ++nl; }
  console.log(`vertices ${nv} files ${fids.length} universe pages ${universe} (${(universe * 4096 / 2 ** 30).toFixed(2)} GiB) live ${nl} (${(nl * 4096 / 2 ** 30).toFixed(2)} GiB)`); }
// order: level by level, 16 static chunks over the vertex-ID space, round robin
const L = maxd + 1, nvid = maxvid + 1;
const cnt = Array.from({ length: L }, () => new Uint32Array(16));
const chunkOf = v => Math.min(15, Math.floor(vid[v] * 16 / nvid));
for (let v = 0; v < nv; ++v) if (depth[v] >= 0) cnt[depth[v]][chunkOf(v)]++;
const order = [];
{ const ch = cnt.map(c => Array.from(c, n => new Uint32Array(n))); const fill = cnt.map(() => new Uint32Array(16));
  for (let v = 0; v < nv; ++v) if (depth[v] >= 0) { const d = depth[v], c = chunkOf(v); ch[d][c][fill[d][c]++] = v; }
  for (let d = 0; d < L; ++d) { let tot = 0; for (let c = 0; c < 16; ++c) tot += cnt[d][c]; const out = new Uint32Array(tot); let w = 0; const pos = new Uint32Array(16);
    for (let any = true; any;) { any = false; for (let c = 0; c < 16; ++c) if (pos[c] < cnt[d][c]) { out[w++] = ch[d][c][pos[c]++]; any = true; } }
    order.push(out); } }

const prev = new Int32Array(universe), next = new Int32Array(universe), st = new Uint8Array(universe);
const head = [-1, -1, -1], tail = [-1, -1, -1], size = [0, 0, 0];
function unlink(l, p) { const a = prev[p], b = next[p]; if (a >= 0) next[a] = b; else head[l] = b; if (b >= 0) prev[b] = a; else tail[l] = a; --size[l]; }
function push(l, p) { next[p] = head[l]; prev[p] = -1; if (head[l] >= 0) prev[head[l]] = p; head[l] = p; if (tail[l] < 0) tail[l] = p; ++size[l]; }
const G = 4096 / 2 ** 30;
const args = process.argv.slice(3);
const budgets = (args[0] || '11,12.5,14').split(',').map(Number), windows = (args[1] || '1,8,32,256,1024').split(',').map(Number), policies = (args[2] || 'A,B').split(',');
for (const policy of policies) for (const bg of budgets) for (const W of windows) {
  const cap = Math.floor(bg * 2 ** 30 / 4096);
  st.fill(0); head.fill(-1); tail.fill(-1); size.fill(0);
  const B = policy === 'B'; let line = `policy ${policy} budget ${bg} GiB window ${W} pages:`; const per = [[], []];
  for (let rep = 0; rep < 2; ++rep) {
    let reads = 0, faults = 0;
    for (let d = 0; d < L; ++d) {
      let lr = 0; const ord = order[d];
      for (let i = 0; i < ord.length; ++i) { const v = ord[i];
        for (let j = vstart[v]; j < vstart[v + 1]; ++j) {
          const p = acc[j], s = st[p];
          if (s === 2) { unlink(2, p); push(2, p); continue; }
          if (s === 1) { unlink(1, p); st[p] = 2; push(2, p); continue; }
          ++faults;
          const half = W >> 1; const lo = p - fbeg[p] >= half ? p - half : fbeg[p]; const hi = Math.min(fend[p], lo + W);
          for (let q = lo; q < hi; ++q) {
            if (st[q]) continue;
            ++lr;
            if (q === p || !B) { st[q] = 2; push(2, q); } else { st[q] = 1; push(1, q); }
            while (size[1] + size[2] > cap) { const l = size[1] ? 1 : 2, t = tail[l]; if (t === p) break; unlink(l, t); st[t] = 0; }
          }
        }
      }
      reads += lr; per[rep].push(lr * G);
    }
    line += `  rep${rep + 1} ${(reads * G).toFixed(1)} GiB (${(faults / 1e6).toFixed(2)}M faults, ${(faults ? reads * 4 / faults : 0).toFixed(0)} KiB/fault)`;
  }
  console.log(line);
  if (W >= 256) { let s = '   step rep1/rep2 GiB:'; for (let d = 18; d < 29 && d < L; ++d) s += ` ${d + 1}:${per[0][d].toFixed(1)}/${per[1][d].toFixed(1)}`; console.log(s); }
}
