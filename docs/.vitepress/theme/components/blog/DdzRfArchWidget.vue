<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, ref } from 'vue'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

type TierKey = 't0' | 't1' | 't2' | 'aqe'
const active = ref<TierKey>('t2')

const tiers = computed(() => [
  {
    key: 't0' as const,
    tabZh: 'Tier 0 · Min/Max',
    tabEn: 'Tier 0 · Min/Max',
    condZh: '全部 Build 边',
    condEn: 'All build edges',
    buildZh: 'COPY (FORMAT parquet, RETURN_STATS)',
    buildEn: 'COPY (FORMAT parquet, RETURN_STATS)',
    coordZh: '合并 min/max；0 行短路',
    coordEn: 'Merge min/max; 0-row skip',
    probeZh: 'WHERE k BETWEEN min AND max',
    probeEn: 'WHERE k BETWEEN min AND max',
    noteZh: '零额外 I/O，但均匀整型键仅剪掉 0.1% Shuffle。',
    noteEn: 'Zero extra I/O, but cuts only 0.1% on uniform keys.',
  },
  {
    key: 't1' as const,
    tabZh: 'Tier 1 · Semi-Join',
    tabEn: 'Tier 1 · Semi-Join',
    condZh: '≤ 2M 行 · 零误判',
    condEn: '≤ 2M rows · exact',
    buildZh: '写分桶 Parquet',
    buildEn: 'Write bucketed Parquet',
    coordZh: '压缩 DISTINCT key 单文件',
    coordEn: 'Compact DISTINCT key file',
    probeZh: 'SEMI JOIN read_parquet(keys)',
    probeEn: 'SEMI JOIN read_parquet(keys)',
    noteZh: '借壳触发 DuckDB 向量化下推，Q17 削减 99.86%。',
    noteEn: 'Triggers DuckDB native pushdown; Q17 shuffle -99.86%.',
  },
  {
    key: 't2' as const,
    tabZh: 'Tier 2 · Bloom',
    tabEn: 'Tier 2 · Bloom',
    condZh: '> 2M 行 · 误判 ≤ 65%',
    condEn: '> 2M rows · fp ≤ 65%',
    buildZh: 'NVMe 算 (w, bit_or(mask))',
    buildEn: 'Local (w, bit_or(mask))',
    coordZh: 'OR 合并；饱和自动熔断',
    coordEn: 'OR-merge; drop if saturated',
    probeZh: 'JOIN bloom WHERE (bits & mask) = mask',
    probeEn: 'JOIN bloom WHERE (bits & mask) = mask',
    noteZh: '纯 SQL 位运算覆盖大表，双道饱和熔断防 Q18/Q21 退化。',
    noteEn: 'Pure-SQL bitmask for large builds; guards skip Q18/Q21 saturation.',
  },
  {
    key: 'aqe' as const,
    tabZh: 'AQE · 广播',
    tabEn: 'AQE · Broadcast',
    condZh: 'Build ≤ 8 MiB',
    condEn: 'Build ≤ 8 MiB',
    buildZh: '提交精确字节数',
    buildEn: 'Commit exact bytes',
    coordZh: '升广播 + Probe 改 keep',
    coordEn: 'Broadcast + probe keep',
    probeZh: '跳过 16 路哈希重分区',
    probeEn: 'Skip 16-way hash shuffle',
    noteZh: '22 题触发 12 次，峰值 RSS 13.7 → 7.9 GiB（-42.1%）。',
    noteEn: 'Fired 12×; peak RSS 13.7 → 7.9 GiB (-42.1%).',
  },
])

const cur = computed(() => tiers.value.find((t) => t.key === active.value) ?? tiers.value[2])

// --- Interactive 64-bit Blocked Bloom word sandbox (samwho-style live bit probe) ---
function splitMix64(x: number): { w: number; bit1: number; bit2: number; hex: string } {
  // Deterministic 32-bit mixing pair to keep browser integers exact
  let a = (x ^ 0x9e3779b9) >>> 0
  a = Math.imul(a ^ (a >>> 16), 0x85ebca6b) >>> 0
  a = Math.imul(a ^ (a >>> 13), 0xc2b2ae35) >>> 0
  a = (a ^ (a >>> 16)) >>> 0

  let b = (x * 2654435761 + 0x243f6a88) >>> 0
  b = Math.imul(b ^ (b >>> 15), 0x2c1b3c6d) >>> 0
  b = (b ^ (b >>> 16)) >>> 0

  const bit1 = a & 63
  const bit2 = (a >>> 6) & 63
  const w = (((b & 0x3f) << 16) | (a >>> 12)) & 0x3fffff
  const hex = `0x${b.toString(16).padStart(8, '0')}${a.toString(16).padStart(8, '0')}`
  return { w, bit1, bit2, hex }
}

const bitCells = Array.from({ length: 64 }, (_, i) => i)
const wordBits = ref<boolean[]>(new Array(64).fill(false))
const insertedKeys = ref<number[]>([])
const nextKeySeq = ref(1042)
const lastEvent = ref<{
  kind: 'init' | 'insert' | 'probe-hit' | 'probe-fp' | 'probe-miss' | 'flood'
  key: number
  bit1: number
  bit2: number
  w: number
}>({ kind: 'init', key: 1042, bit1: 0, bit2: 0, w: 0 })

function seedInitial() {
  wordBits.value = new Array(64).fill(false)
  insertedKeys.value = []
  nextKeySeq.value = 1042
  for (const k of [1001, 1007, 1019, 1033]) {
    const h = splitMix64(k)
    wordBits.value[h.bit1] = true
    wordBits.value[h.bit2] = true
    insertedKeys.value.push(k)
    lastEvent.value = { kind: 'insert', key: k, bit1: h.bit1, bit2: h.bit2, w: h.w }
  }
}
seedInitial()

const setCount = computed(() => wordBits.value.filter(Boolean).length)
const fillRatio = computed(() => setCount.value / 64)
const fpRate = computed(() => fillRatio.value * fillRatio.value)
const breakerTripped = computed(() => fpRate.value > 0.65)

function insertKey() {
  active.value = 't2'
  const k = nextKeySeq.value
  nextKeySeq.value += 17
  const h = splitMix64(k)
  wordBits.value[h.bit1] = true
  wordBits.value[h.bit2] = true
  insertedKeys.value.push(k)
  lastEvent.value = { kind: 'insert', key: k, bit1: h.bit1, bit2: h.bit2, w: h.w }
}

function probeRandomKey() {
  active.value = 't2'
  const k = nextKeySeq.value + 50000
  nextKeySeq.value += 13
  const h = splitMix64(k)
  const present = insertedKeys.value.includes(k)
  const bothSet = wordBits.value[h.bit1] && wordBits.value[h.bit2]
  lastEvent.value = {
    kind: present ? 'probe-hit' : bothSet ? 'probe-fp' : 'probe-miss',
    key: k,
    bit1: h.bit1,
    bit2: h.bit2,
    w: h.w,
  }
}

function floodSaturate() {
  active.value = 't2'
  let k = nextKeySeq.value
  let guard = 0
  while (wordBits.value.filter(Boolean).length / 64 <= 0.84 && guard < 120) {
    const h = splitMix64(k)
    wordBits.value[h.bit1] = true
    wordBits.value[h.bit2] = true
    insertedKeys.value.push(k)
    lastEvent.value = { kind: 'flood', key: k, bit1: h.bit1, bit2: h.bit2, w: h.w }
    k += 29
    guard++
  }
  nextKeySeq.value = k
}

const oledStatus = computed(() => {
  const e = lastEvent.value
  if (breakerTripped.value) {
    return isZh.value
      ? `⚠ 饱和熔断已触发：fill² = ${(fpRate.value * 100).toFixed(0)}% > 65%，Coordinator 自动放弃该 Bloom（保护 Q18/Q21）`
      : `⚠ Circuit breaker tripped: fill² = ${(fpRate.value * 100).toFixed(0)}% > 65% — Coordinator drops Bloom to prevent Q18/Q21 regression`
  }
  if (e.kind === 'probe-miss') {
    return isZh.value
      ? `探测 key=${e.key} → bit[${e.bit1},${e.bit2}] 未全亮 → 100% 确定不存在，写 S3 前直接剪枝`
      : `Probe key=${e.key} → bit[${e.bit1},${e.bit2}] clear → guaranteed miss, pruned before S3 shuffle`
  }
  if (e.kind === 'probe-fp') {
    return isZh.value
      ? `探测 key=${e.key} → bit[${e.bit1},${e.bit2}] 碰撞误放行（假阳性），下游 HashJoin 会精确过滤`
      : `Probe key=${e.key} → bit[${e.bit1},${e.bit2}] collided (false positive) — downstream HashJoin still filters cleanly`
  }
  return isZh.value
    ? `写入 key=${e.key} → w=${e.w.toLocaleString('en-US')}，点亮 bit1=${e.bit1} 与 bit2=${e.bit2}`
    : `Insert key=${e.key} → w=${e.w.toLocaleString('en-US')}, lit bit1=${e.bit1} & bit2=${e.bit2}`
})
</script>

<template>
  <figure class="blog-figure-wide">
    <div class="blog-widget" id="w-ddz-rf-arch">
      <div class="blog-ctrl rf-top">
        <div class="blog-seg" role="group" :aria-label="isZh ? '过滤层级选择' : 'Filter tier selector'">
          <button
            v-for="t in tiers"
            :key="t.key"
            type="button"
            :aria-pressed="active === t.key"
            @click="active = t.key"
          >
            {{ isZh ? t.tabZh : t.tabEn }}
          </button>
        </div>

        <div class="rf-toy-btns">
          <button type="button" class="blog-btn" @click="insertKey">
            {{ isZh ? '+ 写入 Key' : '+ Insert Key' }}
          </button>
          <button type="button" class="blog-btn" @click="probeRandomKey">
            {{ isZh ? '探测新 Key' : 'Probe Key' }}
          </button>
          <button type="button" class="blog-btn blog-btn-accent" @click="floodSaturate">
            {{ isZh ? '⚡ 灌满触发熔断 (>65%)' : '⚡ Flood & Trip Breaker' }}
          </button>
          <button type="button" class="blog-btn" @click="seedInitial">
            {{ isZh ? '重置' : 'Reset' }}
          </button>
        </div>
      </div>

      <svg
        viewBox="0 0 680 218"
        role="img"
        class="rf-arch-svg"
        :aria-label="
          isZh
            ? '纯 SQL 三层跨 Stage Runtime Filter 与 64-bit Blocked Bloom 交互式位图切分器'
            : 'Interactive pure-SQL three-tier cross-stage runtime filter and 64-bit blocked Bloom bit slicer'
        "
      >
        <defs>
          <marker id="rf-arrow" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
            <path d="M 0 1 L 10 5 L 0 9 z" fill="var(--blog-fig-muted)" />
          </marker>
        </defs>

        <!-- Stage 1 -->
        <rect x="14" y="10" width="194" height="88" rx="6" fill="var(--blog-fig-neutral)" stroke="var(--blog-fig-blue)" stroke-width="1.5" />
        <text x="26" y="30" font-size="11" font-weight="700" fill="var(--blog-fig-blue)">
          {{ isZh ? '1. Build (16 节点)' : '1. Build (16 nodes)' }}
        </text>
        <text x="26" y="46" font-size="9.5" fill="var(--blog-fig-muted)">
          {{ isZh ? '先于 Probe 执行' : 'Runs before Probe' }}
        </text>
        <foreignObject x="24" y="54" width="174" height="40">
          <div xmlns="http://www.w3.org/1999/xhtml" class="rf-box-text">
            {{ isZh ? cur.buildZh : cur.buildEn }}
          </div>
        </foreignObject>

        <line x1="208" y1="54" x2="238" y2="54" stroke="var(--blog-fig-muted)" stroke-width="1.5" marker-end="url(#rf-arrow)" />

        <!-- Stage 2 -->
        <rect
          x="242"
          y="10"
          width="196"
          height="88"
          rx="6"
          fill="var(--blog-fig-neutral)"
          :stroke="breakerTripped ? 'var(--blog-fig-red)' : 'var(--blog-fig-orange)'"
          stroke-width="1.5"
        />
        <text x="254" y="30" font-size="11" font-weight="700" :fill="breakerTripped ? 'var(--blog-fig-red)' : 'var(--blog-fig-orange)'">
          {{ isZh ? '2. Coordinator' : '2. Coordinator' }}
        </text>
        <text x="254" y="46" font-size="9.5" fill="var(--blog-fig-muted)">
          {{ isZh ? cur.condZh : cur.condEn }}
        </text>
        <foreignObject x="252" y="54" width="176" height="40">
          <div xmlns="http://www.w3.org/1999/xhtml" class="rf-box-text">
            {{ isZh ? cur.coordZh : cur.coordEn }}
          </div>
        </foreignObject>

        <line x1="438" y1="54" x2="468" y2="54" stroke="var(--blog-fig-muted)" stroke-width="1.5" marker-end="url(#rf-arrow)" />

        <!-- Stage 3 -->
        <rect x="472" y="10" width="194" height="88" rx="6" fill="var(--blog-fig-neutral)" stroke="var(--blog-fig-green)" stroke-width="1.5" />
        <text x="484" y="30" font-size="11" font-weight="700" fill="var(--blog-fig-green)">
          {{ isZh ? '3. Probe (SQL 改写)' : '3. Probe (SQL Wrap)' }}
        </text>
        <text x="484" y="46" font-size="9.5" fill="var(--blog-fig-muted)">
          {{ isZh ? '写 S3 前裁剪' : 'Prune before S3 write' }}
        </text>
        <foreignObject x="482" y="54" width="174" height="40">
          <div xmlns="http://www.w3.org/1999/xhtml" class="rf-box-text">
            {{ isZh ? cur.probeZh : cur.probeEn }}
          </div>
        </foreignObject>

        <!-- Bottom: Live 64-bit Blocked Bloom Hash Layout -->
        <rect
          x="14"
          y="112"
          width="652"
          height="96"
          rx="6"
          fill="none"
          :stroke="breakerTripped ? 'var(--blog-fig-red)' : 'var(--blog-fig-line)'"
          stroke-dasharray="4 3"
        />
        <text x="28" y="131" font-size="10.5" font-weight="700" class="bf-t-fg">
          64-bit Blocked Bloom · h = hash({{ lastEvent.key }})
        </text>
        <text x="652" y="131" text-anchor="end" font-size="10" :fill="breakerTripped ? 'var(--blog-fig-red)' : 'var(--blog-fig-muted)'">
          {{ breakerTripped ? (isZh ? '熔断器：DROP' : 'BREAKER: DROPPED') : 'w = ' + lastEvent.w.toLocaleString('en-US') }}
        </text>

        <rect x="28" y="142" width="144" height="32" rx="3" fill="var(--blog-fig-neutral)" stroke="var(--blog-fig-line)" />
        <text x="100" y="156" text-anchor="middle" font-size="9.5" fill="var(--blog-fig-muted)">[63 .. 34]</text>
        <text x="100" y="168" text-anchor="middle" font-size="9" fill="var(--blog-fig-muted)">{{ isZh ? '保留' : 'unused' }}</text>

        <rect x="178" y="142" width="234" height="32" rx="3" fill="var(--blog-fig-blue)" fill-opacity="0.16" stroke="var(--blog-fig-blue)" />
        <text x="295" y="156" text-anchor="middle" font-size="9.5" font-weight="700" fill="var(--blog-fig-blue)">[33 .. 12] · 22 bits</text>
        <text x="295" y="168" text-anchor="middle" font-size="9.5" class="bf-t-fg">w = {{ lastEvent.w }}</text>

        <rect x="418" y="142" width="114" height="32" rx="3" fill="var(--blog-fig-orange)" fill-opacity="0.16" stroke="var(--blog-fig-orange)" />
        <text x="475" y="156" text-anchor="middle" font-size="9.5" font-weight="700" fill="var(--blog-fig-orange)">[11 .. 6]</text>
        <text x="475" y="168" text-anchor="middle" font-size="9.5" class="bf-t-fg">bit2 = {{ lastEvent.bit2 }}</text>

        <rect x="538" y="142" width="114" height="32" rx="3" fill="var(--blog-fig-green)" fill-opacity="0.16" stroke="var(--blog-fig-green)" />
        <text x="595" y="156" text-anchor="middle" font-size="9.5" font-weight="700" fill="var(--blog-fig-green)">[5 .. 0]</text>
        <text x="595" y="168" text-anchor="middle" font-size="9.5" class="bf-t-fg">bit1 = {{ lastEvent.bit1 }}</text>

        <!-- Live 64-bit word strip -->
        <g v-for="b in bitCells" :key="'bit-' + b">
          <rect
            :x="28 + b * 9.75"
            y="184"
            width="8.2"
            height="14"
            rx="1.5"
            :fill="
              b === lastEvent.bit1
                ? 'var(--blog-fig-green)'
                : b === lastEvent.bit2
                  ? 'var(--blog-fig-orange)'
                  : wordBits[b]
                    ? breakerTripped
                      ? 'var(--blog-fig-red)'
                      : 'var(--blog-fig-blue)'
                    : 'var(--blog-fig-neutral)'
            "
            :stroke="b === lastEvent.bit1 || b === lastEvent.bit2 ? 'var(--blog-fig-fg)' : 'none'"
            stroke-width="1"
          />
        </g>
      </svg>

      <div class="blog-oled" aria-live="polite">
        <span class="blog-oled-kpis">
          <span><span class="k">BITS </span><strong>{{ setCount }}/64</strong></span>
          <span>
            <span class="k">fill² </span>
            <strong :class="breakerTripped ? 'err' : fpRate > 0.35 ? 'warn' : 'ok'">{{ (fpRate * 100).toFixed(1) }}%</strong>
          </span>
          <span>
            <span class="k">TIER </span>
            <strong>{{ isZh ? cur.tabZh : cur.tabEn }}</strong>
          </span>
        </span>
        <span class="blog-oled-log">{{ oledStatus }}</span>
      </div>

      <div class="blog-readout rf-tier-note">
        <b>{{ isZh ? cur.tabZh : cur.tabEn }}</b>
        <span class="m"> — {{ isZh ? cur.noteZh : cur.noteEn }}</span>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>

<style scoped>
.rf-top {
  justify-content: space-between;
}

.rf-toy-btns {
  display: inline-flex;
  flex-wrap: wrap;
  gap: 6px;
}

.rf-arch-svg {
  width: 100%;
  height: auto;
  display: block;
}

.rf-box-text {
  font-size: 10.5px;
  line-height: 1.35;
  color: var(--vp-c-text-1);
  font-family: var(--vp-font-family-mono);
  word-break: break-word;
}

.rf-tier-note {
  margin-top: 8px;
}
</style>
