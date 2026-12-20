<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import { SF1000_CLUSTER_CURVE } from './data/scalePart2Data'
import { plotPointer } from './plotPointer'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const root = ref<HTMLElement | null>(null)
const narrow = ref(false)
let ro: ResizeObserver | null = null
onMounted(() => {
  if (!root.value || typeof ResizeObserver === 'undefined') return
  ro = new ResizeObserver((e) => (narrow.value = e[0].contentRect.width < 520))
  ro.observe(root.value)
})
onBeforeUnmount(() => ro?.disconnect())

const view = ref<'total' | 'q1' | 'ops'>('total')
const selIdx = ref(2)

const pts = computed(() => {
  const base = SF1000_CLUSTER_CURVE[0]
  return SF1000_CLUSTER_CURVE.map((p) => {
    const scaleFactor = p.cores / Math.max(1, base.cores)
    const idealTotalS = base.directTcpTotalS / scaleFactor
    const idealQ1S = base.directTcpQ1S / scaleFactor
    const totalSpeedup = base.directTcpTotalS / p.directTcpTotalS
    const q1Speedup = base.directTcpQ1S / p.directTcpQ1S
    return {
      ...p,
      scaleFactor,
      idealTotalS,
      idealQ1S,
      totalSpeedup,
      totalEffPct: (totalSpeedup / scaleFactor) * 100,
      q1Speedup,
      q1EffPct: (q1Speedup / scaleFactor) * 100,
    }
  })
})

const sel = computed(() => pts.value[selIdx.value] ?? pts.value[0])

const maxY = computed(() => {
  const vals = pts.value.flatMap((p) => {
    if (view.value === 'total') return [p.directTcpTotalS, p.s3ShuffleTotalS, p.idealTotalS]
    if (view.value === 'q1') return [p.directTcpQ1S, p.s3ShuffleQ1S, p.idealQ1S]
    return [p.s3GetOps / 1000, p.s3PutOps / 1000]
  })
  return Math.max(10, ...vals) * 1.18
})

const yTicks = computed(() => {
  const m = maxY.value
  const step = m > 500 ? 200 : m > 180 ? 50 : m > 60 ? 25 : 5
  const out: number[] = []
  for (let v = 0; v <= m; v += step) out.push(v)
  return out
})

const geo = computed(() => {
  const n = narrow.value
  const W = n ? 360 : 680
  const H = n ? 265 : 285
  const X0 = n ? 46 : 58
  const X1 = W - 16
  const Y1 = 30
  const Y0 = H - 48
  const colW = (X1 - X0) / pts.value.length
  const cx = (i: number) => X0 + (i + 0.5) * colW
  const y = (v: number) => Y0 - (Math.max(0, v) / maxY.value) * (Y0 - Y1)
  return { W, H, X0, X1, Y0, Y1, colW, cx, y }
})

const primaryVal = (p: (typeof pts.value)[number]) => {
  if (view.value === 'total') return p.directTcpTotalS
  if (view.value === 'q1') return p.directTcpQ1S
  return p.s3PutOps / 1000
}

const secondaryVal = (p: (typeof pts.value)[number]) => {
  if (view.value === 'total') return p.s3ShuffleTotalS
  if (view.value === 'q1') return p.s3ShuffleQ1S
  return p.s3GetOps / 1000
}

const primaryLine = computed(() =>
  pts.value.map((p, i) => `${geo.value.cx(i).toFixed(1)},${geo.value.y(primaryVal(p)).toFixed(1)}`).join(' '),
)

const secondaryLine = computed(() =>
  pts.value.map((p, i) => `${geo.value.cx(i).toFixed(1)},${geo.value.y(secondaryVal(p)).toFixed(1)}`).join(' '),
)

const idealLine = computed(() =>
  pts.value
    .map((p, i) =>
      `${geo.value.cx(i).toFixed(1)},${geo.value.y(view.value === 'total' ? p.idealTotalS : p.idealQ1S).toFixed(1)}`,
    )
    .join(' '),
)

function fmtLabel(v: number) {
  if (view.value === 'ops') return `${v.toFixed(1)}k`
  return view.value === 'q1' ? `${v.toFixed(2)}s` : `${v.toFixed(1)}s`
}

function pick(evt: PointerEvent | MouseEvent) {
  const svg = evt.currentTarget as SVGSVGElement
  const rect = svg.getBoundingClientRect()
  if (!rect.width) return
  const vx = ((evt.clientX - rect.left) / rect.width) * geo.value.W
  const { X0, X1, colW } = geo.value
  if ((evt as PointerEvent).pointerType !== 'touch' && evt.type === 'pointermove') {
    if (vx < X0 - 8 || vx > X1 + 8) return
  }
  const idx = Math.max(0, Math.min(pts.value.length - 1, Math.floor((vx - X0) / colW)))
  selIdx.value = idx
}

const ptr = plotPointer(pick)
</script>

<template>
  <figure class="blog-figure-wide">
    <div ref="root" class="blog-widget" id="w-sf1000-cluster">
      <div class="blog-ctrl">
        <div class="blog-seg" role="group" :aria-label="isZh ? '视图切换' : 'View'">
          <button type="button" :aria-pressed="view === 'total'" @click="view = 'total'">
            {{ isZh ? '全 22 题总耗时 (s)' : 'All 22 Queries (s)' }}
          </button>
          <button type="button" :aria-pressed="view === 'q1'" @click="view = 'q1'">
            {{ isZh ? 'Q01 扫描扩展 (s)' : 'Q01 6B-Row Scan (s)' }}
          </button>
          <button type="button" :aria-pressed="view === 'ops'" @click="view = 'ops'">
            {{ isZh ? 'S3 请求扇出' : 'S3 Request Fan-out' }}
          </button>
        </div>
        <span class="sc-legend">
          <template v-if="view !== 'ops'">
            <i class="sc-sw sc-direct" aria-hidden="true" />{{ isZh ? '直连 TCP 自适应' : 'Direct TCP Auto' }}
            <i class="sc-sw sc-s3" aria-hidden="true" />{{ isZh ? 'S3 对象 Shuffle' : 'S3 Object Shuffle' }}
            <i class="sc-sw sc-ideal" aria-hidden="true" />{{ isZh ? '理想线性 1/N' : 'Ideal 1/N' }}
          </template>
          <template v-else>
            <i class="sc-sw sc-s3" aria-hidden="true" />{{ isZh ? 'S3 GET 请求数' : 'S3 GET requests' }}
            <i class="sc-sw sc-direct" aria-hidden="true" />{{ isZh ? 'S3 PUT 请求数' : 'S3 PUT requests' }}
          </template>
        </span>
      </div>

      <svg
        :viewBox="`0 0 ${geo.W} ${geo.H}`"
        role="img"
        class="sc-plot"
        @pointerdown="ptr.onPointerdown"
        @pointermove="ptr.onPointermove"
        @pointerup="ptr.onPointerup"
        @pointercancel="ptr.onPointercancel"
        @click="ptr.onClick"
        :aria-label="
          isZh
            ? 'AWS Graviton4 S3 直读 SF1000 1 TB 从 4 节点扩展至 8 节点与 16 节点的耗时与 S3 Shuffle 请求扇出曲线。'
            : 'AWS Graviton4 direct-S3 SF1000 1 TB scaling curve and S3 shuffle request fan-out across 4, 8, and 16 nodes.'
        "
      >
        <rect
          v-for="(p, i) in pts"
          :key="'bg-' + p.nodes"
          :x="geo.X0 + i * geo.colW + 6"
          :y="geo.Y1"
          :width="geo.colW - 12"
          :height="geo.Y0 - geo.Y1"
          rx="5"
          :fill="selIdx === i ? 'var(--blog-fig-neutral)' : 'transparent'"
          :fill-opacity="selIdx === i ? 0.55 : 0"
        />

        <text class="bf-t-fg" :x="geo.X0" y="14" font-weight="600">
          {{
            view === 'total'
              ? isZh
                ? 'TPC-H SF1000（1 TB，S3 Standard 直读）22 题墙钟总耗时（秒，越低越快）'
                : 'TPC-H SF1000 (1 TB, direct S3 Standard) 22-query total wall time (seconds, lower is faster)'
              : view === 'q1'
                ? isZh
                  ? 'Q01（60 亿行 lineitem 扫描聚合）随节点数翻倍的墙钟耗时（秒）'
                  : 'Q01 (6B-row lineitem scan + aggregation) wall time across cluster sizes (seconds)'
                : isZh
                  ? 'S3 对象存储 Shuffle 全 22 题累计 PUT / GET 请求数（千次，总读取字节恒为 ~129 GiB）'
                  : 'S3 Shuffle 22-query PUT / GET requests (thousands; total read flat at ~129 GiB)'
          }}
        </text>

        <g v-for="t in yTicks" :key="'yt-' + t">
          <line
            :class="t === 0 ? 'bf-axis' : 'bf-grid'"
            :x1="geo.X0"
            :x2="geo.X1"
            :y1="geo.y(t)"
            :y2="geo.y(t)"
          />
          <text :x="geo.X0 - 7" :y="geo.y(t) + 4" text-anchor="end">
            {{ view === 'ops' ? `${t}k` : `${t}s` }}
          </text>
        </g>

        <!-- Ideal 1/N reference -->
        <polyline
          v-if="view !== 'ops'"
          :points="idealLine"
          fill="none"
          stroke="var(--blog-fig-muted)"
          stroke-width="1.5"
          stroke-dasharray="4 4"
        />

        <!-- Secondary line (S3 Object-Store Shuffle / S3 GET ops) -->
        <polyline
          :points="secondaryLine"
          fill="none"
          stroke="var(--blog-fig-orange)"
          stroke-width="2"
          :stroke-dasharray="view === 'ops' ? undefined : '5 3'"
        />

        <!-- Primary line (Direct TCP / S3 PUT ops) -->
        <polyline
          :points="primaryLine"
          fill="none"
          stroke="var(--blog-fig-blue)"
          stroke-width="2.4"
        />

        <g v-for="(p, i) in pts" :key="'pt-' + p.nodes">
          <circle
            :cx="geo.cx(i)"
            :cy="geo.y(secondaryVal(p))"
            :r="selIdx === i ? 5 : 4"
            fill="var(--blog-fig-orange)"
          />
          <text
            v-if="view !== 'q1'"
            class="bf-t-warn bf-halo"
            :x="geo.cx(i)"
            :y="geo.y(secondaryVal(p)) - 9"
            text-anchor="middle"
            font-size="10"
            font-weight="600"
          >
            {{ fmtLabel(secondaryVal(p)) }}
          </text>

          <circle
            :cx="geo.cx(i)"
            :cy="geo.y(primaryVal(p))"
            :r="selIdx === i ? 5.5 : 4.4"
            fill="var(--blog-fig-blue)"
          />
          <text
            class="bf-t-fg bf-halo"
            :x="geo.cx(i)"
            :y="geo.y(primaryVal(p)) + (view === 'q1' ? -9 : 15)"
            text-anchor="middle"
            font-size="10.5"
            font-weight="700"
          >
            {{ fmtLabel(primaryVal(p)) }}
          </text>

          <text
            :class="selIdx === i ? 'bf-t-fg' : ''"
            :x="geo.cx(i)"
            :y="geo.Y0 + 18"
            text-anchor="middle"
            :font-weight="selIdx === i ? '700' : '500'"
            :font-size="narrow ? 9.5 : 10.5"
          >
            {{ isZh ? p.labelZh : p.labelEn }}
          </text>
          <text
            :x="geo.cx(i)"
            :y="geo.Y0 + 33"
            text-anchor="middle"
            :font-size="narrow ? 8.5 : 9.5"
          >
            {{ isZh ? `${p.cores} 核 / ${p.memGib} GiB` : `${p.cores}c / ${p.memGib} GiB` }}
          </text>
        </g>
      </svg>

      <div class="blog-readout" aria-live="polite">
        <template v-if="isZh">
          <b>{{ sel.labelZh }}</b>
          <span class="m">（{{ sel.cores }} 核 / {{ sel.memGib }} GiB）· 直连 TCP 22 题总计 </span>
          <b style="color: var(--blog-fig-blue)">{{ sel.directTcpTotalS.toFixed(2) }}s</b>
          <span class="m">（中位数 {{ sel.directTcpMedianS.toFixed(2) }}s，{{ sel.totalSpeedup.toFixed(2) }}× 加速，落盘 {{ sel.directTcpSpillGib.toFixed(1) }} GiB） · S3 对象 Shuffle </span>
          <b style="color: var(--blog-fig-orange)">{{ sel.s3ShuffleTotalS.toFixed(2) }}s</b>
          <span class="m">（{{ (sel.s3PutOps / 1000).toFixed(1) }}k PUT / {{ (sel.s3GetOps / 1000).toFixed(1) }}k GET） · Q01 </span>
          <b>{{ sel.directTcpQ1S.toFixed(2) }}s</b>
          <br />
          <span class="m">{{ sel.noteZh }}</span>
        </template>
        <template v-else>
          <b>{{ sel.labelEn }}</b>
          <span class="m"> ({{ sel.cores }} cores / {{ sel.memGib }} GiB) · Direct TCP 22q total </span>
          <b style="color: var(--blog-fig-blue)">{{ sel.directTcpTotalS.toFixed(2) }}s</b>
          <span class="m"> (median {{ sel.directTcpMedianS.toFixed(2) }}s, {{ sel.totalSpeedup.toFixed(2) }}× speedup, {{ sel.directTcpSpillGib.toFixed(1) }} GiB spill) · S3 Object Shuffle </span>
          <b style="color: var(--blog-fig-orange)">{{ sel.s3ShuffleTotalS.toFixed(2) }}s</b>
          <span class="m"> ({{ (sel.s3PutOps / 1000).toFixed(1) }}k PUT / {{ (sel.s3GetOps / 1000).toFixed(1) }}k GET) · Q01 </span>
          <b>{{ sel.directTcpQ1S.toFixed(2) }}s</b>
          <br />
          <span class="m">{{ sel.noteEn }}</span>
        </template>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>

<style scoped>
.sc-plot {
  touch-action: pan-y;
  user-select: none;
  cursor: pointer;
}
.sc-legend {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  margin-left: auto;
  font-size: 12px;
}
.sc-sw {
  display: inline-block;
  width: 10px;
  height: 10px;
  border-radius: 2px;
}
.sc-direct {
  background: var(--blog-fig-blue);
  margin-left: 8px;
}
.sc-s3 {
  background: var(--blog-fig-orange);
  margin-left: 8px;
}
.sc-ideal {
  background: var(--blog-fig-muted);
  margin-left: 8px;
}
</style>
