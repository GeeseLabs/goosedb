<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, ref } from 'vue'
import {
  HOST_SPECS,
  MEASURED_SF20,
  QIDS,
  classifyQueryRegime,
  getModeAggregate,
  type AggregateHostMetrics,
  type HostKey,
  type QueryHostMetrics,
  type QueryId,
  type StorageMode,
} from './data/cloudWorkloadsSim'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const mode = ref<StorageMode>('goose')
const pinnedQid = ref<'ALL' | QueryId>('ALL')
const hoveredQid = ref<QueryId | null>(null)

const quickPicks: readonly ('ALL' | QueryId)[] = ['ALL', 'Q01', 'Q06', 'Q21', 'Q16']
const coreSegments = Array.from({ length: 16 }, (_, i) => i)

// Show hovered query live when exploring; fall back to pinned selection
const activeQid = computed<'ALL' | QueryId>(() => hoveredQid.value ?? pinnedQid.value)
const isAll = computed(() => activeQid.value === 'ALL')

const dataset = computed(() => MEASURED_SF20[mode.value])

const maxBarWall = computed(() => {
  let m = 0
  for (const q of QIDS) {
    const row = dataset.value[q]
    if (row.i4i.w > m) m = row.i4i.w
    if (row.i8g.w > m) m = row.i8g.w
  }
  return m || 1
})

interface HostCardView {
  key: HostKey
  name: string
  arch: string
  spec: string
  nicCap: number
  available: boolean
  mainWall: number
  cpuCs: number
  rxGiB: number
  gbps: number
  utilCores: number
  litCoreSegs: number
  utilPct: number
  nicPct: number
  deltaText: string
  isFastest: boolean
  isNicHot: boolean
}

const hostCards = computed<HostCardView[]>(() => {
  const agg = getModeAggregate(mode.value)
  const qRow = isAll.value ? null : dataset.value[activeQid.value as QueryId]

  const baseData: AggregateHostMetrics | QueryHostMetrics = isAll.value ? agg.i4i! : qRow!.i4i
  const baseW = isAll.value ? (baseData as AggregateHostMetrics).med : baseData.w
  const baseC = baseData.c

  // Find fastest wall time among available hosts for subtle winner LED
  let minWall = Infinity
  for (const spec of HOST_SPECS) {
    const d = isAll.value ? agg[spec.key] : qRow?.[spec.key] ?? null
    if (!d) continue
    const w = isAll.value ? (d as AggregateHostMetrics).med : d.w
    if (w < minWall) minWall = w
  }

  return HOST_SPECS.map((spec) => {
    const d = isAll.value ? agg[spec.key] : qRow?.[spec.key] ?? null
    if (!d) {
      return {
        key: spec.key,
        name: spec.name,
        arch: spec.arch,
        spec: isZh.value ? spec.specZh : spec.specEn,
        nicCap: spec.nicCap,
        available: false,
        mainWall: 0,
        cpuCs: 0,
        rxGiB: 0,
        gbps: 0,
        utilCores: 0,
        litCoreSegs: 0,
        utilPct: 0,
        nicPct: 0,
        deltaText: '',
        isFastest: false,
        isNicHot: false,
      }
    }
    const mainWall = isAll.value ? (d as AggregateHostMetrics).med : d.w
    const utilCores = isAll.value ? (d as AggregateHostMetrics).util : d.c / d.w
    const utilPct = Math.min(100, (utilCores / 4) * 100)
    const litCoreSegs = Math.max(1, Math.min(16, Math.round((utilCores / 4) * 16)))
    const nicPct = Math.min(100, (d.gbps / spec.nicCap) * 100)
    const sp = baseW / mainWall
    const cpuSave = Math.round((1 - d.c / baseC) * 100)
    const deltaText =
      spec.key === 'i4i'
        ? isAll.value
          ? isZh.value
            ? '中位基线'
            : 'Median base'
          : isZh.value
            ? '基线 1.00×'
            : 'Base 1.00×'
        : `${sp.toFixed(2)}× (${cpuSave >= 0 ? `-${cpuSave}` : `+${-cpuSave}`}% CPU)`

    return {
      key: spec.key,
      name: spec.name,
      arch: spec.arch,
      spec: isZh.value ? spec.specZh : spec.specEn,
      nicCap: spec.nicCap,
      available: true,
      mainWall,
      cpuCs: d.c,
      rxGiB: d.rx,
      gbps: d.gbps,
      utilCores,
      litCoreSegs,
      utilPct,
      nicPct,
      deltaText,
      isFastest: Math.abs(mainWall - minWall) < 0.005,
      isNicHot: nicPct >= 48,
    }
  })
})

const skylineItems = computed(() =>
  QIDS.map((qid) => {
    const row = dataset.value[qid]
    const h4 = Math.max(4, Math.round((row.i4i.w / maxBarWall.value) * 68))
    const h8 = Math.max(4, Math.round((row.i8g.w / maxBarWall.value) * 68))
    return {
      qid,
      shortNum: qid.slice(1),
      w4: row.i4i.w,
      w8: row.i8g.w,
      h4,
      h8,
      regime: classifyQueryRegime(mode.value, qid),
    }
  }),
)

const oledSummary = computed(() => {
  const zh = isZh.value
  if (isAll.value) {
    if (mode.value === 'goose') {
      return {
        kpis: [
          { k: 'REGIME', v: 'ROOFLINE CROSSOVER', cls: 'ok' },
          { k: 'CPU', v: '112.1 → 78.9 → 64.7 cs (-42.3%)', cls: '' },
          { k: 'WALL', v: '47.4 → 40.8 → 40.9 s', cls: '' },
        ],
        log: zh
          ? 'i7i 已跨入 S3 网卡顶棚：i8g 再省 17.9% CPU（仅 39.5% 核忙碌），受 10G 网卡上限约束总墙钟打平'
          : 'Crossed S3 NIC ceiling at i7i: i8g cuts CPU another 17.9% (39.5% busy) but plateaus on 10G NIC cap',
      }
    }
    if (mode.value === 'pq_adapt') {
      return {
        kpis: [
          { k: 'REGIME', v: 'COMPUTE RE-EXPOSED', cls: 'hot' },
          { k: 'CPU', v: '219.8 → 132.2 cs (-39.9%)', cls: '' },
          { k: 'MEDIAN', v: '4.63 → 3.77 s (+18.7%)', cls: 'ok' },
        ],
        log: zh
          ? '消除串行 RTT 后，ZSTD 与 Parquet 页面解码把负载推回算力侧，i8g 4 真物理核重新拉开领先'
          : 'With serial RTTs removed, heavier ZSTD/page decode shifts back to CPU, reopening i8g 4-core lead',
      }
    }
    return {
      kpis: [
        { k: 'REGIME', v: 'SERIAL S3 RTT MASKED', cls: 'err' },
        { k: 'MEDIAN', v: '19.69 / 19.07 / 19.44 s (<3.2%)', cls: 'warn' },
        { k: 'ACTIVE', v: '0.37–0.49 cores', cls: '' },
      ],
      log: zh
        ? '数百轮逐 RowGroup 串行 S3 RTT 掩盖了 1.73× 的跨代 CPU 差距，三代机器表现几乎重合'
        : 'Hundreds of per-RG serial S3 RTTs mask a 1.73× CPU gap across three hardware generations',
    }
  }

  const qid = activeQid.value as QueryId
  const reg = classifyQueryRegime(mode.value, qid)
  const row = dataset.value[qid]
  const d4 = row.i4i
  const d7 = row.i7i
  const d8 = row.i8g

  let regCls = 'ok'
  let log = ''
  if (reg === 'COMPUTE-BOUND' || reg === 'COMPUTE-DECODE') {
    regCls = 'hot'
    log = zh
      ? `${qid} 算力密集：i4i 活跃核 ${(d4.c / d4.w).toFixed(2)}/4 打满 2 物理核，换到 i8g 核秒降至 ${d8.c} cs，耗时缩至 ${d8.w} s`
      : `${qid} compute-bound: i4i saturates 2 cores (${(d4.c / d4.w).toFixed(2)}T); i8g's 4 physical cores cut wall time to ${d8.w} s`
  } else if (reg === 'NIC-BW-BOUND' && d7) {
    regCls = 'ok'
    log = zh
      ? `${qid} 网卡带宽受限：i8g 仅耗 ${d8.c} cs（${(d8.c / d8.w).toFixed(2)} 核忙碌），i7i 凭 12.5G 网卡跑出 ${d7.gbps} Gbps（${d7.w} s）快于 10G i8g（${d8.gbps} Gbps, ${d8.w} s）`
      : `${qid} NIC-bound: i8g uses only ${d8.c} cs (${(d8.c / d8.w).toFixed(2)} cores); i7i's 12.5G NIC hits ${d7.gbps} Gbps (${d7.w} s) ahead of 10G i8g (${d8.w} s)`
  } else if (reg === 'S3-RTT-FLOOR') {
    regCls = 'warn'
    log = zh
      ? `${qid} 仅读取 ${d8.rx} GiB：耗时固定在 ~${d8.w.toFixed(2)} s 的冷 S3 建连与首字节 RTT 地板上，与 CPU 无关`
      : `${qid} transfers only ${d8.rx} GiB: pinned at the ~${d8.w.toFixed(2)} s cold S3 RTT floor across every CPU`
  } else if (reg === 'MULTI-STAGE-TAIL') {
    regCls = 'warn'
    log = zh
      ? `${qid} 多阶段组合谓词选择率落在延迟列预取门限附近，仍触发二次按需拉取（待收口边界）`
      : `${qid} multi-stage predicate sits near the deferred-column prefetch boundary (remaining open edge)`
  } else {
    regCls = 'err'
    log = zh
      ? `${qid} 被逐 RowGroup 串行 S3 RTT 锁在 ~${d8.w.toFixed(1)} s，活跃 CPU 仅 ${(d8.c / d8.w).toFixed(2)} 核`
      : `${qid} pinned at ~${d8.w.toFixed(1)} s by serial per-RowGroup S3 RTTs (${(d8.c / d8.w).toFixed(2)} active cores)`
  }

  return {
    kpis: [
      { k: 'QUERY', v: qid, cls: '' },
      { k: 'REGIME', v: reg, cls: regCls },
      { k: 'i4i→i8g', v: `${d4.w.toFixed(2)}s → ${d8.w.toFixed(2)}s (${(d4.w / d8.w).toFixed(2)}×)`, cls: '' },
    ],
    log,
  }
})

function toggleQuery(qid: QueryId) {
  pinnedQid.value = pinnedQid.value === qid ? 'ALL' : qid
}

function selectQuickPick(pick: 'ALL' | QueryId) {
  pinnedQid.value = pick
  hoveredQid.value = null
}
</script>

<template>
  <figure class="blog-figure-wide">
    <div
      class="blog-widget"
      id="w-cross-machine-roofline"
      role="region"
      :aria-label="
        isZh
          ? '跨机型 TPC-H SF20 22 题屋顶线与瓶颈对账仪表台'
          : 'Cross-machine TPC-H SF20 22-query roofline and bottleneck telemetry explorer'
      "
    >
      <div class="blog-ctrl rf-toolbar">
        <span class="blog-seg" role="group" :aria-label="isZh ? '存储访问模式' : 'Storage access mode'">
          <button type="button" :aria-pressed="mode === 'goose'" @click="mode = 'goose'">
            {{ isZh ? '原生 .goose' : 'Native .goose' }}
          </button>
          <button type="button" :aria-pressed="mode === 'pq_adapt'" @click="mode = 'pq_adapt'">
            {{ isZh ? 'Parquet (25% 熔断)' : 'Parquet (25% Bailout)' }}
          </button>
          <button type="button" :aria-pressed="mode === 'pq_serial'" @click="mode = 'pq_serial'">
            {{ isZh ? '⚡ Parquet (串行 RTT)' : '⚡ Parquet (Serial RTT)' }}
          </button>
        </span>

        <span class="blog-seg" role="group" :aria-label="isZh ? '典型查询快选' : 'Spotlight queries'">
          <button
            v-for="pick in quickPicks"
            :key="pick"
            type="button"
            :aria-pressed="pinnedQid === pick"
            @click="selectQuickPick(pick)"
          >
            {{ pick === 'ALL' ? (isZh ? '22 题总览' : 'All 22') : pick }}
          </button>
        </span>
      </div>

      <!-- 3-Host Hairline Instrument Deck -->
      <div class="rf-hosts">
        <div v-for="host in hostCards" :key="host.key" :class="['rf-host', { fastest: host.isFastest }]">
          <div class="rf-host-top">
            <div>
              <div class="rf-host-name">{{ host.name }}</div>
              <div class="rf-host-spec">{{ host.arch }} · {{ host.spec }}</div>
            </div>
            <span class="blog-led">
              <i
                :class="[
                  'blog-led-dot',
                  !host.available ? 'warn' : host.isFastest ? 'hot' : '',
                ]"
              />
              <span>
                {{
                  !host.available
                    ? 'N/A'
                    : host.isFastest
                      ? isZh
                        ? '最快'
                        : 'FASTEST'
                      : isAll
                        ? 'MED'
                        : activeQid
                }}
              </span>
            </span>
          </div>

          <template v-if="host.available">
            <div class="rf-host-hero">
              <span class="rf-wall">{{ host.mainWall.toFixed(2) }} s</span>
              <span :class="['rf-delta', { base: host.key === 'i4i' }]">{{ host.deltaText }}</span>
            </div>

            <!-- 16-Segment Core-Parallelism Meter -->
            <div class="rf-meter">
              <div class="rf-meter-lbl">
                <span>CPU {{ host.cpuCs.toFixed(2) }} cs</span>
                <span>{{ host.utilCores.toFixed(2) }} / 4c ({{ Math.round(host.utilPct) }}%)</span>
              </div>
              <div class="rf-core-segs" :aria-label="`CPU utilization ${Math.round(host.utilPct)}%`">
                <i
                  v-for="s in coreSegments"
                  :key="host.key + '-c-' + s"
                  :class="['rf-cseg', { on: s < host.litCoreSegs, hot: host.utilPct >= 75 && s < host.litCoreSegs }]"
                />
              </div>
            </div>

            <!-- Virtual NIC Bandwidth Gauge -->
            <div class="rf-meter">
              <div class="rf-meter-lbl">
                <span>NIC {{ host.gbps.toFixed(2) }} Gbps</span>
                <span>{{ host.rxGiB.toFixed(2) }} GiB / {{ host.nicCap }}G</span>
              </div>
              <div class="rf-nic-track">
                <div
                  :class="['rf-nic-fill', { hot: host.isNicHot }]"
                  :style="{ width: `${host.nicPct}%` }"
                />
              </div>
            </div>
          </template>

          <div v-else class="rf-empty">
            {{
              isZh
                ? '自适应 Parquet 在双极代表机型（i4i vs i8g）上完成 22 题全量对拍验真。'
                : 'Adaptive Parquet verified end-to-end on endpoint hosts (i4i vs. i8g).'
            }}
          </div>
        </div>
      </div>

      <!-- 22-Query Paired Skyline (HTML/CSS Grid, zero stretched SVG text) -->
      <div class="rf-skyline-box">
        <div class="rf-sky-head">
          <span class="rf-sky-title">
            {{
              isZh
                ? '悬停预览或点击锁定任意 Q01–Q22：i4i（灰）vs. i8g（蓝 / 选中橙）'
                : 'Hover to inspect or click to pin Q01–Q22: i4i (slate) vs. i8g (blue / active orange)'
            }}
          </span>
          <span class="rf-sky-status">
            <template v-if="isAll">
              {{ isZh ? '当前：22 题中位数 / 总计' : 'Showing: 22-query median & totals' }}
            </template>
            <template v-else>
              {{ isZh ? `焦点：${activeQid}` : `Focus: ${activeQid}` }}
              <span v-if="pinnedQid !== 'ALL' && !hoveredQid"> · {{ isZh ? '已锁定' : 'pinned' }}</span>
            </template>
          </span>
        </div>

        <div class="rf-sky-bars" @mouseleave="hoveredQid = null">
          <button
            v-for="item in skylineItems"
            :key="item.qid"
            type="button"
            class="rf-qcol"
            :aria-pressed="pinnedQid === item.qid"
            :data-active="activeQid === item.qid"
            :title="`${item.qid}: i4i ${item.w4.toFixed(2)}s vs i8g ${item.w8.toFixed(2)}s`"
            @mouseenter="hoveredQid = item.qid"
            @focus="hoveredQid = item.qid"
            @blur="hoveredQid = null"
            @click="toggleQuery(item.qid)"
          >
            <span class="rf-qpair">
              <span class="rf-qb qb-i4i" :style="{ height: `${item.h4}px` }" />
              <span class="rf-qb qb-i8g" :style="{ height: `${item.h8}px` }" />
            </span>
            <span class="rf-qlbl">{{ item.shortNum }}</span>
          </button>
        </div>
      </div>

      <div class="blog-oled" aria-live="polite">
        <span class="blog-oled-kpis">
          <span v-for="kpi in oledSummary.kpis" :key="kpi.k" class="rf-oled-item">
            <span class="k">{{ kpi.k }}</span>
            <strong :class="kpi.cls">{{ kpi.v }}</strong>
          </span>
        </span>
        <span class="blog-oled-log">{{ oledSummary.log }}</span>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>

<style scoped>
.rf-toolbar {
  justify-content: space-between;
  margin-bottom: 12px;
}

.rf-hosts {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  border: 1px solid var(--blog-fig-rule);
  border-radius: var(--gl-radius-sm);
  background: var(--blog-fig-card);
  overflow: hidden;
  margin-bottom: 12px;
}

@media (max-width: 760px) {
  .rf-hosts {
    grid-template-columns: 1fr;
  }
}

.rf-host {
  padding: 13px 14px;
  display: flex;
  flex-direction: column;
  gap: 9px;
}

.rf-host + .rf-host {
  border-left: 1px solid var(--blog-fig-rule);
}

@media (max-width: 760px) {
  .rf-host + .rf-host {
    border-left: 0;
    border-top: 1px solid var(--blog-fig-rule);
  }
}

.rf-host-top {
  display: flex;
  justify-content: space-between;
  align-items: flex-start;
  gap: 6px;
  min-height: 44px;
}

@media (max-width: 760px) {
  .rf-host-top {
    min-height: 0;
  }
}

.rf-oled-item {
  display: inline-flex;
  align-items: baseline;
  gap: 5px;
}

.rf-host-name {
  font: 700 12.5px/1.2 var(--font-mono);
  color: var(--blog-fig-fg);
}

.rf-host-spec {
  margin-top: 2px;
  font: 500 10.5px/1.25 var(--font-mono);
  color: var(--blog-fig-muted);
}

.rf-host-hero {
  display: flex;
  justify-content: space-between;
  align-items: baseline;
  gap: 8px;
}

.rf-wall {
  font: 700 20px/1.1 var(--font-mono);
  font-variant-numeric: tabular-nums;
  color: var(--blog-fig-fg);
}

.rf-delta {
  font: 600 10.5px/1.1 var(--font-mono);
  font-variant-numeric: tabular-nums;
  padding: 2px 6px;
  border-radius: 3px;
  background: var(--gl-teal-soft);
  color: var(--gl-teal);
  white-space: nowrap;
}

.rf-delta.base {
  background: var(--blog-fig-neutral);
  color: var(--blog-fig-muted);
}

.rf-meter {
  display: flex;
  flex-direction: column;
  gap: 4px;
}

.rf-meter-lbl {
  display: flex;
  justify-content: space-between;
  gap: 6px;
  font: 500 10.5px/1.2 var(--font-mono);
  font-variant-numeric: tabular-nums;
  color: var(--blog-fig-muted);
}

.rf-core-segs {
  display: grid;
  grid-template-columns: repeat(16, minmax(0, 1fr));
  gap: 2px;
}

.rf-cseg {
  display: block;
  height: 8px;
  border-radius: 1px;
  background: var(--blog-fig-neutral);
  transition: background-color 150ms var(--gl-ease-swiss);
}

.rf-cseg.on {
  background: var(--blog-fig-blue);
}

.rf-cseg.hot {
  background: var(--blog-fig-orange);
}

.rf-nic-track {
  height: 8px;
  background: var(--blog-fig-bg);
  border: 1px solid var(--blog-fig-rule);
  border-radius: 2px;
  overflow: hidden;
}

.rf-nic-fill {
  height: 100%;
  background: var(--gl-teal);
  transition: width 180ms var(--gl-ease-swiss), background-color 180ms var(--gl-ease-swiss);
}

.rf-nic-fill.hot {
  background: var(--gl-brand-orange);
}

.rf-empty {
  margin: auto 0;
  padding: 14px 0;
  font: 500 11.5px/1.45 var(--font-mono);
  color: var(--blog-fig-muted);
}

/* 22-Query Paired Skyline */
.rf-skyline-box {
  border: 1px solid var(--blog-fig-rule);
  border-radius: var(--gl-radius-sm);
  background: var(--blog-fig-card);
  padding: 10px 10px 8px;
}

.rf-sky-head {
  display: flex;
  justify-content: space-between;
  align-items: center;
  flex-wrap: wrap;
  gap: 6px 12px;
  margin-bottom: 8px;
  font: 500 11px/1.3 var(--font-mono);
  color: var(--blog-fig-muted);
}

.rf-sky-status {
  color: var(--blog-fig-fg);
  font-weight: 600;
}

.rf-sky-bars {
  display: grid;
  grid-template-columns: repeat(22, minmax(0, 1fr));
  gap: 3px;
  align-items: end;
}

@media (max-width: 640px) {
  .rf-sky-bars {
    grid-template-columns: repeat(11, minmax(0, 1fr));
    row-gap: 10px;
  }
}

.rf-qcol {
  appearance: none;
  background: transparent;
  border: 0;
  padding: 2px 0 0;
  margin: 0;
  cursor: pointer;
  display: flex;
  flex-direction: column;
  align-items: center;
  justify-content: flex-end;
  height: 92px;
  gap: 4px;
  border-radius: 2px;
  touch-action: manipulation;
  -webkit-tap-highlight-color: transparent;
}

@media (hover: hover) {
  .rf-qcol:hover {
    background: var(--blog-fig-neutral);
  }
}

.rf-qpair {
  width: 100%;
  flex: 1;
  display: flex;
  align-items: flex-end;
  justify-content: center;
  gap: 1.5px;
  border-bottom: 1px solid var(--blog-fig-rule);
  padding: 0 1px;
}

.rf-qb {
  flex: 1;
  min-height: 3px;
  border-radius: 1px 1px 0 0;
  transition: height 160ms var(--gl-ease-swiss), background-color 140ms var(--gl-ease-swiss);
}

.qb-i4i {
  background: var(--blog-fig-slate);
  opacity: 0.72;
}

.qb-i8g {
  background: var(--blog-fig-blue);
}

.rf-qcol[data-active='true'] .rf-qpair,
.rf-qcol[aria-pressed='true'] .rf-qpair {
  border-bottom: 2px solid var(--gl-brand-orange);
}

.rf-qcol[data-active='true'] .qb-i8g,
.rf-qcol[aria-pressed='true'] .qb-i8g {
  background: var(--gl-brand-orange);
}

.rf-qlbl {
  font: 500 9.5px/1 var(--font-mono);
  font-variant-numeric: tabular-nums;
  color: var(--blog-fig-muted);
}

.rf-qcol[data-active='true'] .rf-qlbl,
.rf-qcol[aria-pressed='true'] .rf-qlbl {
  color: var(--gl-accent-text);
  font-weight: 700;
}

@media (prefers-reduced-motion: reduce) {
  .rf-cseg,
  .rf-nic-fill,
  .rf-qb {
    transition: none;
  }
}
</style>
