<!--
  Copyright 2026 GooseDB Developers
  Licensed under the Apache License, Version 2.0
-->
<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, ref } from 'vue'
import {
  ATHENA_120DPU,
  ATHENA_TRINO,
  TRACK1_HOT_NVME_CLUSTER,
  TRACK1_HOT_NVME_SUITES,
  TRACK2_COLD480_SUMMARY,
} from '../../scaleoutData'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

type ViewMode = 'wall' | 'cost' | 's3'
const view = ref<ViewMode>('wall')

interface BarItem {
  id: string
  labelEn: string
  labelZh: string
  subEn: string
  subZh: string
  val: number
  text: string
  badgeEn: string
  badgeZh: string
  tone: 'accent' | 'teal' | 'blue' | 'muted'
}

const bars = computed<BarItem[]>(() => {
  if (view.value === 'wall') {
    return [
      {
        id: 'hot-mix',
        labelEn: 'GooseDB 160c · Hot NVMe (.goose H + PQ DS)',
        labelZh: 'GooseDB 160 核 · 热 NVMe（.goose H + Parquet DS）',
        subEn: '20× m8gd.2xl + coord · --result-cache-bytes 0 · 119/121 vs DuckDB · 120/121 vs Trino',
        subZh: '20× m8gd.2xl + Coord · 关闭结果缓存 · 119/121 胜 DuckDB · 120/121 胜 Trino',
        val: TRACK1_HOT_NVME_CLUSTER.hot121MixWallS,
        text: '373.1 s (6.2 min)',
        badgeEn: '3.59× / 5.69×',
        badgeZh: '快 3.59× / 5.69×',
        tone: 'accent',
      },
      {
        id: 'hot-pq',
        labelEn: 'GooseDB 160c · Hot NVMe (All Parquet)',
        labelZh: 'GooseDB 160 核 · 热 NVMe（全 Parquet）',
        subEn: '20× m8gd.2xl + coord · --result-cache-bytes 0 · 119/121 vs DuckDB · 120/121 vs Trino',
        subZh: '20× m8gd.2xl + Coord · 关闭结果缓存 · 119/121 胜 DuckDB · 120/121 胜 Trino',
        val: TRACK1_HOT_NVME_CLUSTER.hot121PqWallS,
        text: '413.9 s (6.9 min)',
        badgeEn: '3.24× / 5.13×',
        badgeZh: '快 3.24× / 5.13×',
        tone: 'accent',
      },
      {
        id: 'coldfill-pq',
        labelEn: 'GooseDB 160c · Pass 1 Cold Fill (Parquet)',
        labelZh: 'GooseDB 160 核 · 首轮冷填充（全 Parquet）',
        subEn: 'Same 20× m8gd.2xl cluster · fills NVMe during Pass 1 · 118/121 vs DuckDB',
        subZh: '同套 20× m8gd.2xl 集群 · 首轮边读边填 NVMe · 118/121 胜 DuckDB',
        val: TRACK1_HOT_NVME_CLUSTER.coldFill121PqWallS,
        text: '475.8 s (7.9 min)',
        badgeEn: '2.82× / 4.47×',
        badgeZh: '快 2.82× / 4.47×',
        tone: 'teal',
      },
      {
        id: 'cold480',
        labelEn: 'GooseDB 480c · Pure Cold S3 (Parquet, cache=0)',
        labelZh: 'GooseDB 480 核 · 纯冷 S3（无 NVMe，cache=0）',
        subEn: '15× m8g.8xl + coord (1:1 matched) · 119/121 vs DuckDB · 120/121 vs Trino',
        subZh: '15× m8g.8xl + Coord（1:1 同核）· 119/121 胜 DuckDB · 120/121 胜 Trino',
        val: TRACK2_COLD480_SUMMARY.total121WallS,
        text: '490.3 s (8.2 min)',
        badgeEn: '2.73× / 4.33×',
        badgeZh: '快 2.73× / 4.33×',
        tone: 'blue',
      },
      {
        id: 'athena-duck',
        labelEn: 'Amazon Athena DuckDB Scales (120 DPU / 480c)',
        labelZh: 'Amazon Athena DuckDB Scales（120 DPU / 480 核）',
        subEn: 'Stateless cold S3 · 29.22 DPU-h billed ($0.35/DPU-hr)',
        subZh: '无状态每次冷读 S3 · 计费 29.22 DPU-h（$0.35/DPU-hr）',
        val: ATHENA_120DPU.total121WallS,
        text: '1,340.0 s (22.3 min)',
        badgeEn: '1.00× DuckDB',
        badgeZh: '1.00× DuckDB',
        tone: 'muted',
      },
      {
        id: 'athena-trino',
        labelEn: 'Amazon Athena Engine v3 (Classic Trino)',
        labelZh: 'Amazon Athena Engine v3（经典 Trino）',
        subEn: 'Serverless $5/TB · 2,714.8 GiB scanned across 121 queries',
        subZh: '无服务器 $5/TB · 全套 121 题扫描 2,714.8 GiB',
        val: ATHENA_TRINO.total121WallS,
        text: '2,124.6 s (35.4 min)',
        badgeEn: '1.00× Trino',
        badgeZh: '1.00× Trino',
        tone: 'muted',
      },
    ]
  }
  if (view.value === 'cost') {
    return [
      {
        id: 'hot-mix',
        labelEn: 'GooseDB 160c · Hot NVMe (.goose H + PQ DS)',
        labelZh: 'GooseDB 160 核 · 热 NVMe（.goose H + Parquet DS）',
        subEn: '$9.46/hr OD incl. Coord · breaks the $1 mark',
        subZh: '$9.46/hr 按需含 Coord · 跌破 1 美元',
        val: TRACK1_HOT_NVME_CLUSTER.hot121MixCostUsd,
        text: '$0.98',
        badgeEn: '10.4× / 13.5×',
        badgeZh: '省 10.4× / 13.5×',
        tone: 'accent',
      },
      {
        id: 'hot-pq',
        labelEn: 'GooseDB 160c · Hot NVMe (All Parquet)',
        labelZh: 'GooseDB 160 核 · 热 NVMe（全 Parquet）',
        subEn: '$9.46/hr OD incl. Coord · --result-cache-bytes 0',
        subZh: '$9.46/hr 按需含 Coord · 关闭结果缓存',
        val: TRACK1_HOT_NVME_CLUSTER.hot121PqCostUsd,
        text: '$1.09',
        badgeEn: '9.4× / 12.2×',
        badgeZh: '省 9.4× / 12.2×',
        tone: 'accent',
      },
      {
        id: 'coldfill-pq',
        labelEn: 'GooseDB 160c · Pass 1 Cold Fill (Parquet)',
        labelZh: 'GooseDB 160 核 · 首轮冷填充（全 Parquet）',
        subEn: '$9.46/hr OD incl. Coord · cold NVMe pass',
        subZh: '$9.46/hr 按需含 Coord · 首轮冷填充',
        val: TRACK1_HOT_NVME_CLUSTER.coldFill121PqCostUsd,
        text: '$1.25',
        badgeEn: '8.2× / 10.6×',
        badgeZh: '省 8.2× / 10.6×',
        tone: 'teal',
      },
      {
        id: 'cold480',
        labelEn: 'GooseDB 480c · Pure Cold S3 (Parquet, cache=0)',
        labelZh: 'GooseDB 480 核 · 纯冷 S3（无 NVMe，cache=0）',
        subEn: '$22.27/hr OD incl. 16c Coord · 480c matched',
        subZh: '$22.27/hr 按需含 16 核 Coord · 480 核同核',
        val: TRACK2_COLD480_SUMMARY.total121CostUsd,
        text: '$3.03',
        badgeEn: '3.4× / 4.4×',
        badgeZh: '省 3.4× / 4.4×',
        tone: 'blue',
      },
      {
        id: 'athena-duck',
        labelEn: 'Amazon Athena DuckDB Scales (120 DPU)',
        labelZh: 'Amazon Athena DuckDB Scales（120 DPU）',
        subEn: '29.22 DPU-h × $0.35/DPU-hr · zero idle cost',
        subZh: '29.22 DPU-h × $0.35/DPU-hr · 闲置零费用',
        val: ATHENA_120DPU.total121CostUsd,
        text: '$10.23',
        badgeEn: '1.00× DuckDB',
        badgeZh: '1.00× DuckDB',
        tone: 'muted',
      },
      {
        id: 'athena-trino',
        labelEn: 'Amazon Athena Engine v3 (Classic Trino)',
        labelZh: 'Amazon Athena Engine v3（经典 Trino）',
        subEn: '2,714.8 GiB scanned × $5/TB · zero idle cost',
        subZh: '扫描 2,714.8 GiB × $5/TB · 闲置零费用',
        val: ATHENA_TRINO.total121CostUsd,
        text: '$13.26',
        badgeEn: '1.00× Trino',
        badgeZh: '1.00× Trino',
        tone: 'muted',
      },
    ]
  }
  return []
})

const maxBar = computed(() => Math.max(...bars.value.map((b) => b.val), 1))
</script>

<template>
  <figure class="blog-figure-wide">
    <div class="blog-widget" id="w-sf1000-athena-compare">
      <div class="blog-ctrl">
        <div class="blog-seg" role="group" :aria-label="isZh ? '指标视图' : 'Metric view'">
          <button type="button" :aria-pressed="view === 'wall'" @click="view = 'wall'">
            {{ isZh ? '121 题总耗时' : '121Q Wall Time' }}
          </button>
          <button type="button" :aria-pressed="view === 'cost'" @click="view = 'cost'">
            {{ isZh ? '按需算力费用' : 'Compute Cost ($)' }}
          </button>
          <button type="button" :aria-pressed="view === 's3'" @click="view = 's3'">
            {{ isZh ? 'S3 网卡入流量降幅' : 'S3 NIC Ingress Drop' }}
          </button>
        </div>
        <span class="sa-meta">{{ isZh ? 'SF1000（1 TB）· 单提交 03e7a275 · 越低越好' : 'SF1000 (1 TB) · Commit 03e7a275 · Lower is better' }}</span>
      </div>

      <div v-if="view !== 's3'" class="sa-bars">
        <div v-for="b in bars" :key="b.id" class="sa-row">
          <div class="sa-row-top">
            <div>
              <strong>{{ isZh ? b.labelZh : b.labelEn }}</strong>
              <span class="sa-sub">{{ isZh ? b.subZh : b.subEn }}</span>
            </div>
            <div class="sa-val">
              <span>{{ b.text }}</span>
              <em :class="`tone-${b.tone}`">{{ isZh ? b.badgeZh : b.badgeEn }}</em>
            </div>
          </div>
          <div class="sa-track">
            <div
              class="sa-fill"
              :class="`tone-${b.tone}`"
              :style="{ width: `${Math.max(6, (b.val / maxBar) * 100)}%` }"
            />
          </div>
        </div>
      </div>

      <div v-else class="sa-bars">
        <div v-for="s in TRACK1_HOT_NVME_SUITES" :key="s.id" class="sa-row">
          <div class="sa-row-top">
            <div>
              <strong>{{ isZh ? s.suiteZh : s.suiteEn }}</strong>
              <span class="sa-sub">
                {{
                  isZh
                    ? `同套 20× m8gd.2xlarge 网卡实测（RX − Shuffle TX）· Pass 1 → Pass 2`
                    : `Same 20× m8gd.2xlarge cluster (/proc/net/dev RX − shuffle TX) · Pass 1 → Pass 2`
                }}
              </span>
            </div>
            <div class="sa-val">
              <span>{{ s.coldS3IngressGib.toFixed(1) }} → {{ s.hotS3IngressGib.toFixed(1) }} GiB</span>
              <em class="tone-accent">−{{ s.s3IngressDropPct.toFixed(1) }}%</em>
            </div>
          </div>
          <div class="sa-dual-tracks">
            <div class="sa-track">
              <div class="sa-fill tone-muted" :style="{ width: `${(s.coldS3IngressGib / 240) * 100}%` }" />
            </div>
            <div class="sa-track">
              <div class="sa-fill tone-accent" :style="{ width: `${Math.max(4, (s.hotS3IngressGib / 240) * 100)}%` }" />
            </div>
          </div>
        </div>
      </div>

      <div class="blog-readout" aria-live="polite">
        <template v-if="view === 'wall'">
          <template v-if="isZh">
            <b>倍率读法：</b>标签内左侧为对比 Athena DuckDB（120 DPU），右侧为对比 Athena Engine v3（Trino）。全部 GooseDB 成绩均来自单提交 <code>03e7a275</code>，热 NVMe 显式设置 <code>--result-cache-bytes 0</code>。
          </template>
          <template v-else>
            <b>Reading the ratios:</b> Left ratio compares against Athena DuckDB (120 DPU); right ratio compares against Athena Engine v3 (Trino). All GooseDB rows come from single commit <code>03e7a275</code> with <code>--result-cache-bytes 0</code> on Hot NVMe.
          </template>
        </template>
        <template v-else-if="view === 'cost'">
          <template v-if="isZh">
            <b>计费口径：</b>GooseDB 按 AWS <code>us-east-1</code> 按需公开单价（含 Coordinator）× 121 题实测墙钟折算；Athena DuckDB 按 <code>$0.35/DPU-hr</code>、Trino 按 <code>$5/TB</code> 扫描结算，查询间隙零闲置费。
          </template>
          <template v-else>
            <b>Billing basis:</b> GooseDB multiplies AWS <code>us-east-1</code> On-Demand rates (Coordinator included) by 121-query wall clock; Athena DuckDB bills <code>$0.35/DPU-hr</code> and Trino bills <code>$5/TB</code> scanned, both with zero idle charge.
          </template>
        </template>
        <template v-else>
          <template v-if="isZh">
            <b>验证方式：</b>在全部 20 台 Worker 上直接读取 <code>/proc/net/dev</code> 网卡接收字节并扣除节点间 Shuffle 发送字节，实测本地 NVMe 块缓存将 S3 入流量压低 <b>78.3%–92.0%</b>（结果缓存关闭）。
          </template>
          <template v-else>
            <b>Verification:</b> S3 ingress is measured across all 20 workers as <code>/proc/net/dev</code> RX minus inter-node shuffle TX, cutting S3 traffic by <b>78.3%–92.0%</b> with <code>--result-cache-bytes 0</code>.
          </template>
        </template>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>

<style scoped>
.sa-meta {
  margin-left: auto;
  font-family: var(--vp-font-family-mono);
  font-size: 11.5px;
  color: var(--vp-c-text-2);
}

.sa-bars {
  display: flex;
  flex-direction: column;
  gap: 13px;
  padding: 6px 2px 10px;
}

.sa-row {
  display: flex;
  flex-direction: column;
  gap: 6px;
}

.sa-row-top {
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  align-items: baseline;
  gap: 6px 12px;
}

.sa-row-top strong {
  display: block;
  font-size: 13px;
  font-weight: 600;
  color: var(--vp-c-text-1);
}

.sa-sub {
  display: block;
  font-size: 11.5px;
  color: var(--vp-c-text-2);
}

.sa-val {
  display: inline-flex;
  align-items: center;
  gap: 8px;
  font-family: var(--vp-font-family-mono);
  font-size: 12.5px;
  font-weight: 600;
  color: var(--vp-c-text-1);
  font-variant-numeric: tabular-nums;
}

.sa-val em {
  font-style: normal;
  font-size: 11px;
  padding: 2px 7px;
  border-radius: 4px;
  background: var(--vp-c-bg-soft);
  color: var(--vp-c-text-2);
}

.sa-val em.tone-accent {
  background: rgba(255, 92, 0, 0.14);
  color: #d94b00;
}

:global(.dark) .sa-val em.tone-accent {
  color: #ff8c4c;
}

.sa-val em.tone-teal {
  background: rgba(13, 148, 136, 0.14);
  color: #0f766e;
}

:global(.dark) .sa-val em.tone-teal {
  color: #2dd4bf;
}

.sa-val em.tone-blue {
  background: rgba(37, 99, 235, 0.14);
  color: #1d4ed8;
}

:global(.dark) .sa-val em.tone-blue {
  color: #60a5fa;
}

.sa-track {
  height: 10px;
  background: var(--vp-c-bg-soft);
  border-radius: 3px;
  overflow: hidden;
}

.sa-dual-tracks {
  display: flex;
  flex-direction: column;
  gap: 4px;
}

.sa-fill {
  height: 100%;
  border-radius: 3px;
  transition: width 260ms ease;
}

.sa-fill.tone-accent { background: var(--blog-fig-orange, #ff5c00); }
.sa-fill.tone-teal { background: #0d9488; }
.sa-fill.tone-blue { background: var(--blog-fig-blue, #2563eb); }
.sa-fill.tone-muted { background: var(--blog-fig-muted, #94a3b8); opacity: 0.6; }
</style>
