<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, ref } from 'vue'
import { MEMO_RULE_ROWS, MEMO_SUITE_ROWS } from './data/compilerSubData'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const view = ref<'rules' | 'suites'>('rules')
const maxRuleMs = 200
</script>

<template>
  <figure class="blog-figure-wide">
    <div class="blog-widget" id="w-compiler-memo-bench">
      <div class="blog-ctrl">
        <div class="blog-seg" role="group" :aria-label="isZh ? '视图选择' : 'View selector'">
          <button type="button" :aria-pressed="view === 'rules'" @click="view = 'rules'">
            {{ isZh ? '按规则分拆 (TPC-DS 99Q)' : 'Per-rule (TPC-DS 99Q)' }}
          </button>
          <button type="button" :aria-pressed="view === 'suites'" @click="view = 'suites'">
            {{ isZh ? '套件与 20 层菱形 CTE' : 'Suites & 20-layer Diamond CTEs' }}
          </button>
        </div>
        <div class="cs-kpis">
          <span><b>-23.3%</b> {{ isZh ? '总编译' : 'compile' }}</span>
          <span><b>-32.8%</b> {{ isZh ? '堆分配 (-429 MiB)' : 'allocs (-429 MiB)' }}</span>
          <span><b>84.7%</b> {{ isZh ? '驻留命中' : 'intern hit' }}</span>
        </div>
      </div>

      <svg
        v-if="view === 'rules'"
        viewBox="0 0 680 236"
        role="img"
        class="cs-svg"
        :aria-label="isZh ? 'PlanMemo 前后各优化规则耗时对比' : 'Per-rule compile latency before and after PlanMemo'"
      >
        <g v-for="t in [0, 50, 100, 150, 200]" :key="t">
          <line
            :x1="176 + (t / maxRuleMs) * 336"
            y1="10"
            :x2="176 + (t / maxRuleMs) * 336"
            y2="212"
            stroke="var(--blog-fig-rule)"
            stroke-dasharray="2,3"
          />
          <text
            :x="176 + (t / maxRuleMs) * 336"
            y="228"
            text-anchor="middle"
            font-size="10"
            fill="var(--blog-fig-muted)"
            class="cs-mono"
          >
            {{ t }} ms
          </text>
        </g>

        <g v-for="(r, i) in MEMO_RULE_ROWS" :key="r.rule" :transform="`translate(0, ${14 + i * 24.5})`">
          <text x="166" y="13" text-anchor="end" font-size="11" class="bf-t-fg cs-mono">
            {{ r.rule }}
          </text>
          <rect
            x="176"
            y="1"
            :width="(r.beforeMs / maxRuleMs) * 336"
            height="8"
            rx="2"
            fill="var(--blog-fig-muted)"
            fill-opacity="0.45"
          />
          <rect
            x="176"
            y="10"
            :width="(r.afterMs / maxRuleMs) * 336"
            height="8"
            rx="2"
            fill="var(--blog-fig-orange)"
          />
          <text x="524" y="13" font-size="10.5" fill="var(--blog-fig-muted)" class="cs-mono">
            {{ r.beforeMs.toFixed(1) }} → {{ r.afterMs.toFixed(1) }}
          </text>
          <text x="670" y="13" text-anchor="end" font-size="10.5" font-weight="700" fill="var(--flow-s3)" class="cs-mono">
            {{ r.deltaPct.toFixed(1) }}%
          </text>
        </g>
      </svg>

      <svg
        v-else
        viewBox="0 0 680 184"
        role="img"
        class="cs-svg"
        :aria-label="isZh ? 'PlanMemo 在 TPC-DS 与菱形 CTE 上的耗时对比' : 'PlanMemo compile time across TPC-DS and diamond CTEs'"
      >
        <g v-for="(r, i) in MEMO_SUITE_ROWS" :key="r.labelEn" :transform="`translate(0, ${14 + i * 33})`">
          <text x="192" y="16" text-anchor="end" font-size="11" class="bf-t-fg">
            {{ isZh ? r.labelZh : r.labelEn }}
          </text>
          <rect x="204" y="2" width="248" height="9" rx="2" fill="var(--blog-fig-muted)" fill-opacity="0.42" />
          <rect
            x="204"
            y="13"
            :width="Math.max(8, (r.afterNum / r.beforeNum) * 248)"
            height="9"
            rx="2"
            fill="var(--blog-fig-orange)"
          />
          <text x="462" y="16" font-size="10.5" fill="var(--blog-fig-muted)" class="cs-mono">
            {{ r.before }} → {{ r.after }}
          </text>
          <text x="670" y="16" text-anchor="end" font-size="10.5" font-weight="700" fill="var(--flow-s3)" class="cs-mono">
            {{ r.delta }}
          </text>
        </g>
      </svg>

      <div class="blog-readout" aria-live="polite">
        <span class="cs-leg"><i style="background: var(--blog-fig-muted); opacity: 0.5" /> {{ isZh ? '引入前' : 'Before' }}</span>
        <span class="cs-leg"><i style="background: var(--blog-fig-orange)" /> {{ isZh ? '引入 PlanMemo 后' : 'After PlanMemo' }}</span>
        <span class="m"> · {{ isZh ? 'release 构建，4 节点配置，5 轮中位数；物理规划透传命中率 100% / 97.9%（debug 剖析）' : 'release build, 4-worker config, median of 5 runs; warm-memo physical passthrough hits 100% / 97.9% (debug profile)' }}</span>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>

<style scoped>
.cs-svg {
  width: 100%;
  height: auto;
  display: block;
  font-family: var(--font-sans);
}
.cs-mono {
  font-family: var(--vp-font-family-mono);
}
.cs-kpis {
  margin-left: auto;
  display: flex;
  flex-wrap: wrap;
  gap: 10px;
  font-size: 11.5px;
  color: var(--blog-fig-muted);
}
.cs-kpis b {
  color: var(--blog-fig-orange);
  font-family: var(--vp-font-family-mono);
}
.cs-leg {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  margin-right: 10px;
  font-size: 11.5px;
}
.cs-leg i {
  display: inline-block;
  width: 10px;
  height: 10px;
  border-radius: 2px;
}
</style>
