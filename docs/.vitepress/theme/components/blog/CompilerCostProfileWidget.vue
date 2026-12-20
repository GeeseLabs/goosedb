<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, ref } from 'vue'
import { COST_SCALE_ROWS } from './data/compilerSubData'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const showRaw = ref(true)
const activeId = ref<string>('topn')
const activeRow = computed(() => COST_SCALE_ROWS.find((r) => r.id === activeId.value) ?? COST_SCALE_ROWS[4])
const maxX = 26
</script>

<template>
  <figure class="blog-figure-wide">
    <div class="blog-widget" id="w-compiler-cost-profile">
      <div class="blog-ctrl">
        <div class="blog-seg" role="group" :aria-label="isZh ? '对照切换' : 'Comparison toggle'">
          <button type="button" :aria-pressed="showRaw" @click="showRaw = true">
            {{ isZh ? '叠加单线程实测（含阻尼对照）' : 'Overlay 1-driver measured' }}
          </button>
          <button type="button" :aria-pressed="!showRaw" @click="showRaw = false">
            {{ isZh ? '仅看 CostProfile 权重' : 'Fitted weights only' }}
          </button>
        </div>
        <span class="cs-pill">
          {{ isZh ? 'TopN vs Sort 实测 10.49×' : 'TopN vs Sort: 10.49× measured' }}
        </span>
      </div>

      <svg
        viewBox="0 0 680 250"
        role="img"
        class="cs-svg"
        :aria-label="isZh ? '实测校准的 CostProfile 算子代价标尺' : 'Empirically calibrated CostProfile operator scale'"
      >
        <g v-for="t in [0, 5, 10, 15, 20, 25]" :key="t">
          <line
            :x1="168 + (t / maxX) * 324"
            y1="10"
            :x2="168 + (t / maxX) * 324"
            y2="226"
            stroke="var(--blog-fig-rule)"
            stroke-dasharray="2,3"
          />
          <text
            :x="168 + (t / maxX) * 324"
            y="242"
            text-anchor="middle"
            font-size="10"
            fill="var(--blog-fig-muted)"
            class="cs-mono"
          >
            {{ t }}×
          </text>
        </g>

        <g
          v-for="(r, i) in COST_SCALE_ROWS"
          :key="r.id"
          :transform="`translate(0, ${14 + i * 23.5})`"
          class="cs-row"
          @click="activeId = r.id"
          @mouseenter="activeId = r.id"
        >
          <rect
            x="4"
            y="-2"
            width="672"
            height="21"
            rx="4"
            :fill="activeId === r.id ? 'var(--blog-fig-band)' : 'transparent'"
          />
          <text
            x="158"
            y="12"
            text-anchor="end"
            font-size="11"
            :font-weight="r.highlight ? '700' : '500'"
            class="bf-t-fg"
          >
            {{ isZh ? r.labelZh : r.labelEn }}
          </text>
          <rect
            v-if="showRaw && r.damped"
            x="168"
            y="2"
            :width="(r.measuredX / maxX) * 324"
            height="13"
            rx="3"
            fill="var(--warn)"
            fill-opacity="0.24"
            stroke="var(--warn)"
            stroke-dasharray="3,2"
          />
          <rect
            x="168"
            y="2"
            :width="Math.max(4, (r.fittedX / maxX) * 324)"
            height="13"
            rx="3"
            :fill="r.id === 'sort' || r.id === 'window' ? 'var(--err)' : r.damped ? 'var(--blog-fig-orange)' : r.id === 'scan' || r.id === 'topn' ? 'var(--flow-s3)' : 'var(--blog-fig-blue)'"
          />
          <text x="504" y="12" font-size="11" font-weight="700" class="bf-t-fg cs-mono">
            {{ r.fittedX.toFixed(2) }}×
          </text>
          <text x="556" y="12" font-size="10" fill="var(--blog-fig-muted)" class="cs-mono">
            {{ r.rate }}
          </text>
        </g>
      </svg>

      <div class="blog-readout" aria-live="polite">
        <b>{{ isZh ? activeRow.labelZh : activeRow.labelEn }} ({{ activeRow.fittedX.toFixed(2) }}×)</b>
        <span class="m"> · {{ isZh ? activeRow.noteZh : activeRow.noteEn }}</span>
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
.cs-row {
  cursor: pointer;
}
.cs-pill {
  margin-left: auto;
  padding: 2px 10px;
  border-radius: 999px;
  font-size: 11px;
  font-weight: 700;
  font-family: var(--vp-font-family-mono);
  color: var(--err);
  background: var(--err-soft);
}
</style>
