<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, ref } from 'vue'
import { IR_EXPR_REMOVALS, IR_LOGICAL_REMOVALS, PIPELINE_STAGES } from './data/compilerSubData'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const tab = ref<'logical' | 'expr' | 'pipeline'>('logical')
const activeIdx = ref(0)

const rows = computed(() => (tab.value === 'logical' ? IR_LOGICAL_REMOVALS : IR_EXPR_REMOVALS))
const activeRow = computed(() => rows.value[activeIdx.value] ?? rows.value[0])
const activeStage = computed(() => PIPELINE_STAGES[activeIdx.value] ?? PIPELINE_STAGES[0])

function switchTab(next: 'logical' | 'expr' | 'pipeline') {
  tab.value = next
  activeIdx.value = 0
}
</script>

<template>
  <figure class="blog-figure-wide">
    <div class="blog-widget" id="w-compiler-ir-shrink">
      <div class="blog-ctrl">
        <div class="blog-seg" role="group" :aria-label="isZh ? '视图切换' : 'View selector'">
          <button type="button" :aria-pressed="tab === 'logical'" @click="switchTab('logical')">
            LogicalPlan (21 → 13)
          </button>
          <button type="button" :aria-pressed="tab === 'expr'" @click="switchTab('expr')">
            Expr (22 → 18)
          </button>
          <button type="button" :aria-pressed="tab === 'pipeline'" @click="switchTab('pipeline')">
            {{ isZh ? '零 I/O 编译管线' : 'Zero-I/O Pipeline' }}
          </button>
        </div>
      </div>

      <svg
        v-if="tab !== 'pipeline'"
        :viewBox="tab === 'logical' ? '0 0 680 232' : '0 0 680 128'"
        role="img"
        class="cs-svg"
        :aria-label="
          isZh
            ? 'IR 变体瘦身与规范化归宿映射图'
            : 'Removed IR variants and their canonical replacements'
        "
      >
        <g
          v-for="(r, i) in rows"
          :key="r.removed"
          :transform="`translate(0, ${10 + i * 27})`"
          class="cs-row"
          @click="activeIdx = i"
          @mouseenter="activeIdx = i"
        >
          <rect
            x="6"
            y="0"
            width="668"
            height="24"
            rx="4"
            :fill="activeIdx === i ? 'var(--blog-fig-band)' : 'transparent'"
          />
          <rect x="14" y="2" width="166" height="20" rx="4" fill="var(--blog-fig-neutral)" />
          <text
            x="24"
            y="16"
            font-size="11.5"
            font-weight="600"
            fill="var(--err)"
            text-decoration="line-through"
            class="cs-mono"
          >
            {{ r.removed }}
          </text>
          <line x1="188" y1="12" x2="218" y2="12" stroke="var(--blog-fig-muted)" stroke-width="1.3" />
          <polygon points="218,8.5 225,12 218,15.5" fill="var(--blog-fig-muted)" />
          <rect x="232" y="2" width="434" height="20" rx="4" fill="var(--blog-fig-card)" stroke="var(--blog-fig-rule)" />
          <text x="244" y="16" font-size="11.5" font-weight="600" fill="var(--flow-s3)">
            {{ isZh ? r.targetZh : r.targetEn }}
          </text>
        </g>
      </svg>

      <svg
        v-else
        viewBox="0 0 680 128"
        role="img"
        class="cs-svg"
        :aria-label="isZh ? '共享 PlanMemo 零数据 I/O 编译管线' : 'Shared PlanMemo zero-I/O compiler pipeline'"
      >
        <g
          v-for="(s, i) in PIPELINE_STAGES"
          :key="s.id"
          :transform="`translate(${12 + i * 168}, 18)`"
          class="cs-row"
          @click="activeIdx = i"
          @mouseenter="activeIdx = i"
        >
          <rect
            x="0"
            y="0"
            width="150"
            height="84"
            rx="7"
            :fill="activeIdx === i ? 'var(--blog-fig-band)' : 'var(--blog-fig-card)'"
            :stroke="activeIdx === i ? 'var(--blog-fig-orange)' : 'var(--blog-fig-rule)'"
            :stroke-width="activeIdx === i ? 1.8 : 1"
          />
          <text x="75" y="26" text-anchor="middle" font-size="10" fill="var(--blog-fig-muted)" class="cs-mono">
            0{{ i + 1 }}
          </text>
          <text x="75" y="48" text-anchor="middle" font-size="12" font-weight="700" class="bf-t-fg cs-mono">
            {{ s.title }}
          </text>
          <text x="75" y="68" text-anchor="middle" font-size="10.5" fill="var(--blog-fig-muted)">
            {{ isZh ? s.subZh : s.subEn }}
          </text>
          <g v-if="i < PIPELINE_STAGES.length - 1">
            <line x1="152" y1="42" x2="162" y2="42" stroke="var(--blog-fig-muted)" stroke-width="1.4" />
            <polygon points="162,38.5 167,42 162,45.5" fill="var(--blog-fig-muted)" />
          </g>
        </g>
      </svg>

      <div class="blog-readout" aria-live="polite">
        <template v-if="tab !== 'pipeline'">
          <b>{{ activeRow.removed }} → {{ isZh ? activeRow.targetZh : activeRow.targetEn }}</b>
          <span class="m"> · {{ isZh ? activeRow.noteZh : activeRow.noteEn }}</span>
        </template>
        <template v-else>
          <b>{{ activeStage.title }}</b>
          <span class="m"> · {{ isZh ? activeStage.detailZh : activeStage.detailEn }}</span>
        </template>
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
</style>
