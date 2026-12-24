<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, ref } from 'vue'
import { PROLOGUE_FORMAT_ROWS } from './data/prologueData'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

type WorkloadKey = 'all' | 's3' | 'skip' | 'writes'
const workload = ref<WorkloadKey>('all')

const workloads = computed(() => [
  {
    key: 'all' as const,
    colIdx: -1,
    labelZh: '全维度总览',
    labelEn: 'Overview',
    danger: false,
    kpiZh: '4 项需求同时满足：0 / 4 现有格式',
    kpiEn: 'All 4 requirements met: 0 / 4 existing formats',
    logZh: '点选右侧真实负载，看每种格式具体在哪里卡住',
    logEn: 'Click a stress workload to see exactly where each format breaks',
  },
  {
    key: 's3' as const,
    colIdx: 1,
    labelZh: '⚡ S3 冷启动打开',
    labelEn: '⚡ S3 Cold Open',
    danger: true,
    kpiZh: 'Parquet 2+ RTTs · CSV/JSON 全量拉取',
    kpiEn: 'Parquet 2+ RTTs · CSV/JSON full fetch',
    logZh: '对象存储单次 GET 延迟 20–50 ms：footer 放尾部或缺少元数据都会成倍放大首字节耗时',
    logEn: 'At 20–50 ms per S3 GET, tail footers or missing stats multiply cold-open latency',
  },
  {
    key: 'skip' as const,
    colIdx: 2,
    labelZh: '⚡ 1 亿行过滤跳读',
    labelEn: '⚡ 100M Filtered Skip',
    danger: true,
    kpiZh: 'CSV/JSON 0% 跳过 · MergeTree 8,192 行粒度',
    kpiEn: 'CSV/JSON 0% skip · MergeTree 8,192-row granules',
    logZh: 'MergeTree 稀疏索引跳读最精准，但格式封闭；Parquet 页索引可选且常缺失',
    logEn: 'MergeTree skips best via 8,192-row granules but is closed; Parquet page indexes are optional',
  },
  {
    key: 'writes' as const,
    colIdx: 3,
    labelZh: '⚡ 持续小批量写入',
    labelEn: '⚡ Continuous Small Writes',
    danger: true,
    kpiZh: 'Parquet 碎文件爆炸 · MergeTree Too many parts',
    kpiEn: 'Parquet small-file explosion · MergeTree Too many parts',
    logZh: '高频微批写进对象存储，Parquet 迅速碎裂，MergeTree 会触碰 Too many parts 警戒线',
    logEn: 'Frequent micro-batches shatter Parquet into tiny files and push MergeTree toward Too many parts',
  },
])

const activeWorkload = computed(() => workloads.value.find((w) => w.key === workload.value) ?? workloads.value[0])

const headers = computed(() =>
  isZh.value
    ? ['开放', '对对象存储友好', '能精确跳读', '能承受小批量写入']
    : ['Open', 'Object-store friendly', 'Precise skipping', 'Absorbs small writes'],
)

function rowHighlight(rowScores: readonly string[]): 'pass' | 'warn' | 'fail' | '' {
  const idx = activeWorkload.value.colIdx
  if (idx < 0) return ''
  const sc = rowScores[idx]
  if (sc === 'yes') return 'pass'
  if (sc === 'partly') return 'warn'
  return 'fail'
}
</script>

<template>
  <figure class="blog-figure-wide" id="fig-formats">
    <div class="blog-widget">
      <div class="blog-ctrl fmt-toolbar">
        <span>{{ isZh ? '负载压测' : 'stress test' }}</span>
        <span class="blog-seg" role="group" :aria-label="isZh ? '存储负载场景' : 'Storage workload scenarios'">
          <button
            v-for="w in workloads"
            :key="w.key"
            type="button"
            :aria-pressed="workload === w.key"
            @click="workload = w.key"
          >
            {{ isZh ? w.labelZh : w.labelEn }}
          </button>
        </span>
      </div>

      <div class="bf-fmt-scroll">
        <table class="bf-fmt-table">
          <thead>
            <tr>
              <th></th>
              <th
                v-for="(h, hi) in headers"
                :key="h"
                :class="{ 'fmt-col-active': activeWorkload.colIdx === hi }"
              >
                {{ h }}
              </th>
              <th></th>
            </tr>
          </thead>
          <tbody>
            <tr
              v-for="row in PROLOGUE_FORMAT_ROWS"
              :key="row.name"
              :class="[
                { 'bf-fmt-dashed': row.dashedTop },
                rowHighlight(row.scores) ? 'fmt-row-' + rowHighlight(row.scores) : '',
              ]"
            >
              <td class="bf-fmt-name">{{ row.name }}</td>
              <td
                v-for="(sc, idx) in row.scores"
                :key="idx"
                :class="['bf-fmt-cell', { 'fmt-col-active': activeWorkload.colIdx === idx }]"
              >
                <svg v-if="sc === 'yes'" class="bf-fmt-dot" width="12" height="12" viewBox="0 0 12 12" aria-label="yes">
                  <circle cx="6" cy="6" r="5" fill="var(--blog-fig-blue)" />
                </svg>
                <svg
                  v-else-if="sc === 'partly'"
                  class="bf-fmt-dot"
                  width="12"
                  height="12"
                  viewBox="0 0 12 12"
                  aria-label="partly"
                >
                  <circle cx="6" cy="6" r="4.5" fill="none" stroke="var(--blog-fig-muted)" stroke-width="1.2" />
                  <path d="M6 1.5 A4.5 4.5 0 0 1 6 10.5 Z" fill="var(--blog-fig-muted)" />
                </svg>
                <svg v-else class="bf-fmt-dot" width="12" height="12" viewBox="0 0 12 12" aria-label="no">
                  <circle cx="6" cy="6" r="4.5" fill="none" stroke="var(--blog-fig-orange)" stroke-width="1.4" />
                </svg>
              </td>
              <td class="bf-fmt-note">{{ isZh ? row.noteZh : row.noteEn }}</td>
            </tr>
          </tbody>
        </table>
      </div>

      <div class="blog-readout bf-fmt-legend">
        <span class="m">
          <svg class="bf-fmt-dot" width="12" height="12" viewBox="0 0 12 12">
            <circle cx="6" cy="6" r="5" fill="var(--blog-fig-blue)" />
          </svg>
          {{ isZh ? ' 是' : ' yes' }}&#x3000;
          <svg class="bf-fmt-dot" width="12" height="12" viewBox="0 0 12 12">
            <circle cx="6" cy="6" r="4.5" fill="none" stroke="var(--blog-fig-muted)" stroke-width="1.2" />
            <path d="M6 1.5 A4.5 4.5 0 0 1 6 10.5 Z" fill="var(--blog-fig-muted)" />
          </svg>
          {{ isZh ? ' 部分' : ' partly' }}&#x3000;
          <svg class="bf-fmt-dot" width="12" height="12" viewBox="0 0 12 12">
            <circle cx="6" cy="6" r="4.5" fill="none" stroke="var(--blog-fig-orange)" stroke-width="1.4" />
          </svg>
          {{ isZh ? ' 否' : ' no' }}
        </span>
      </div>

      <div class="blog-oled" aria-live="polite">
        <span class="blog-oled-kpis">
          <span>
            <strong :class="workload === 'all' ? 'ok' : 'hot'">
              {{ isZh ? activeWorkload.kpiZh : activeWorkload.kpiEn }}
            </strong>
          </span>
        </span>
        <span class="blog-oled-log">{{ isZh ? activeWorkload.logZh : activeWorkload.logEn }}</span>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>

<style scoped>
.fmt-toolbar {
  margin-bottom: 12px;
}

.fmt-col-active {
  background: var(--gl-accent-soft, rgba(217, 83, 38, 0.08));
}

.fmt-row-fail td.bf-fmt-name {
  color: var(--blog-fig-orange);
}

.fmt-row-pass td.bf-fmt-name {
  color: var(--blog-fig-blue);
}
</style>
