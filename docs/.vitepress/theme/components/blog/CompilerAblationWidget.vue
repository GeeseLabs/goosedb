<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, ref } from 'vue'
import { ABLATION_TOP_WINNERS, TAIL_RECOVERY_ROWS } from './data/compilerSubData'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const tab = ref<'tails' | 'triage'>('tails')
</script>

<template>
  <figure class="blog-figure-wide">
    <div class="blog-widget" id="w-compiler-ablation">
      <div class="blog-ctrl">
        <div class="blog-seg" role="group" :aria-label="isZh ? '消融视图' : 'Ablation view'">
          <button type="button" :aria-pressed="tab === 'tails'" @click="tab = 'tails'">
            {{ isZh ? '几何平均假象 vs 单题长尾恢复' : 'Geomean trap vs per-query tails' }}
          </button>
          <button type="button" :aria-pressed="tab === 'triage'" @click="tab = 'triage'">
            {{ isZh ? '36 条分流与 Top 收益' : '36-path triage & top winners' }}
          </button>
        </div>
      </div>

      <svg
        v-if="tab === 'tails'"
        viewBox="0 0 680 226"
        role="img"
        class="cs-svg"
        :aria-label="isZh ? '套件几何平均与单题长尾恢复对比' : 'Suite geomean illusion versus per-query tail recovery'"
      >
        <!-- Left column: Suite illusion cards -->
        <rect x="8" y="8" width="214" height="210" rx="7" fill="var(--blog-fig-card)" stroke="var(--blog-fig-rule)" />
        <text x="20" y="30" font-size="11.5" font-weight="700" class="bf-t-fg">
          {{ isZh ? '删掉 3 条后的套件总分' : 'Suite summary after cut' }}
        </text>
        <text x="20" y="47" font-size="10" fill="var(--blog-fig-muted)">
          {{ isZh ? '单看汇总像白赚七百多行代码' : 'Aggregates looked nearly free' }}
        </text>

        <g transform="translate(20, 60)">
          <rect x="0" y="0" width="190" height="44" rx="5" fill="var(--blog-fig-bg)" stroke="var(--blog-fig-rule)" />
          <text x="10" y="17" font-size="10.5" fill="var(--blog-fig-muted)">TPC-H SF5 (22Q)</text>
          <text x="10" y="35" font-size="10.5" class="bf-t-fg cs-mono">2,479 → 2,392 ms</text>
          <text x="180" y="27" text-anchor="end" font-size="11.5" font-weight="700" fill="var(--flow-s3)" class="cs-mono">-3.52%</text>
        </g>

        <g transform="translate(20, 112)">
          <rect x="0" y="0" width="190" height="44" rx="5" fill="var(--blog-fig-bg)" stroke="var(--blog-fig-rule)" />
          <text x="10" y="17" font-size="10.5" fill="var(--blog-fig-muted)">TPC-DS SF5 Total</text>
          <text x="10" y="35" font-size="10.5" class="bf-t-fg cs-mono">6,708 → 6,857 ms</text>
          <text x="180" y="27" text-anchor="end" font-size="11.5" font-weight="700" fill="var(--warn)" class="cs-mono">+2.23%</text>
        </g>

        <g transform="translate(20, 164)">
          <rect x="0" y="0" width="190" height="44" rx="5" fill="var(--blog-fig-bg)" stroke="var(--blog-fig-orange)" />
          <text x="10" y="17" font-size="10.5" fill="var(--blog-fig-muted)">{{ isZh ? 'TPC-DS 几何平均' : 'TPC-DS Geomean' }}</text>
          <text x="10" y="35" font-size="10" fill="var(--blog-fig-muted)" class="cs-mono">min / avg med</text>
          <text x="180" y="27" text-anchor="end" font-size="11" font-weight="700" fill="var(--blog-fig-orange)" class="cs-mono">+0.51%</text>
        </g>

        <!-- Right column: Per-query recovery -->
        <rect x="234" y="8" width="438" height="210" rx="7" fill="var(--blog-fig-card)" stroke="var(--blog-fig-rule)" />
        <text x="248" y="30" font-size="11.5" font-weight="700" class="bf-t-fg">
          {{ isZh ? '请回精简探测 + 修分组字典后的单题长尾恢复' : 'Per-query recovery: streamlined probes + dict fix' }}
        </text>
        <text x="248" y="47" font-size="10" fill="var(--blog-fig-muted)">
          {{ isZh ? 'TPC-DS SF5 全套 -4.30%（约 -310 ms），大哈希表长尾单题降幅高达 28.1%' : 'TPC-DS SF5 suite -4.30% (~310 ms); large hash-table tails dropped up to 28.1%' }}
        </text>

        <g v-for="(r, i) in TAIL_RECOVERY_ROWS" :key="r.query" :transform="`translate(248, ${60 + i * 22})`">
          <text x="36" y="12" text-anchor="end" font-size="11" font-weight="700" class="bf-t-fg cs-mono">
            {{ r.query }}
          </text>
          <rect x="46" y="2" width="196" height="12" rx="3" fill="var(--blog-fig-neutral)" />
          <rect
            x="46"
            y="2"
            :width="(Math.abs(r.deltaPct) / 30) * 196"
            height="12"
            rx="3"
            :fill="Math.abs(r.deltaPct) >= 20 ? 'var(--blog-fig-orange)' : 'var(--flow-s3)'"
          />
          <text
            x="252"
            y="12"
            font-size="10.5"
            font-weight="700"
            :fill="Math.abs(r.deltaPct) >= 20 ? 'var(--blog-fig-orange)' : 'var(--flow-s3)'"
            class="cs-mono"
          >
            {{ r.deltaPct.toFixed(1) }}%
          </text>
          <text x="412" y="12" text-anchor="end" font-size="10" fill="var(--blog-fig-muted)" class="cs-mono">
            {{ r.beforeMs.toFixed(1) }} → {{ r.afterMs.toFixed(1) }} ms
          </text>
        </g>
      </svg>

      <svg
        v-else
        viewBox="0 0 680 226"
        role="img"
        class="cs-svg"
        :aria-label="isZh ? '36 条快路径最终去向与 Top 收益' : 'Final disposition of 36 fast paths and top impact'"
      >
        <!-- Stacked 36-path bar -->
        <text x="12" y="22" font-size="11.5" font-weight="700" class="bf-t-fg">
          {{ isZh ? '36 条执行期快路径最终去向（SF5 Parquet 消融，0 checksum 偏差）' : 'Final disposition of 36 specialized fast paths (SF5 Parquet, 0 checksum diffs)' }}
        </text>
        <rect x="12" y="32" width="454" height="24" rx="4" fill="var(--flow-s3)" />
        <text x="239" y="48" text-anchor="middle" font-size="11" font-weight="700" fill="var(--blog-fig-on-fill)" class="cs-mono">
          {{ isZh ? '25 保留 (≥5%)' : '25 Kept (≥5%)' }}
        </text>
        <rect x="469" y="32" width="126" height="24" rx="4" fill="var(--warn)" />
        <text x="532" y="48" text-anchor="middle" font-size="10.5" font-weight="700" fill="var(--blog-fig-on-fill)" class="cs-mono">
          {{ isZh ? '7 未命中' : '7 Unhit' }}
        </text>
        <rect x="598" y="32" width="17" height="24" rx="3" fill="var(--blog-fig-slate)" />
        <text x="606.5" y="48" text-anchor="middle" font-size="10" font-weight="700" fill="var(--blog-fig-on-fill)" class="cs-mono">1</text>
        <rect x="617" y="32" width="35" height="24" rx="3" fill="var(--brand-text)" />
        <text x="634.5" y="48" text-anchor="middle" font-size="10" font-weight="700" fill="var(--blog-fig-on-fill)" class="cs-mono">2</text>
        <rect x="654" y="32" width="16" height="24" rx="3" fill="var(--err)" />
        <text x="662" y="48" text-anchor="middle" font-size="10" font-weight="700" fill="var(--blog-fig-on-fill)" class="cs-mono">1</text>

        <text x="12" y="74" font-size="10" fill="var(--blog-fig-muted)">
          {{ isZh ? '灰 1：分片建表待 SF100/16T 测 · 橙 2：direct/block probe 删后精简请回 · 红 1：短字符串内联聚合永久删除' : 'Slate 1: sharded build (test at SF100/16T) · Orange 2: direct/block probe restored streamlined · Red 1: inline UTF-8 agg deleted' }}
        </text>

        <line x1="12" y1="86" x2="668" y2="86" stroke="var(--blog-fig-rule)" />

        <g v-for="(w, i) in ABLATION_TOP_WINNERS" :key="w.id" :transform="`translate(12, ${98 + i * 25})`">
          <text x="142" y="13" text-anchor="end" font-size="10.5" class="bf-t-fg">
            {{ isZh ? w.labelZh : w.labelEn }}
          </text>
          <rect x="150" y="2" width="112" height="13" rx="3" fill="var(--blog-fig-neutral)" />
          <rect
            x="150"
            y="2"
            :width="Math.max(10, (Math.log10(w.impactPct + 1) / Math.log10(700)) * 112)"
            height="13"
            rx="3"
            fill="var(--flow-s3)"
          />
          <text x="270" y="13" font-size="10" font-weight="700" fill="var(--flow-s3)" class="cs-mono">
            {{ w.displayPct }}
          </text>
          <text x="358" y="13" font-size="9.5" fill="var(--blog-fig-muted)">
            {{ isZh ? w.queriesZh : w.queriesEn }}
          </text>
        </g>
      </svg>

      <div class="blog-readout" aria-live="polite">
        <b>{{ isZh ? '消融铁律：' : 'Ablation lesson: ' }}</b>
        <span class="m">
          {{
            isZh
              ? '按 5% 线清点能抓出死路径，但决定删留必须拆到单题长尾；恢复实测包含两条精简探测与分组字典修复。'
              : 'A 5% suite bar exposes dead paths, but deletion decisions must check per-query tails; the recovery run combines both streamlined probes and the group-dictionary fix.'
          }}
        </span>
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
</style>
