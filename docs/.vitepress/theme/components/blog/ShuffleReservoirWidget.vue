<script setup lang="ts">
import { useData } from 'vitepress'
import { computed } from 'vue'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))
</script>

<template>
  <figure class="blog-figure-wide">
    <div class="blog-widget" id="w-shuffle-reservoir">
      <svg
        viewBox="0 0 780 264"
        role="img"
        class="sr-svg"
        :aria-label="
          isZh
            ? 'GooseDB 三级物理 Shuffle 蓄水池：RAM 45%–65% 双水位、本地 NVMe 槽位、S3 上传槽位与生产者反压'
            : 'GooseDB three-tier physical shuffle reservoir: RAM 45%–65% hysteresis, local NVMe slots, S3 upload slots, and producer backpressure'
        "
      >
        <defs>
          <marker
            id="sr-arrow-orange"
            viewBox="0 0 10 10"
            refX="8"
            refY="5"
            markerWidth="6.5"
            markerHeight="6.5"
            orient="auto-start-reverse"
          >
            <path d="M 0 1.2 L 9.5 5 L 0 8.8 z" fill="var(--blog-fig-orange)" />
          </marker>
          <marker
            id="sr-arrow-fg"
            viewBox="0 0 10 10"
            refX="8"
            refY="5"
            markerWidth="6.5"
            markerHeight="6.5"
            orient="auto-start-reverse"
          >
            <path d="M 0 1.2 L 9.5 5 L 0 8.8 z" fill="var(--blog-fig-fg)" />
          </marker>
        </defs>

        <!-- Tier 1: RAM Pool (45% - 65%) -->
        <rect
          x="16"
          y="24"
          width="216"
          height="138"
          rx="4"
          fill="var(--blog-fig-card)"
          stroke="var(--blog-fig-rule)"
          stroke-width="1.5"
        />
        <rect x="16" y="24" width="216" height="4" rx="2" fill="var(--blog-fig-orange)" />
        <text x="32" y="52" font-size="13" font-weight="700" fill="var(--blog-fig-orange)" class="sr-mono">
          {{ isZh ? 'TIER 1 · 内存池' : 'TIER 1 · RAM POOL' }}
        </text>
        <text x="32" y="79" font-size="16.5" font-weight="700" fill="var(--blog-fig-fg)">
          {{ isZh ? 'RAM 45% – 65%' : 'RAM 45% – 65%' }}
        </text>
        <!-- Dual-watermark gauge -->
        <rect
          x="32"
          y="94"
          width="184"
          height="14"
          rx="2"
          fill="var(--blog-fig-neutral)"
          stroke="var(--blog-fig-rule)"
          stroke-width="1"
        />
        <rect x="32" y="94" width="83" height="14" rx="2" fill="var(--blog-fig-blue)" fill-opacity="0.32" />
        <rect x="115" y="94" width="37" height="14" fill="var(--blog-fig-orange)" fill-opacity="0.45" />
        <line x1="115" y1="91" x2="115" y2="111" stroke="var(--blog-fig-fg)" stroke-width="1.5" />
        <line x1="152" y1="91" x2="152" y2="111" stroke="var(--blog-fig-orange)" stroke-width="2" />
        <text x="32" y="143" font-size="13" fill="var(--blog-fig-muted)" class="sr-mono">
          {{ isZh ? '< 65% 纯内存直连' : '< 65% direct TCP' }}
        </text>

        <!-- Drain arrow: RAM -> Local NVMe -->
        <text
          x="257"
          y="80"
          text-anchor="middle"
          font-size="13"
          font-weight="700"
          fill="var(--blog-fig-orange)"
          class="sr-mono"
        >
          ≥ 65%
        </text>
        <line
          x1="234"
          y1="93"
          x2="276"
          y2="93"
          stroke="var(--blog-fig-orange)"
          stroke-width="2"
          marker-end="url(#sr-arrow-orange)"
        />

        <!-- Tier 2: Local NVMe Slots -->
        <rect
          x="282"
          y="24"
          width="216"
          height="138"
          rx="4"
          fill="var(--blog-fig-card)"
          stroke="var(--blog-fig-rule)"
          stroke-width="1.5"
        />
        <rect x="282" y="24" width="216" height="4" rx="2" fill="var(--blog-fig-blue)" />
        <text x="298" y="52" font-size="13" font-weight="700" fill="var(--blog-fig-blue)" class="sr-mono">
          {{ isZh ? 'TIER 2 · 本地磁盘' : 'TIER 2 · LOCAL DISK' }}
        </text>
        <text x="298" y="79" font-size="16.5" font-weight="700" fill="var(--blog-fig-fg)">
          {{ isZh ? '本地 NVMe 槽位' : 'Local NVMe Slots' }}
        </text>
        <!-- 4 bounded write slots -->
        <rect x="298" y="94" width="41" height="14" rx="2" fill="var(--blog-fig-blue)" fill-opacity="0.78" />
        <rect x="345" y="94" width="41" height="14" rx="2" fill="var(--blog-fig-blue)" fill-opacity="0.78" />
        <rect x="392" y="94" width="41" height="14" rx="2" fill="var(--blog-fig-blue)" fill-opacity="0.78" />
        <rect
          x="439"
          y="94"
          width="43"
          height="14"
          rx="2"
          fill="var(--blog-fig-neutral)"
          stroke="var(--blog-fig-blue)"
          stroke-width="1.2"
        />
        <text x="298" y="143" font-size="13" fill="var(--blog-fig-muted)" class="sr-mono">
          {{ isZh ? '磁盘 < 80% 优先落盘' : 'Disk < 80% · C_local' }}
        </text>

        <!-- Overflow arrow: Local NVMe -> S3 -->
        <text
          x="523"
          y="80"
          text-anchor="middle"
          font-size="13"
          font-weight="700"
          fill="var(--blog-fig-fg)"
          class="sr-mono"
        >
          {{ isZh ? '满载' : 'Full' }}
        </text>
        <line
          x1="500"
          y1="93"
          x2="542"
          y2="93"
          stroke="var(--blog-fig-fg)"
          stroke-width="2"
          marker-end="url(#sr-arrow-fg)"
        />

        <!-- Tier 3: S3 Upload Slots -->
        <rect
          x="548"
          y="24"
          width="216"
          height="138"
          rx="4"
          fill="var(--blog-fig-card)"
          stroke="var(--blog-fig-rule)"
          stroke-width="1.5"
        />
        <rect x="548" y="24" width="216" height="4" rx="2" fill="var(--blog-fig-green)" />
        <text x="564" y="52" font-size="13" font-weight="700" fill="var(--blog-fig-green)" class="sr-mono">
          {{ isZh ? 'TIER 3 · 远端溢流' : 'TIER 3 · S3 OVERFLOW' }}
        </text>
        <text x="564" y="79" font-size="16.5" font-weight="700" fill="var(--blog-fig-fg)">
          {{ isZh ? 'S3 上传槽位' : 'S3 Upload Slots' }}
        </text>
        <!-- 4 bounded S3 upload slots -->
        <rect x="564" y="94" width="41" height="14" rx="2" fill="var(--blog-fig-green)" fill-opacity="0.78" />
        <rect x="611" y="94" width="41" height="14" rx="2" fill="var(--blog-fig-green)" fill-opacity="0.78" />
        <rect
          x="658"
          y="94"
          width="41"
          height="14"
          rx="2"
          fill="var(--blog-fig-neutral)"
          stroke="var(--blog-fig-green)"
          stroke-width="1.2"
        />
        <rect
          x="705"
          y="94"
          width="43"
          height="14"
          rx="2"
          fill="var(--blog-fig-neutral)"
          stroke="var(--blog-fig-green)"
          stroke-width="1.2"
        />
        <text x="564" y="143" font-size="13" fill="var(--blog-fig-muted)" class="sr-mono">
          {{ isZh ? '故障 0 上游重算' : '0 upstream replay · C_s3' }}
        </text>

        <!-- Cooperative Backpressure Return Loop -->
        <path
          d="M 656 162 L 656 218 L 124 218 L 124 168"
          fill="none"
          stroke="var(--blog-fig-orange)"
          stroke-width="1.8"
          stroke-dasharray="5 4"
          marker-end="url(#sr-arrow-orange)"
        />
        <rect
          x="192"
          y="198"
          width="396"
          height="38"
          rx="4"
          fill="var(--blog-fig-bg)"
          stroke="var(--blog-fig-orange)"
          stroke-width="1.5"
        />
        <text
          x="390"
          y="222"
          text-anchor="middle"
          font-size="13.5"
          font-weight="700"
          fill="var(--blog-fig-fg)"
          class="sr-mono"
        >
          {{
            isZh
              ? '全部槽位占满 → 生产者协同反压 (0 OOM)'
              : 'All slots full → Producer Backpressure (0 OOM)'
          }}
        </text>
      </svg>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>

<style scoped>
.sr-svg {
  width: 100%;
  height: auto;
  display: block;
  font-family: var(--font-sans);
}
.sr-mono {
  font-family: var(--vp-font-family-mono);
}
</style>
