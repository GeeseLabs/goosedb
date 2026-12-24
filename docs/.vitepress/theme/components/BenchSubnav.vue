<!--
  Copyright 2026 GooseDB Developers
  Licensed under the Apache License, Version 2.0
-->
<script setup lang="ts">
import { withBase } from 'vitepress'
import { computed } from 'vue'

const props = withDefaults(
  defineProps<{
    active: 'performance' | 'scale-out' | 'cost'
    title: string
    spec: string
    lang?: 'en' | 'zh'
  }>(),
  { lang: 'en' },
)

const isZh = computed(() => props.lang === 'zh')

const navItems = computed(() => [
  {
    id: 'performance' as const,
    num: '01',
    label: isZh.value ? '单机性能' : 'Performance',
    href: isZh.value ? '/zh/benchmarks/' : '/benchmarks/',
  },
  {
    id: 'scale-out' as const,
    num: '02',
    label: isZh.value ? '弹性扩展' : 'Scale-Out',
    href: isZh.value ? '/zh/benchmarks/scale-out' : '/benchmarks/scale-out',
  },
  {
    id: 'cost' as const,
    num: '03',
    label: isZh.value ? '云成本对比' : 'Cloud Cost',
    href: isZh.value ? '/zh/benchmarks/cost' : '/benchmarks/cost',
  },
])
</script>

<template>
  <header class="bsn-header">
    <div class="bsn-top">
      <div class="bsn-titles">
        <span class="bsn-kicker" :class="{ 'is-zh': isZh }">
          <i class="bsn-dot" aria-hidden="true" />
          {{ isZh ? '公开实测基准 · 零手调' : 'VERIFIED BENCHMARKS · ZERO TUNING' }}
        </span>
        <h1 class="bsn-h1">{{ title }}</h1>
      </div>

      <a
        :href="withBase(isZh ? '/zh/benchmarks/reproduce' : '/benchmarks/reproduce')"
        class="bsn-repro"
      >
        {{ isZh ? '复现脚本 →' : 'Reproduce →' }}
      </a>
    </div>

    <p class="bsn-spec">{{ spec }}</p>

    <nav class="bsn-nav" :aria-label="isZh ? '基准测试维度切换' : 'Benchmark views'">
      <a
        v-for="item in navItems"
        :key="item.id"
        :href="withBase(item.href)"
        class="bsn-tab"
        :class="{ active: active === item.id }"
        :aria-current="active === item.id ? 'page' : undefined"
      >
        <span class="bsn-num">{{ item.num }}</span>
        <span class="bsn-lbl">{{ item.label }}</span>
      </a>
    </nav>
  </header>
</template>

<style scoped>
.bsn-header {
  padding-bottom: 0;
  border-bottom: 1px solid var(--border);
  margin-bottom: 4px;
}

.bsn-top {
  display: flex;
  flex-wrap: wrap;
  align-items: flex-end;
  justify-content: space-between;
  gap: 8px 16px;
}

.bsn-titles {
  display: flex;
  flex-direction: column;
  gap: 6px;
}

.bsn-kicker {
  display: inline-flex;
  align-items: center;
  gap: 7px;
  font-family: var(--font-mono);
  font-size: 11px;
  font-weight: 700;
  letter-spacing: 0.08em;
  text-transform: uppercase;
  color: var(--brand-text);
}

.bsn-kicker.is-zh {
  text-transform: none;
  letter-spacing: 0.04em;
}

.bsn-dot {
  width: 6px;
  height: 6px;
  background: var(--beak);
  flex-shrink: 0;
}

.bsn-h1 {
  margin: 0;
  font-family: var(--font-display);
  font-size: clamp(26px, 3.2vw, 36px);
  font-weight: 800;
  letter-spacing: -0.036em;
  line-height: 1.08;
  color: var(--ink);
}

.bsn-spec {
  margin: 8px 0 16px;
  font-family: var(--font-mono);
  font-size: 12px;
  line-height: 1.5;
  color: var(--ink-muted);
}

.bsn-repro {
  font-family: var(--font-mono);
  font-size: 12px;
  font-weight: 600;
  color: var(--brand-text);
  text-decoration: none;
  white-space: nowrap;
}

.bsn-repro:hover {
  text-decoration: underline;
  text-underline-offset: 3px;
}

.bsn-nav {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  border-top: 1px solid var(--border);
}

.bsn-tab {
  position: relative;
  display: flex;
  align-items: baseline;
  gap: 8px;
  padding: 11px 14px;
  border-right: 1px solid var(--border);
  text-decoration: none;
  color: var(--ink-2);
  transition: background-color 120ms ease, color 120ms ease;
}

.bsn-tab:first-child {
  padding-left: 0;
}

.bsn-tab:last-child {
  border-right: 0;
}

.bsn-tab:hover {
  color: var(--ink);
  background: var(--surface-subtle);
}

.bsn-tab.active {
  color: var(--ink);
}

.bsn-tab.active::after {
  content: '';
  position: absolute;
  left: 0;
  right: 0;
  bottom: -1px;
  height: 2px;
  background: var(--beak);
}

.bsn-num {
  font-family: var(--font-mono);
  font-size: 11px;
  font-weight: 700;
  color: var(--ink-muted);
}

.bsn-tab.active .bsn-num {
  color: var(--brand-text);
}

.bsn-lbl {
  font-family: var(--font-display);
  font-size: 13.5px;
  font-weight: 700;
  letter-spacing: -0.015em;
  white-space: nowrap;
}

@media (max-width: 640px) {
  .bsn-tab {
    flex-direction: column;
    gap: 2px;
    padding: 9px 8px;
  }

  .bsn-tab:first-child {
    padding-left: 4px;
  }

  .bsn-lbl {
    font-size: 12.5px;
  }
}
</style>
