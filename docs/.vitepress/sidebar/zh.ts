// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import type { DefaultTheme } from 'vitepress'

export const navZh: DefaultTheme.NavItem[] = [
  { text: '指南', link: '/zh/guide/', activeMatch: '^/zh/guide/' },
  {
    text: '参考手册',
    activeMatch: '^/zh/reference/',
    items: [
      { text: '参考手册总览', link: '/zh/reference/' },
      { text: 'v1.0 稳定接口与约定', link: '/zh/reference/stability' },
      { text: 'Workspace DSL (Goosefile)', link: '/zh/reference/workspace-dsl' },
      { text: 'SQL 类型与语法 (EN)', link: '/reference/sql/data-types' },
      { text: 'SQL 函数索引 (EN)', link: '/reference/sql/functions' },
      { text: 'CLI 与配置参数 (EN)', link: '/reference/cli' },
      { text: 'Python 与 C11 API (EN)', link: '/reference/clients/python' },
      { text: 'HTTP API 与控制台 (EN)', link: '/reference/api/protocols-and-console' },
      { text: '开放格式与 .goose (EN)', link: '/reference/formats/open-formats' },
      { text: '术语表 (EN)', link: '/reference/glossary' },
    ],
  },
  { text: '架构', link: '/zh/architecture/', activeMatch: '^/zh/architecture/' },
  { text: '基准测试', link: '/zh/benchmarks/', activeMatch: '^/zh/benchmarks/' },
  { text: '博客', link: '/zh/blog/', activeMatch: '^/zh/blog/' },
  {
    text: 'v1.0-rc',
    items: [
      { text: 'v1.0 稳定接口与约定', link: '/zh/reference/stability' },
      { text: '安装与源码构建', link: '/zh/guide/installation' },
      { text: '参与贡献', link: '/zh/contributing/' },
      { text: '变更日志 (GitHub)', link: 'https://github.com/GeeseLabs/GooseDB/blob/main/CHANGELOG.md' },
    ],
  },
]

export const sidebarZh: DefaultTheme.Sidebar = {
  '/zh/guide/': [
    {
      text: '起步（Start）',
      items: [
        { text: '指南总览（6 大入口）', link: '/zh/guide/' },
        { text: '60 秒快速上手', link: '/zh/guide/quickstart' },
        { text: '安装与平台支持', link: '/zh/guide/installation' },
        { text: 'CLI 与交互式 REPL', link: '/zh/guide/cli-and-repl' },
        { text: '内置示例数据集', link: '/zh/guide/sample-datasets' },
      ],
    },
    {
      text: '嵌入（Embed）',
      items: [
        { text: 'Python (pygoose)', link: '/zh/guide/embed/python' },
        { text: 'Rust 与 C11 ABI', link: '/zh/guide/embed/c-abi-and-rust' },
        { text: 'TS、Go 与 curl 客户端', link: '/zh/guide/embed/sdks' },
      ],
    },
    {
      text: '运行（Run）',
      items: [
        { text: 'Parquet、Iceberg 与 S3', link: '/zh/guide/data-sources' },
        { text: '从本地到集群', link: '/zh/guide/local-to-cluster' },
        { text: 'Coordinator 与无状态 Worker', link: '/zh/guide/cluster/coordinator-and-workers' },
        { text: '跨 Flock 共享数据', link: '/zh/guide/share-across-flocks' },
      ],
    },
    {
      text: '部署（Deploy）',
      items: [
        { text: 'Compose、Kubernetes 与 ECS', link: '/zh/guide/cluster/security-and-deployment' },
      ],
    },
    {
      text: '运维（Operate）',
      items: [
        { text: '集群运维手册', link: '/zh/guide/cluster/operations-runbook' },
        { text: '内存预算、缓存与落盘', link: '/zh/guide/caching-and-spill' },
        { text: '性能剖析与可观测性', link: '/zh/guide/profiling' },
      ],
    },
    {
      text: '参考（Reference）',
      items: [
        { text: 'v1.0 稳定接口与约定', link: '/zh/reference/stability' },
        { text: '参考手册总览', link: '/zh/reference/' },
      ],
    },
  ],
  '/zh/reference/': [
    {
      text: '参考手册',
      items: [
        { text: '参考手册总览', link: '/zh/reference/' },
        { text: 'v1.0 稳定接口与约定', link: '/zh/reference/stability' },
        { text: 'Workspace DSL (Goosefile)', link: '/zh/reference/workspace-dsl' },
      ],
    },
  ],
  '/zh/architecture/': [
    {
      text: '系统架构',
      items: [
        { text: '系统架构总览', link: '/zh/architecture/' },
        { text: 'Flock 算力控制面', link: '/zh/architecture/compute-control-plane' },
      ],
    },
  ],
  '/zh/benchmarks/': [
    {
      text: '基准测试',
      items: [
        { text: '单机性能', link: '/zh/benchmarks/' },
        { text: '弹性扩展', link: '/zh/benchmarks/scale-out' },
        { text: '云成本对比', link: '/zh/benchmarks/cost' },
        { text: '算子与函数', link: '/zh/benchmarks/operators' },
        { text: '执行流剖析 (Q9 & Q1)', link: '/zh/benchmarks/flow' },
        { text: '复现指南', link: '/zh/benchmarks/reproduce' },
      ],
    },
  ],
  '/zh/contributing/': [
    {
      text: '参与贡献',
      items: [
        { text: '贡献指南', link: '/zh/contributing/' },
        { text: '文档风格规范', link: '/zh/contributing/doc-style' },
      ],
    },
  ],
}
