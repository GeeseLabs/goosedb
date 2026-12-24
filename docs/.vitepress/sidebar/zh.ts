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
      { text: '参考手册速查目录', link: '/zh/reference/' },
      { text: '01 · 稳定契约与术语', link: '/zh/reference/stability' },
      { text: '02 · SQL 与函数 (EN)', link: '/reference/sql/queries' },
      { text: '03 · CLI 与 Goosefile', link: '/zh/reference/workspace-dsl' },
      { text: '04 · HTTP API 与 Profile 格式', link: '/zh/reference/profile-format' },
      { text: '05 · Python 与 C11 API (EN)', link: '/reference/clients/python' },
      { text: '06 · 文件与表格式 (EN)', link: '/reference/formats/open-formats' },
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
        { text: '指南总览与角色入口', link: '/zh/guide/' },
        { text: '60 秒快速上手', link: '/zh/guide/quickstart' },
        { text: '安装与平台支持', link: '/zh/guide/installation' },
        { text: '内置示例数据集', link: '/zh/guide/sample-datasets' },
      ],
    },
    {
      text: '按角色日常操作',
      items: [
        { text: '数据分析师与 BI', link: '/zh/guide/roles/analyst' },
        { text: '数据科学家与 ML', link: '/zh/guide/roles/data-scientist' },
        { text: '数据工程师与湖仓', link: '/zh/guide/roles/data-engineer' },
        { text: '应用与 AI Agent 研发', link: '/zh/guide/roles/app-and-agent' },
        { text: '平台工程师与集群运维', link: '/zh/guide/roles/operator' },
      ],
    },
    {
      text: '查询与数据',
      items: [
        { text: 'CLI 与交互式 REPL', link: '/zh/guide/cli-and-repl' },
        { text: 'Parquet、Iceberg 与 S3', link: '/zh/guide/data-sources' },
        { text: '从本地到集群', link: '/zh/guide/local-to-cluster' },
        { text: '跨 Flock 共享数据', link: '/zh/guide/share-across-flocks' },
      ],
    },
    {
      text: '嵌入与 SDK',
      items: [
        { text: 'Python (pygoose)', link: '/zh/guide/embed/python' },
        { text: 'Rust 与 C11 ABI', link: '/zh/guide/embed/c-abi-and-rust' },
        { text: 'TS、Go 与 curl 客户端', link: '/zh/guide/embed/sdks' },
      ],
    },
    {
      text: '集群与运维',
      items: [
        { text: 'Coordinator 与无状态 Worker', link: '/zh/guide/cluster/coordinator-and-workers' },
        { text: 'Compose、Kubernetes 与 ECS', link: '/zh/guide/cluster/security-and-deployment' },
        { text: '集群运维手册', link: '/zh/guide/cluster/operations-runbook' },
        { text: '内存预算、缓存与落盘', link: '/zh/guide/caching-and-spill' },
        { text: '性能剖析与可观测性', link: '/zh/guide/profiling' },
      ],
    },
    {
      text: '参考（Reference）',
      items: [
        { text: 'v1.0 稳定接口与约定', link: '/zh/reference/stability' },
        { text: '参考手册速查目录', link: '/zh/reference/' },
      ],
    },
  ],
  '/zh/reference/': [
    {
      text: '01 · 稳定契约与术语',
      items: [
        { text: '参考手册速查目录', link: '/zh/reference/' },
        { text: 'v1.0 稳定接口与环境变量', link: '/zh/reference/stability' },
        { text: '术语表 (EN)', link: '/reference/glossary' },
      ],
    },
    {
      text: '02 · SQL 语言 (EN)',
      items: [
        { text: '查询语法 (EN)', link: '/reference/sql/queries' },
        { text: '数据类型与表达式 (EN)', link: '/reference/sql/data-types' },
        { text: 'SQL 类型规则 (EN)', link: '/reference/sql/type-rules' },
        { text: 'SQL 函数索引 (EN)', link: '/reference/sql/functions' },
        { text: 'DDL / DML 与维护 (EN)', link: '/reference/sql/dml-and-ddl' },
      ],
    },
    {
      text: '03 · CLI 与工作区配置',
      items: [
        { text: 'CLI 参考 (EN)', link: '/reference/cli' },
        { text: 'Workspace DSL (Goosefile)', link: '/zh/reference/workspace-dsl' },
      ],
    },
    {
      text: '04 · 服务协议与剖析格式',
      items: [
        { text: 'HTTP API、指标与控制台 (EN)', link: '/reference/api/protocols-and-console' },
        { text: 'Profile 格式 (goose-profile-v1)', link: '/zh/reference/profile-format' },
      ],
    },
    {
      text: '05 · 客户端 API 与 ABI (EN)',
      items: [
        { text: 'Python API (pygoose) (EN)', link: '/reference/clients/python' },
        { text: 'C11 ABI (goose.h) (EN)', link: '/reference/clients/c-abi' },
      ],
    },
    {
      text: '06 · 存储与格式 (EN)',
      items: [
        { text: '开放格式 (Parquet / Iceberg) (EN)', link: '/reference/formats/open-formats' },
        { text: '原生 .goose 格式 (EN)', link: '/reference/formats/goose-format' },
      ],
    },
  ],
  '/zh/architecture/': [
    {
      text: '第一卷 · 全局观',
      items: [
        { text: '1. 一条查询的生命周期', link: '/zh/architecture/' },
        { text: '2. Crate 边界与依赖纪律', link: '/zh/architecture/crates' },
      ],
    },
    {
      text: '第二卷 · 编译与规划',
      items: [
        { text: '3. SQL 前端', link: '/zh/architecture/sql' },
        { text: '4. 类型、列式向量与函数', link: '/zh/architecture/types' },
        { text: '5. 两阶段优化器', link: '/zh/architecture/optimizer' },
        { text: '6. 物理规划与属性强制', link: '/zh/architecture/physical-plan' },
      ],
    },
    {
      text: '第三卷 · 执行与资源治理',
      items: [
        { text: '7. Morsel 执行引擎', link: '/zh/architecture/execution' },
        { text: '8. 内存预算与外部落盘', link: '/zh/architecture/memory' },
      ],
    },
    {
      text: '第四卷 · 存储与格式',
      items: [
        { text: '9. 存储、缓存与 I/O 调度', link: '/zh/architecture/storage' },
        { text: '10. .goose 线协议规范 (EN)', link: '/architecture/goose-format-spec' },
      ],
    },
    {
      text: '第五卷 · 分布式、控制面与护栏',
      items: [
        { text: '11. 分布式阶段与 Shuffle', link: '/zh/architecture/distributed' },
        { text: '12. Flock 算力控制面', link: '/zh/architecture/compute-control-plane' },
        { text: '13. Coordinator 与 CLI', link: '/zh/architecture/coordinator' },
        { text: '14. 嵌入与 C11 ABI', link: '/zh/architecture/embedding' },
        { text: '15. 安全与多租户隔离', link: '/zh/architecture/security' },
        { text: '16. 可观测性与剖析流水线', link: '/zh/architecture/observability' },
        { text: '17. 验证体系与测试', link: '/zh/architecture/testing' },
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
