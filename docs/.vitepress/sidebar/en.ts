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

export const navEn: DefaultTheme.NavItem[] = [
  { text: 'Guide', link: '/guide/', activeMatch: '^/guide/' },
  {
    text: 'Reference',
    activeMatch: '^/reference/',
    items: [
      { text: 'Reference Catalog', link: '/reference/' },
      { text: '01 · Stability & Glossary', link: '/reference/stability' },
      { text: '02 · SQL & Functions', link: '/reference/sql/queries' },
      { text: '03 · CLI & Goosefile', link: '/reference/cli' },
      { text: '04 · HTTP API, Console & Profile', link: '/reference/api/protocols-and-console' },
      { text: '05 · Python & C11 APIs', link: '/reference/clients/python' },
      { text: '06 · File & Table Formats', link: '/reference/formats/open-formats' },
    ],
  },
  { text: 'Architecture', link: '/architecture/', activeMatch: '^/architecture/' },
  { text: 'Benchmarks', link: '/benchmarks/', activeMatch: '^/benchmarks/' },
  { text: 'Blog', link: '/blog/', activeMatch: '^/blog/' },
  {
    text: 'v1.0-rc',
    items: [
      { text: 'v1.0 Stability & Contracts', link: '/reference/stability' },
      { text: 'Installation & Source Build', link: '/guide/installation' },
      { text: 'Contributing', link: '/contributing/' },
      { text: 'Changelog (GitHub)', link: 'https://github.com/GeeseLabs/GooseDB/blob/main/CHANGELOG.md' },
    ],
  },
]

export const sidebarEn: DefaultTheme.Sidebar = {
  '/guide/': [
    {
      text: 'Start',
      items: [
        { text: 'Overview & role selector', link: '/guide/' },
        { text: 'Query in 60 seconds', link: '/guide/quickstart' },
        { text: 'Installation & platforms', link: '/guide/installation' },
        { text: 'Sample datasets', link: '/guide/sample-datasets' },
      ],
    },
    {
      text: 'Daily playbooks by role',
      items: [
        { text: 'Data Analyst & BI', link: '/guide/roles/analyst' },
        { text: 'Data Scientist & ML', link: '/guide/roles/data-scientist' },
        { text: 'Data Engineer & Lakehouse', link: '/guide/roles/data-engineer' },
        { text: 'App & AI Agent Developer', link: '/guide/roles/app-and-agent' },
        { text: 'Platform & Cluster Operator', link: '/guide/roles/operator' },
      ],
    },
    {
      text: 'Query & data',
      items: [
        { text: 'CLI & interactive REPL', link: '/guide/cli-and-repl' },
        { text: 'Parquet, Iceberg & S3', link: '/guide/data-sources' },
        { text: 'From local to cluster', link: '/guide/local-to-cluster' },
        { text: 'Share data across Flocks', link: '/guide/share-across-flocks' },
      ],
    },
    {
      text: 'Embed & SDKs',
      items: [
        { text: 'Python (pygoose)', link: '/guide/embed/python' },
        { text: 'Rust & C11 ABI', link: '/guide/embed/c-abi-and-rust' },
        { text: 'TypeScript, Go & curl', link: '/guide/embed/sdks' },
      ],
    },
    {
      text: 'Cluster & operations',
      items: [
        { text: 'Coordinator & workers', link: '/guide/cluster/coordinator-and-workers' },
        { text: 'Compose, Kubernetes & ECS', link: '/guide/cluster/security-and-deployment' },
        { text: 'Operations runbook', link: '/guide/cluster/operations-runbook' },
        { text: 'Memory budgets, cache & spill', link: '/guide/caching-and-spill' },
        { text: 'Profiling & observability', link: '/guide/profiling' },
      ],
    },
    {
      text: 'Reference',
      items: [
        { text: 'v1.0 Stability & contracts', link: '/reference/stability' },
        { text: 'CLI, SQL & API Reference', link: '/reference/' },
      ],
    },
  ],
  '/reference/': [
    {
      text: '01 · Contracts & Glossary',
      items: [
        { text: 'Reference Catalog', link: '/reference/' },
        { text: 'v1.0 Stability & Env Vars', link: '/reference/stability' },
        { text: 'Glossary', link: '/reference/glossary' },
      ],
    },
    {
      text: '02 · SQL Language',
      items: [
        { text: 'Query syntax', link: '/reference/sql/queries' },
        { text: 'Data types & expressions', link: '/reference/sql/data-types' },
        { text: 'SQL type rules', link: '/reference/sql/type-rules' },
        { text: 'Functions reference', link: '/reference/sql/functions' },
        { text: 'DDL, DML & maintenance', link: '/reference/sql/dml-and-ddl' },
      ],
    },
    {
      text: '03 · CLI & Configuration',
      items: [
        { text: 'CLI reference (goose)', link: '/reference/cli' },
        { text: 'Workspace DSL (Goosefile)', link: '/reference/workspace-dsl' },
      ],
    },
    {
      text: '04 · Service Protocols & Console',
      items: [
        { text: 'HTTP API, metrics & Console', link: '/reference/api/protocols-and-console' },
        { text: 'Profile format (goose-profile-v1)', link: '/reference/profile-format' },
      ],
    },
    {
      text: '05 · Client APIs & ABI',
      items: [
        { text: 'Python API (pygoose)', link: '/reference/clients/python' },
        { text: 'C11 ABI (goose.h)', link: '/reference/clients/c-abi' },
      ],
    },
    {
      text: '06 · Storage & Formats',
      items: [
        { text: 'Open formats (Parquet, Iceberg, CSV, JSON)', link: '/reference/formats/open-formats' },
        { text: 'Native .goose format', link: '/reference/formats/goose-format' },
      ],
    },
  ],
  '/architecture/': [
    {
      text: 'Part I · Big Picture',
      items: [
        { text: '1. Life of a Query', link: '/architecture/' },
        { text: '2. Crate Boundaries & Discipline', link: '/architecture/crates' },
      ],
    },
    {
      text: 'Part II · Compile & Plan',
      items: [
        { text: '3. SQL Front End', link: '/architecture/sql' },
        { text: '4. Types, Vectors & Functions', link: '/architecture/types' },
        { text: '5. Two-Pass Optimizer', link: '/architecture/optimizer' },
        { text: '6. Physical Planning', link: '/architecture/physical-plan' },
      ],
    },
    {
      text: 'Part III · Execute & Govern',
      items: [
        { text: '7. Morsel Execution Engine', link: '/architecture/execution' },
        { text: '8. Memory & External Spill', link: '/architecture/memory' },
      ],
    },
    {
      text: 'Part IV · Storage & Formats',
      items: [
        { text: '9. Storage, Cache & I/O Scheduling', link: '/architecture/storage' },
        { text: '10. .goose Wire Specification', link: '/architecture/goose-format-spec' },
      ],
    },
    {
      text: 'Part V · Scale-Out & Surfaces',
      items: [
        { text: '11. Distributed Stages & Shuffle', link: '/architecture/distributed' },
        { text: '12. Flock Control Plane', link: '/architecture/compute-control-plane' },
        { text: '13. Coordinator & CLI', link: '/architecture/coordinator' },
        { text: '14. Embedding & C11 ABI', link: '/architecture/embedding' },
        { text: '15. Security & Multi-Tenancy', link: '/architecture/security' },
        { text: '16. Observability & Profile Pipeline', link: '/architecture/observability' },
        { text: '17. Verification & Testing', link: '/architecture/testing' },
      ],
    },
  ],
  '/benchmarks/': [
    {
      text: 'Benchmarks',
      items: [
        { text: 'Performance', link: '/benchmarks/' },
        { text: 'Scale-Out', link: '/benchmarks/scale-out' },
        { text: 'Cloud Cost', link: '/benchmarks/cost' },
        { text: 'Operators & functions', link: '/benchmarks/operators' },
        { text: 'Execution flow (Q9 & Q1)', link: '/benchmarks/flow' },
        { text: 'Reproduce', link: '/benchmarks/reproduce' },
      ],
    },
  ],
  '/contributing/': [
    {
      text: 'Contributing',
      items: [
        { text: 'Contributing guide', link: '/contributing/' },
        { text: 'Documentation style guide', link: '/contributing/doc-style' },
      ],
    },
  ],
}
