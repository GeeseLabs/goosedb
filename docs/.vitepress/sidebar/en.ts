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
  { text: 'Reference', link: '/reference/', activeMatch: '^/reference/' },
  { text: 'Architecture', link: '/architecture/', activeMatch: '^/architecture/' },
  { text: 'Benchmarks', link: '/benchmarks/', activeMatch: '^/benchmarks/' },
  { text: 'Blog', link: '/blog/', activeMatch: '^/blog/' },
  {
    text: 'v1.0-rc',
    items: [
      { text: 'v1.0 Stability Policy', link: '/reference/stability' },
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
      text: 'Lakehouse recipes',
      items: [
        { text: 'Real-time CDC & incremental serving', link: '/guide/recipes/cdc-to-serving' },
        { text: 'Governance, masking & sharing', link: '/guide/recipes/governance-and-sharing' },
        { text: 'Idempotent pipelines & cost control', link: '/guide/recipes/idempotent-pipelines' },
        { text: 'BI, AI agents & 24/7 maintenance', link: '/guide/recipes/bi-agents-and-maintenance' },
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
      text: 'SQL',
      items: [
        { text: 'Overview', link: '/reference/' },
        { text: 'SELECT & Queries', link: '/reference/sql/queries' },
        { text: 'DDL, DML & OPTIMIZE', link: '/reference/sql/dml-and-ddl' },
        { text: 'System Views & Settings', link: '/reference/sql/system-views' },
        { text: 'Data Types', link: '/reference/sql/data-types' },
        { text: 'Type Coercion Rules', link: '/reference/sql/type-rules' },
        { text: 'Functions', link: '/reference/sql/functions' },
      ],
    },
    {
      text: 'CLI & Configuration',
      items: [
        { text: 'CLI (goose)', link: '/reference/cli' },
        { text: 'Goosefile.toml', link: '/reference/workspace-dsl' },
        { text: 'goose.toml & Env Vars', link: '/reference/configuration' },
      ],
    },
    {
      text: 'APIs & SDKs',
      items: [
        { text: 'HTTP API & Web Console', link: '/reference/api/protocols-and-console' },
        { text: 'Python (pygoose)', link: '/reference/clients/python' },
        { text: 'Go & TypeScript SDKs', link: '/reference/clients/sdks' },
        { text: 'C11 ABI (goose.h)', link: '/reference/clients/c-abi' },
      ],
    },
    {
      text: 'Formats',
      items: [
        { text: 'Parquet, Iceberg, CSV & JSONL', link: '/reference/formats/open-formats' },
        { text: 'Native .goose Format', link: '/reference/formats/goose-format' },
        { text: 'Profile Format (.gprof.jsonl)', link: '/reference/profile-format' },
      ],
    },
    {
      text: 'Appendix',
      items: [
        { text: 'v1.0 Stability Policy', link: '/reference/stability' },
        { text: 'Glossary', link: '/reference/glossary' },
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
