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

export interface TagInfo {
  id: string
  en: string
  zh: string
}

export const ALLOWED_TAGS: Record<string, TagInfo> = {
  announcement: { id: 'announcement', en: 'Announcement', zh: '公告' },
  architecture: { id: 'architecture', en: 'Architecture', zh: '架构' },
  benchmarks: { id: 'benchmarks', en: 'Benchmarks', zh: '基准测试' },
  distributed: { id: 'distributed', en: 'Distributed', zh: '分布式' },
  engineering: { id: 'engineering', en: 'Engineering', zh: '工程实践' },
  execution: { id: 'execution', en: 'Execution', zh: '执行引擎' },
  memory: { id: 'memory', en: 'Memory', zh: '内存管理' },
  optimizer: { id: 'optimizer', en: 'Optimizer', zh: '优化器' },
  performance: { id: 'performance', en: 'Performance', zh: '性能' },
  release: { id: 'release', en: 'Release', zh: '版本发布' },
  sql: { id: 'sql', en: 'SQL', zh: 'SQL' },
  storage: { id: 'storage', en: 'Storage', zh: '存储格式' },
}

export const ALLOWED_TAG_IDS = Object.keys(ALLOWED_TAGS)
