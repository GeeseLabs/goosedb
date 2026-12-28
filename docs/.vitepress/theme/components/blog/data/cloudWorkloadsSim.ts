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

// Verified TPC-H SF20 Cold-S3 cross-machine measurements (i4i / i7i / i8g)
// and deterministic simulation helpers for the cloud-workloads blog widgets.

export interface QueryHostMetrics {
  /** Wall-clock latency in seconds */
  readonly w: number
  /** Process CPU core-seconds */
  readonly c: number
  /** Kernel NIC RX wire bytes in GiB */
  readonly rx: number
  /** Sustained wire ingress rate in Gbps */
  readonly gbps: number
}

export interface AggregateHostMetrics extends QueryHostMetrics {
  /** Median query latency in seconds */
  readonly med: number
  /** Mean active logical cores (total CPU / total wall) */
  readonly util: number
}

export type HostKey = 'i4i' | 'i7i' | 'i8g'
export type StorageMode = 'goose' | 'pq_adapt' | 'pq_serial'

export type QueryRegime =
  | 'COMPUTE-BOUND'
  | 'COMPUTE-DECODE'
  | 'NIC-BW-BOUND'
  | 'S3-RTT-FLOOR'
  | 'MULTI-STAGE-TAIL'
  | 'SERIAL-RTT-MASKED'

export interface HostSpec {
  readonly key: HostKey
  readonly name: string
  readonly arch: string
  readonly specZh: string
  readonly specEn: string
  readonly nicCap: number
  readonly physicalCores: number
}

export const HOST_SPECS: readonly HostSpec[] = [
  {
    key: 'i4i',
    name: 'i4i.xlarge',
    arch: 'Ice Lake',
    specZh: '2核4线程 · 12.5G 网卡',
    specEn: '2C/4T · 12.5G NIC',
    nicCap: 12.5,
    physicalCores: 2,
  },
  {
    key: 'i7i',
    name: 'i7i.xlarge',
    arch: 'Sapphire Rapids',
    specZh: '2核4线程 · 12.5G 网卡',
    specEn: '2C/4T · 12.5G NIC',
    nicCap: 12.5,
    physicalCores: 2,
  },
  {
    key: 'i8g',
    name: 'i8g.xlarge',
    arch: 'Graviton4',
    specZh: '4真物理核 · 10G 网卡',
    specEn: '4 Physical · 10G NIC',
    nicCap: 10.0,
    physicalCores: 4,
  },
] as const

export const QIDS = [
  'Q01', 'Q02', 'Q03', 'Q04', 'Q05', 'Q06', 'Q07', 'Q08', 'Q09', 'Q10', 'Q11',
  'Q12', 'Q13', 'Q14', 'Q15', 'Q16', 'Q17', 'Q18', 'Q19', 'Q20', 'Q21', 'Q22',
] as const

export type QueryId = (typeof QIDS)[number]

export type ModeDataset = Record<QueryId, Partial<Record<HostKey, QueryHostMetrics>> & {
  i4i: QueryHostMetrics
  i8g: QueryHostMetrics
}>

export const MEASURED_SF20: Record<StorageMode, ModeDataset> = {
  goose: {
    Q01: { i4i: { w: 2.481, c: 7.42, rx: 0.768, gbps: 2.66 }, i7i: { w: 1.818, c: 4.68, rx: 0.766, gbps: 3.62 }, i8g: { w: 1.551, c: 3.73, rx: 0.764, gbps: 4.23 } },
    Q02: { i4i: { w: 1.31, c: 0.77, rx: 0.11, gbps: 0.72 }, i7i: { w: 1.285, c: 0.52, rx: 0.11, gbps: 0.73 }, i8g: { w: 1.667, c: 0.41, rx: 0.11, gbps: 0.56 } },
    Q03: { i4i: { w: 1.949, c: 4.9, rx: 0.912, gbps: 4.02 }, i7i: { w: 1.698, c: 3.65, rx: 0.907, gbps: 4.59 }, i8g: { w: 1.724, c: 2.72, rx: 0.905, gbps: 4.51 } },
    Q04: { i4i: { w: 1.626, c: 3.8, rx: 0.612, gbps: 3.23 }, i7i: { w: 1.419, c: 2.78, rx: 0.608, gbps: 3.68 }, i8g: { w: 1.321, c: 2.14, rx: 0.606, gbps: 3.94 } },
    Q05: { i4i: { w: 2.962, c: 6.29, rx: 0.998, gbps: 2.9 }, i7i: { w: 2.526, c: 4.55, rx: 0.992, gbps: 3.37 }, i8g: { w: 2.503, c: 3.4, rx: 0.99, gbps: 3.4 } },
    Q06: { i4i: { w: 1.055, c: 3.04, rx: 0.66, gbps: 5.38 }, i7i: { w: 0.855, c: 2.12, rx: 0.655, gbps: 6.59 }, i8g: { w: 1.033, c: 1.69, rx: 0.654, gbps: 5.44 } },
    Q07: { i4i: { w: 2.847, c: 6.55, rx: 1.132, gbps: 3.41 }, i7i: { w: 2.605, c: 4.67, rx: 1.121, gbps: 3.7 }, i8g: { w: 2.263, c: 3.61, rx: 1.123, gbps: 4.26 } },
    Q08: { i4i: { w: 3.145, c: 6.13, rx: 1.333, gbps: 3.64 }, i7i: { w: 2.782, c: 4.4, rx: 1.314, gbps: 4.06 }, i8g: { w: 3.043, c: 3.8, rx: 1.322, gbps: 3.73 } },
    Q09: { i4i: { w: 4.192, c: 10.86, rx: 1.496, gbps: 3.07 }, i7i: { w: 3.478, c: 7.63, rx: 1.485, gbps: 3.67 }, i8g: { w: 3.544, c: 6.23, rx: 1.488, gbps: 3.61 } },
    Q10: { i4i: { w: 2.988, c: 7.23, rx: 1.053, gbps: 3.03 }, i7i: { w: 2.709, c: 4.94, rx: 1.019, gbps: 3.23 }, i8g: { w: 2.803, c: 4.0, rx: 1.037, gbps: 3.18 } },
    Q11: { i4i: { w: 1.308, c: 0.7, rx: 0.108, gbps: 0.71 }, i7i: { w: 1.177, c: 0.51, rx: 0.107, gbps: 0.78 }, i8g: { w: 1.133, c: 0.41, rx: 0.107, gbps: 0.81 } },
    Q12: { i4i: { w: 1.995, c: 5.03, rx: 0.813, gbps: 3.5 }, i7i: { w: 1.469, c: 3.47, rx: 0.807, gbps: 4.72 }, i8g: { w: 1.551, c: 2.78, rx: 0.809, gbps: 4.48 } },
    Q13: { i4i: { w: 2.222, c: 6.82, rx: 0.606, gbps: 2.34 }, i7i: { w: 1.724, c: 4.88, rx: 0.6, gbps: 2.99 }, i8g: { w: 1.487, c: 3.78, rx: 0.602, gbps: 3.48 } },
    Q14: { i4i: { w: 1.35, c: 3.54, rx: 0.898, gbps: 5.72 }, i7i: { w: 1.497, c: 2.64, rx: 0.891, gbps: 5.11 }, i8g: { w: 1.391, c: 2.32, rx: 0.896, gbps: 5.53 } },
    Q15: { i4i: { w: 1.489, c: 3.37, rx: 0.835, gbps: 4.81 }, i7i: { w: 1.247, c: 2.52, rx: 0.827, gbps: 5.7 }, i8g: { w: 1.262, c: 2.15, rx: 0.831, gbps: 5.66 } },
    Q16: { i4i: { w: 0.998, c: 1.24, rx: 0.071, gbps: 0.61 }, i7i: { w: 1.026, c: 0.91, rx: 0.07, gbps: 0.59 }, i8g: { w: 1.034, c: 0.7, rx: 0.07, gbps: 0.58 } },
    Q17: { i4i: { w: 1.47, c: 3.42, rx: 0.755, gbps: 4.41 }, i7i: { w: 1.177, c: 2.39, rx: 0.749, gbps: 5.46 }, i8g: { w: 1.331, c: 2.19, rx: 0.753, gbps: 4.86 } },
    Q18: { i4i: { w: 3.284, c: 9.81, rx: 0.526, gbps: 1.37 }, i7i: { w: 2.445, c: 6.25, rx: 0.522, gbps: 1.83 }, i8g: { w: 2.327, c: 5.89, rx: 0.526, gbps: 1.94 } },
    Q19: { i4i: { w: 1.542, c: 4.2, rx: 0.891, gbps: 4.96 }, i7i: { w: 1.245, c: 2.92, rx: 0.885, gbps: 6.11 }, i8g: { w: 1.575, c: 2.49, rx: 0.892, gbps: 4.87 } },
    Q20: { i4i: { w: 2.353, c: 4.33, rx: 1.002, gbps: 3.66 }, i7i: { w: 2.238, c: 3.23, rx: 0.998, gbps: 3.83 }, i8g: { w: 2.405, c: 2.76, rx: 1.007, gbps: 3.6 } },
    Q21: { i4i: { w: 4.031, c: 11.39, rx: 1.916, gbps: 4.08 }, i7i: { w: 3.356, c: 8.34, rx: 1.915, gbps: 4.9 }, i8g: { w: 3.153, c: 6.86, rx: 1.93, gbps: 5.26 } },
    Q22: { i4i: { w: 0.826, c: 1.24, rx: 0.114, gbps: 1.19 }, i7i: { w: 1.01, c: 0.86, rx: 0.114, gbps: 0.97 }, i8g: { w: 0.837, c: 0.65, rx: 0.115, gbps: 1.18 } },
  },
  pq_adapt: {
    Q01: { i4i: { w: 4.449, c: 12.05, rx: 0.981, gbps: 1.89 }, i8g: { w: 2.701, c: 6.44, rx: 0.981, gbps: 3.12 } },
    Q02: { i4i: { w: 2.24, c: 1.61, rx: 0.191, gbps: 0.73 }, i8g: { w: 1.889, c: 1.01, rx: 0.192, gbps: 0.87 } },
    Q03: { i4i: { w: 4.817, c: 10.6, rx: 1.366, gbps: 2.44 }, i8g: { w: 3.824, c: 6.18, rx: 1.371, gbps: 3.08 } },
    Q04: { i4i: { w: 3.194, c: 5.21, rx: 0.691, gbps: 1.86 }, i8g: { w: 2.787, c: 3.46, rx: 0.695, gbps: 2.14 } },
    Q05: { i4i: { w: 5.942, c: 12.96, rx: 1.732, gbps: 2.5 }, i8g: { w: 4.791, c: 7.87, rx: 1.734, gbps: 3.11 } },
    Q06: { i4i: { w: 2.51, c: 5.38, rx: 0.97, gbps: 3.32 }, i8g: { w: 1.885, c: 3.34, rx: 0.973, gbps: 4.43 } },
    Q07: { i4i: { w: 5.605, c: 13.83, rx: 1.935, gbps: 2.97 }, i8g: { w: 4.259, c: 8.09, rx: 1.934, gbps: 3.9 } },
    Q08: { i4i: { w: 7.387, c: 16.01, rx: 2.357, gbps: 2.74 }, i8g: { w: 5.947, c: 9.69, rx: 2.358, gbps: 3.41 } },
    Q09: { i4i: { w: 8.368, c: 20.9, rx: 2.403, gbps: 2.47 }, i8g: { w: 6.74, c: 12.25, rx: 2.396, gbps: 3.05 } },
    Q10: { i4i: { w: 6.184, c: 12.39, rx: 1.347, gbps: 1.87 }, i8g: { w: 7.501, c: 7.8, rx: 1.36, gbps: 1.56 } },
    Q11: { i4i: { w: 1.78, c: 1.52, rx: 0.168, gbps: 0.81 }, i8g: { w: 2.027, c: 0.93, rx: 0.169, gbps: 0.72 } },
    Q12: { i4i: { w: 3.307, c: 6.21, rx: 0.893, gbps: 2.32 }, i8g: { w: 5.694, c: 3.72, rx: 0.896, gbps: 1.35 } },
    Q13: { i4i: { w: 3.225, c: 10.5, rx: 0.664, gbps: 1.77 }, i8g: { w: 2.079, c: 5.73, rx: 0.667, gbps: 2.75 } },
    Q14: { i4i: { w: 4.05, c: 9.79, rx: 1.513, gbps: 3.21 }, i8g: { w: 3.148, c: 5.81, rx: 1.513, gbps: 4.13 } },
    Q15: { i4i: { w: 3.566, c: 8.71, rx: 1.493, gbps: 3.6 }, i8g: { w: 2.865, c: 5.47, rx: 1.505, gbps: 4.51 } },
    Q16: { i4i: { w: 1.427, c: 1.99, rx: 0.094, gbps: 0.56 }, i8g: { w: 1.427, c: 1.18, rx: 0.094, gbps: 0.57 } },
    Q17: { i4i: { w: 4.944, c: 9.54, rx: 1.298, gbps: 2.26 }, i8g: { w: 4.024, c: 5.61, rx: 1.299, gbps: 2.77 } },
    Q18: { i4i: { w: 5.452, c: 15.03, rx: 0.748, gbps: 1.18 }, i8g: { w: 3.711, c: 8.26, rx: 0.745, gbps: 1.73 } },
    Q19: { i4i: { w: 20.504, c: 9.77, rx: 1.414, gbps: 0.59 }, i8g: { w: 19.994, c: 7.21, rx: 1.414, gbps: 0.61 } },
    Q20: { i4i: { w: 21.677, c: 10.69, rx: 1.542, gbps: 0.61 }, i8g: { w: 7.782, c: 7.0, rx: 1.574, gbps: 1.74 } },
    Q21: { i4i: { w: 9.552, c: 22.62, rx: 2.946, gbps: 2.65 }, i8g: { w: 7.919, c: 13.75, rx: 2.935, gbps: 3.18 } },
    Q22: { i4i: { w: 1.124, c: 2.46, rx: 0.205, gbps: 1.56 }, i8g: { w: 1.071, c: 1.38, rx: 0.204, gbps: 1.64 } },
  },
  pq_serial: {
    Q01: { i4i: { w: 4.067, c: 10.9, rx: 0.976, gbps: 2.06 }, i7i: { w: 2.9, c: 6.98, rx: 0.966, gbps: 2.86 }, i8g: { w: 2.727, c: 6.33, rx: 0.978, gbps: 3.08 } },
    Q02: { i4i: { w: 5.787, c: 1.39, rx: 0.165, gbps: 0.24 }, i7i: { w: 5.72, c: 1.12, rx: 0.165, gbps: 0.25 }, i8g: { w: 5.705, c: 1.17, rx: 0.166, gbps: 0.25 } },
    Q03: { i4i: { w: 19.839, c: 9.46, rx: 1.293, gbps: 0.56 }, i7i: { w: 19.133, c: 6.79, rx: 1.288, gbps: 0.58 }, i8g: { w: 19.223, c: 6.79, rx: 1.298, gbps: 0.58 } },
    Q04: { i4i: { w: 21.481, c: 4.84, rx: 0.689, gbps: 0.28 }, i7i: { w: 21.292, c: 4.13, rx: 0.694, gbps: 0.28 }, i8g: { w: 21.274, c: 3.98, rx: 0.694, gbps: 0.28 } },
    Q05: { i4i: { w: 23.737, c: 10.64, rx: 1.633, gbps: 0.59 }, i7i: { w: 23.348, c: 8.13, rx: 1.632, gbps: 0.6 }, i8g: { w: 23.98, c: 8.73, rx: 1.633, gbps: 0.58 } },
    Q06: { i4i: { w: 17.624, c: 5.47, rx: 0.978, gbps: 0.48 }, i7i: { w: 17.332, c: 4.14, rx: 0.971, gbps: 0.48 }, i8g: { w: 18.309, c: 4.18, rx: 0.974, gbps: 0.46 } },
    Q07: { i4i: { w: 20.368, c: 12.04, rx: 1.777, gbps: 0.75 }, i7i: { w: 19.416, c: 8.33, rx: 1.763, gbps: 0.78 }, i8g: { w: 19.562, c: 8.72, rx: 1.759, gbps: 0.77 } },
    Q08: { i4i: { w: 26.158, c: 13.17, rx: 2.367, gbps: 0.78 }, i7i: { w: 25.053, c: 9.86, rx: 2.365, gbps: 0.81 }, i8g: { w: 25.872, c: 10.82, rx: 2.364, gbps: 0.78 } },
    Q09: { i4i: { w: 25.745, c: 17.37, rx: 2.38, gbps: 0.79 }, i7i: { w: 26.247, c: 13.13, rx: 2.389, gbps: 0.78 }, i8g: { w: 25.506, c: 13.52, rx: 2.384, gbps: 0.8 } },
    Q10: { i4i: { w: 24.247, c: 10.75, rx: 1.309, gbps: 0.46 }, i7i: { w: 24.616, c: 8.37, rx: 1.307, gbps: 0.46 }, i8g: { w: 23.999, c: 8.28, rx: 1.312, gbps: 0.47 } },
    Q11: { i4i: { w: 5.351, c: 1.43, rx: 0.168, gbps: 0.27 }, i7i: { w: 5.299, c: 1.17, rx: 0.168, gbps: 0.27 }, i8g: { w: 5.258, c: 1.1, rx: 0.169, gbps: 0.28 } },
    Q12: { i4i: { w: 22.077, c: 5.82, rx: 0.9, gbps: 0.35 }, i7i: { w: 22.274, c: 4.72, rx: 0.896, gbps: 0.35 }, i8g: { w: 22.038, c: 4.53, rx: 0.898, gbps: 0.35 } },
    Q13: { i4i: { w: 3.03, c: 9.92, rx: 0.666, gbps: 1.89 }, i7i: { w: 2.334, c: 6.66, rx: 0.666, gbps: 2.45 }, i8g: { w: 2.006, c: 5.61, rx: 0.664, gbps: 2.84 } },
    Q14: { i4i: { w: 19.178, c: 7.92, rx: 1.44, gbps: 0.64 }, i7i: { w: 18.997, c: 5.96, rx: 1.435, gbps: 0.65 }, i8g: { w: 19.321, c: 6.23, rx: 1.439, gbps: 0.64 } },
    Q15: { i4i: { w: 18.942, c: 7.32, rx: 1.428, gbps: 0.65 }, i7i: { w: 18.939, c: 5.62, rx: 1.428, gbps: 0.65 }, i8g: { w: 19.25, c: 5.93, rx: 1.436, gbps: 0.64 } },
    Q16: { i4i: { w: 1.451, c: 1.86, rx: 0.094, gbps: 0.56 }, i7i: { w: 1.59, c: 1.38, rx: 0.094, gbps: 0.51 }, i8g: { w: 1.278, c: 1.18, rx: 0.094, gbps: 0.63 } },
    Q17: { i4i: { w: 20.2, c: 7.52, rx: 1.297, gbps: 0.55 }, i7i: { w: 20.728, c: 5.75, rx: 1.3, gbps: 0.54 }, i8g: { w: 20.159, c: 6.02, rx: 1.303, gbps: 0.56 } },
    Q18: { i4i: { w: 8.606, c: 12.51, rx: 0.741, gbps: 0.74 }, i7i: { w: 7.626, c: 8.41, rx: 0.745, gbps: 0.84 }, i8g: { w: 7.538, c: 8.42, rx: 0.752, gbps: 0.86 } },
    Q19: { i4i: { w: 19.541, c: 8.73, rx: 1.325, gbps: 0.58 }, i7i: { w: 18.935, c: 6.73, rx: 1.328, gbps: 0.6 }, i8g: { w: 19.784, c: 7.21, rx: 1.333, gbps: 0.58 } },
    Q20: { i4i: { w: 23.059, c: 9.85, rx: 1.536, gbps: 0.57 }, i7i: { w: 23.561, c: 7.43, rx: 1.54, gbps: 0.56 }, i8g: { w: 23.156, c: 7.45, rx: 1.531, gbps: 0.57 } },
    Q21: { i4i: { w: 55.353, c: 19.84, rx: 2.939, gbps: 0.46 }, i7i: { w: 53.623, c: 15.32, rx: 2.936, gbps: 0.47 }, i8g: { w: 54.103, c: 15.09, rx: 2.935, gbps: 0.47 } },
    Q22: { i4i: { w: 1.168, c: 2.5, rx: 0.205, gbps: 1.51 }, i7i: { w: 0.944, c: 1.68, rx: 0.205, gbps: 1.86 }, i8g: { w: 1.044, c: 1.37, rx: 0.204, gbps: 1.68 } },
  },
}

export interface ConcurrencyPoint {
  readonly n: 1 | 2 | 4
  readonly med: number
  readonly max: number
  readonly refMed: number
  readonly totCpu: number
  readonly copyCpu: number
  readonly totRx: number
  readonly copyRx: number
  readonly util: number
  readonly rssPct: number
  readonly rssText: string
}

export const CONCURRENCY_SWEEP: Record<1 | 2 | 4, ConcurrencyPoint> = {
  1: {
    n: 1,
    med: 1.972,
    max: 4.192,
    refMed: 3.3,
    totCpu: 112.08,
    copyCpu: 5.09,
    totRx: 17.61,
    copyRx: 0.8,
    util: 2.36,
    rssPct: 22,
    rssText: '1.4 / 32 GiB',
  },
  2: {
    n: 2,
    med: 2.917,
    max: 7.213,
    refMed: 4.99,
    totCpu: 222.43,
    copyCpu: 5.06,
    totRx: 35.08,
    copyRx: 0.797,
    util: 3.05,
    rssPct: 31,
    rssText: '2.1 / 32 GiB',
  },
  4: {
    n: 4,
    med: 4.533,
    max: 13.217,
    refMed: 10.68,
    totCpu: 443.65,
    copyCpu: 5.04,
    totRx: 70.07,
    copyRx: 0.796,
    util: 3.88,
    rssPct: 44,
    rssText: '3.4 / 32 GiB',
  },
}

export interface ColdS3Metrics {
  readonly bailout: boolean
  readonly naiveS: number
  readonly gooseS: number
  readonly wavesA: number
  readonly wavesB: number
  readonly wireGiB: number
  readonly inflightB: number
}

export function computeColdS3Metrics(mode: 'parquet' | 'goose', savingsPct: number): ColdS3Metrics {
  if (mode === 'goose') {
    return {
      bailout: false,
      naiveS: 19.44,
      gooseS: 1.56,
      wavesA: 275,
      wavesB: 10,
      wireGiB: 0.82,
      inflightB: 64,
    }
  }
  if (savingsPct === 12) {
    return {
      bailout: true,
      naiveS: 19.44,
      gooseS: 3.77,
      wavesA: 275,
      wavesB: 18,
      wireGiB: 1.33,
      inflightB: 64,
    }
  }
  const s = savingsPct / 100
  const hitFrac = Math.max(0.05, 1 - s * 0.92)
  const wavesA = Math.round(33 + hitFrac * 272)
  const naiveS = +(0.74 + wavesA * 0.068).toFixed(2)
  const bailout = savingsPct < 25
  const wavesB = bailout ? 18 : Math.max(12, Math.round(14 + hitFrac * 48))
  const wireGiB = bailout ? 1.33 : +(1.33 * (1 - s * 0.78)).toFixed(2)
  const gooseS = bailout ? 3.77 : +(1.45 + wireGiB * 1.55 + wavesB * 0.022).toFixed(2)
  const inflightB = bailout ? 64 : Math.max(16, Math.round(48 * (1 - s * 0.45)))
  return { bailout, naiveS, gooseS, wavesA, wavesB, wireGiB, inflightB }
}

export function getModeAggregate(
  mode: StorageMode,
): Record<HostKey, AggregateHostMetrics | null> {
  if (mode === 'goose') {
    return {
      i4i: { w: 47.42, med: 1.972, c: 112.08, rx: 17.61, gbps: 3.19, util: 2.36 },
      i7i: { w: 40.79, med: 1.598, c: 78.86, rx: 17.46, gbps: 3.68, util: 1.93 },
      i8g: { w: 40.94, med: 1.563, c: 64.71, rx: 17.54, gbps: 3.68, util: 1.58 },
    }
  }
  if (mode === 'pq_adapt') {
    return {
      i4i: { w: 131.3, med: 4.633, c: 219.77, rx: 26.95, gbps: 1.76, util: 1.67 },
      i7i: null,
      i8g: { w: 104.07, med: 3.768, c: 132.18, rx: 27.01, gbps: 2.23, util: 1.27 },
    }
  }
  return {
    i4i: { w: 387.0, med: 19.69, c: 191.2, rx: 26.3, gbps: 0.58, util: 0.49 },
    i7i: { w: 379.9, med: 19.065, c: 141.8, rx: 26.28, gbps: 0.59, util: 0.37 },
    i8g: { w: 381.1, med: 19.442, c: 142.7, rx: 26.32, gbps: 0.59, util: 0.37 },
  }
}

export function classifyQueryRegime(mode: StorageMode, qid: QueryId): QueryRegime {
  if (mode === 'pq_serial') {
    const d = MEASURED_SF20.pq_serial[qid]
    return d.i8g.w > 12 ? 'SERIAL-RTT-MASKED' : 'COMPUTE-BOUND'
  }
  if (mode === 'pq_adapt') {
    if (qid === 'Q19' || qid === 'Q20') return 'MULTI-STAGE-TAIL'
    if (MEASURED_SF20.pq_adapt[qid].i4i.rx < 0.25) return 'S3-RTT-FLOOR'
    return 'COMPUTE-DECODE'
  }
  const g = MEASURED_SF20.goose[qid]
  if (g.i8g.rx < 0.15) return 'S3-RTT-FLOOR'
  if (g.i7i && g.i7i.gbps >= 4.5 && g.i7i.w <= g.i8g.w + 0.04) return 'NIC-BW-BOUND'
  return 'COMPUTE-BOUND'
}
