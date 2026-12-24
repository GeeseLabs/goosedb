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

/**
 * Verified 121-query SF1000 (1 TB) per-query timings (seconds) on AWS us-east-1.
 * GooseDB single-commit 03e7a275 vs. Amazon Athena DuckDB Scales (120 DPU) & Athena Engine v3 (Trino).
 */
export interface ScaleoutQueryRow {
  id: string
  suite: 'tpch' | 'tpcds'
  hot160Pq: number
  hot160Gs?: number
  coldFill160Pq: number
  cold480Pq: number
  cold480Gs?: number
  athenaDuck: number
  athenaTrino: number
}

export const SCALEOUT_121Q_ROWS: ScaleoutQueryRow[] = [
  { id: 'Q01', suite: 'tpch', hot160Pq: 2.48, hot160Gs: 2.0, coldFill160Pq: 5.52, cold480Pq: 3.28, cold480Gs: 3.62, athenaDuck: 7.08, athenaTrino: 9.85 },
  { id: 'Q02', suite: 'tpch', hot160Pq: 1.34, hot160Gs: 1.22, coldFill160Pq: 3.56, cold480Pq: 2.94, cold480Gs: 3.54, athenaDuck: 10.28, athenaTrino: 10.04 },
  { id: 'Q03', suite: 'tpch', hot160Pq: 8.75, hot160Gs: 7.34, coldFill160Pq: 12.63, cold480Pq: 8.13, cold480Gs: 7.74, athenaDuck: 17.82, athenaTrino: 15.76 },
  { id: 'Q04', suite: 'tpch', hot160Pq: 6.73, hot160Gs: 4.64, coldFill160Pq: 8.79, cold480Pq: 7.0, cold480Gs: 5.17, athenaDuck: 11.3, athenaTrino: 23.0 },
  { id: 'Q05', suite: 'tpch', hot160Pq: 8.88, hot160Gs: 6.89, coldFill160Pq: 12.07, cold480Pq: 9.0, cold480Gs: 9.34, athenaDuck: 18.89, athenaTrino: 26.8 },
  { id: 'Q06', suite: 'tpch', hot160Pq: 3.03, hot160Gs: 1.19, coldFill160Pq: 2.99, cold480Pq: 4.95, cold480Gs: 2.55, athenaDuck: 6.26, athenaTrino: 30.89 },
  { id: 'Q07', suite: 'tpch', hot160Pq: 6.3, hot160Gs: 4.17, coldFill160Pq: 6.77, cold480Pq: 6.17, cold480Gs: 5.28, athenaDuck: 10.32, athenaTrino: 9.6 },
  { id: 'Q08', suite: 'tpch', hot160Pq: 5.7, hot160Gs: 3.36, coldFill160Pq: 7.91, cold480Pq: 10.95, cold480Gs: 6.9, athenaDuck: 19.45, athenaTrino: 24.01 },
  { id: 'Q09', suite: 'tpch', hot160Pq: 12.16, hot160Gs: 9.86, coldFill160Pq: 12.29, cold480Pq: 11.48, cold480Gs: 11.08, athenaDuck: 31.71, athenaTrino: 30.63 },
  { id: 'Q10', suite: 'tpch', hot160Pq: 9.21, hot160Gs: 6.64, coldFill160Pq: 9.42, cold480Pq: 6.96, cold480Gs: 6.83, athenaDuck: 16.48, athenaTrino: 12.49 },
  { id: 'Q11', suite: 'tpch', hot160Pq: 1.7, hot160Gs: 1.56, coldFill160Pq: 4.06, cold480Pq: 2.69, cold480Gs: 2.34, athenaDuck: 9.12, athenaTrino: 6.64 },
  { id: 'Q12', suite: 'tpch', hot160Pq: 6.56, hot160Gs: 3.84, coldFill160Pq: 7.33, cold480Pq: 7.49, cold480Gs: 5.06, athenaDuck: 11.08, athenaTrino: 16.52 },
  { id: 'Q13', suite: 'tpch', hot160Pq: 5.66, hot160Gs: 3.16, coldFill160Pq: 7.72, cold480Pq: 3.54, cold480Gs: 2.97, athenaDuck: 10.41, athenaTrino: 16.61 },
  { id: 'Q14', suite: 'tpch', hot160Pq: 4.29, hot160Gs: 3.47, coldFill160Pq: 4.1, cold480Pq: 6.46, cold480Gs: 5.5, athenaDuck: 7.66, athenaTrino: 8.02 },
  { id: 'Q15', suite: 'tpch', hot160Pq: 2.74, hot160Gs: 1.74, coldFill160Pq: 2.68, cold480Pq: 4.17, cold480Gs: 3.61, athenaDuck: 8.98, athenaTrino: 14.78 },
  { id: 'Q16', suite: 'tpch', hot160Pq: 3.29, hot160Gs: 3.24, coldFill160Pq: 3.28, cold480Pq: 2.64, cold480Gs: 2.47, athenaDuck: 10.31, athenaTrino: 6.27 },
  { id: 'Q17', suite: 'tpch', hot160Pq: 4.5, hot160Gs: 2.9, coldFill160Pq: 4.61, cold480Pq: 5.6, cold480Gs: 7.41, athenaDuck: 18.89, athenaTrino: 116.07 },
  { id: 'Q18', suite: 'tpch', hot160Pq: 8.33, hot160Gs: 6.49, coldFill160Pq: 11.09, cold480Pq: 6.64, cold480Gs: 5.57, athenaDuck: 13.38, athenaTrino: 58.69 },
  { id: 'Q19', suite: 'tpch', hot160Pq: 5.34, hot160Gs: 2.04, coldFill160Pq: 5.35, cold480Pq: 7.2, cold480Gs: 4.12, athenaDuck: 11.03, athenaTrino: 51.8 },
  { id: 'Q20', suite: 'tpch', hot160Pq: 5.63, hot160Gs: 4.94, coldFill160Pq: 5.61, cold480Pq: 10.86, cold480Gs: 6.63, athenaDuck: 15.88, athenaTrino: 12.99 },
  { id: 'Q21', suite: 'tpch', hot160Pq: 18.62, hot160Gs: 10.43, coldFill160Pq: 18.65, cold480Pq: 18.6, cold480Gs: 11.92, athenaDuck: 34.6, athenaTrino: 71.78 },
  { id: 'Q22', suite: 'tpch', hot160Pq: 1.84, hot160Gs: 1.21, coldFill160Pq: 1.78, cold480Pq: 1.73, cold480Gs: 1.3, athenaDuck: 13.17, athenaTrino: 5.66 },
  { id: 'DS01', suite: 'tpcds', hot160Pq: 2.14, coldFill160Pq: 2.94, cold480Pq: 2.97, athenaDuck: 9.61, athenaTrino: 6.92 },
  { id: 'DS02', suite: 'tpcds', hot160Pq: 1.01, coldFill160Pq: 2.53, cold480Pq: 1.23, athenaDuck: 12.8, athenaTrino: 10.92 },
  { id: 'DS03', suite: 'tpcds', hot160Pq: 1.5, coldFill160Pq: 4.06, cold480Pq: 2.12, athenaDuck: 8.16, athenaTrino: 9.82 },
  { id: 'DS04', suite: 'tpcds', hot160Pq: 7.2, coldFill160Pq: 8.42, cold480Pq: 5.23, athenaDuck: 19.91, athenaTrino: 28.9 },
  { id: 'DS05', suite: 'tpcds', hot160Pq: 3.64, coldFill160Pq: 4.16, cold480Pq: 3.86, athenaDuck: 16.1, athenaTrino: 11.78 },
  { id: 'DS06', suite: 'tpcds', hot160Pq: 2.11, coldFill160Pq: 2.99, cold480Pq: 2.19, athenaDuck: 9.64, athenaTrino: 7.98 },
  { id: 'DS07', suite: 'tpcds', hot160Pq: 1.87, coldFill160Pq: 2.83, cold480Pq: 2.72, athenaDuck: 7.49, athenaTrino: 8.59 },
  { id: 'DS08', suite: 'tpcds', hot160Pq: 1.5, coldFill160Pq: 2.09, cold480Pq: 2.3, athenaDuck: 10.06, athenaTrino: 7.89 },
  { id: 'DS09', suite: 'tpcds', hot160Pq: 3.25, coldFill160Pq: 4.01, cold480Pq: 1.38, athenaDuck: 17.22, athenaTrino: 8.78 },
  { id: 'DS10', suite: 'tpcds', hot160Pq: 1.33, coldFill160Pq: 1.83, cold480Pq: 2.17, athenaDuck: 12.06, athenaTrino: 7.21 },
  { id: 'DS11', suite: 'tpcds', hot160Pq: 4.71, coldFill160Pq: 4.66, cold480Pq: 3.27, athenaDuck: 18.42, athenaTrino: 22.8 },
  { id: 'DS12', suite: 'tpcds', hot160Pq: 0.66, coldFill160Pq: 0.81, cold480Pq: 2.29, athenaDuck: 8.98, athenaTrino: 5.83 },
  { id: 'DS13', suite: 'tpcds', hot160Pq: 8.17, coldFill160Pq: 8.89, cold480Pq: 10.59, athenaDuck: 8.27, athenaTrino: 11.25 },
  { id: 'DS14', suite: 'tpcds', hot160Pq: 7.95, coldFill160Pq: 7.96, cold480Pq: 6.35, athenaDuck: 12.94, athenaTrino: 44.71 },
  { id: 'DS15', suite: 'tpcds', hot160Pq: 0.57, coldFill160Pq: 0.73, cold480Pq: 1.24, athenaDuck: 3.16, athenaTrino: 3.9 },
  { id: 'DS16', suite: 'tpcds', hot160Pq: 2.18, coldFill160Pq: 3.57, cold480Pq: 3.3, athenaDuck: 8.35, athenaTrino: 6.65 },
  { id: 'DS17', suite: 'tpcds', hot160Pq: 4.09, coldFill160Pq: 4.5, cold480Pq: 5.7, athenaDuck: 11.72, athenaTrino: 27.38 },
  { id: 'DS18', suite: 'tpcds', hot160Pq: 3.43, coldFill160Pq: 4.09, cold480Pq: 2.27, athenaDuck: 14.42, athenaTrino: 6.29 },
  { id: 'DS19', suite: 'tpcds', hot160Pq: 2.66, coldFill160Pq: 2.71, cold480Pq: 3.52, athenaDuck: 7.61, athenaTrino: 8.89 },
  { id: 'DS20', suite: 'tpcds', hot160Pq: 0.59, coldFill160Pq: 0.61, cold480Pq: 1.35, athenaDuck: 3.2, athenaTrino: 4.8 },
  { id: 'DS21', suite: 'tpcds', hot160Pq: 0.2, coldFill160Pq: 0.44, cold480Pq: 0.55, athenaDuck: 2.34, athenaTrino: 10.57 },
  { id: 'DS22', suite: 'tpcds', hot160Pq: 0.36, coldFill160Pq: 0.9, cold480Pq: 0.74, athenaDuck: 3.89, athenaTrino: 123.57 },
  { id: 'DS23', suite: 'tpcds', hot160Pq: 12.79, coldFill160Pq: 13.34, cold480Pq: 7.61, athenaDuck: 20.9, athenaTrino: 52.18 },
  { id: 'DS24', suite: 'tpcds', hot160Pq: 2.66, coldFill160Pq: 2.68, cold480Pq: 3.13, athenaDuck: 11.09, athenaTrino: 17.92 },
  { id: 'DS25', suite: 'tpcds', hot160Pq: 4.02, coldFill160Pq: 4.34, cold480Pq: 6.96, athenaDuck: 10.51, athenaTrino: 11.61 },
  { id: 'DS26', suite: 'tpcds', hot160Pq: 0.57, coldFill160Pq: 1.12, cold480Pq: 1.57, athenaDuck: 8.43, athenaTrino: 4.92 },
  { id: 'DS27', suite: 'tpcds', hot160Pq: 1.56, coldFill160Pq: 1.88, cold480Pq: 3.22, athenaDuck: 8.59, athenaTrino: 37.57 },
  { id: 'DS28', suite: 'tpcds', hot160Pq: 6.14, coldFill160Pq: 7.49, cold480Pq: 4.01, athenaDuck: 12.85, athenaTrino: 19.92 },
  { id: 'DS29', suite: 'tpcds', hot160Pq: 6.25, coldFill160Pq: 8.02, cold480Pq: 9.87, athenaDuck: 13.1, athenaTrino: 11.69 },
  { id: 'DS30', suite: 'tpcds', hot160Pq: 1.44, coldFill160Pq: 1.74, cold480Pq: 2.01, athenaDuck: 4.19, athenaTrino: 5.96 },
  { id: 'DS31', suite: 'tpcds', hot160Pq: 1.98, coldFill160Pq: 2.18, cold480Pq: 1.95, athenaDuck: 12.89, athenaTrino: 17.41 },
  { id: 'DS32', suite: 'tpcds', hot160Pq: 0.37, coldFill160Pq: 1.03, cold480Pq: 1.16, athenaDuck: 2.72, athenaTrino: 3.57 },
  { id: 'DS33', suite: 'tpcds', hot160Pq: 2.44, coldFill160Pq: 2.48, cold480Pq: 2.51, athenaDuck: 11.13, athenaTrino: 12.56 },
  { id: 'DS34', suite: 'tpcds', hot160Pq: 1.21, coldFill160Pq: 1.3, cold480Pq: 2.62, athenaDuck: 6.38, athenaTrino: 14.08 },
  { id: 'DS35', suite: 'tpcds', hot160Pq: 2.89, coldFill160Pq: 2.79, cold480Pq: 3.43, athenaDuck: 12.04, athenaTrino: 9.87 },
  { id: 'DS36', suite: 'tpcds', hot160Pq: 1.74, coldFill160Pq: 1.77, cold480Pq: 2.67, athenaDuck: 8.8, athenaTrino: 17.27 },
  { id: 'DS37', suite: 'tpcds', hot160Pq: 0.46, coldFill160Pq: 0.72, cold480Pq: 0.62, athenaDuck: 9.62, athenaTrino: 8.17 },
  { id: 'DS38', suite: 'tpcds', hot160Pq: 1.88, coldFill160Pq: 1.94, cold480Pq: 1.89, athenaDuck: 11.39, athenaTrino: 15.86 },
  { id: 'DS39', suite: 'tpcds', hot160Pq: 0.62, coldFill160Pq: 0.74, cold480Pq: 0.59, athenaDuck: 2.13, athenaTrino: 15.92 },
  { id: 'DS40', suite: 'tpcds', hot160Pq: 1.94, coldFill160Pq: 2.61, cold480Pq: 2.89, athenaDuck: 3.96, athenaTrino: 5.59 },
  { id: 'DS41', suite: 'tpcds', hot160Pq: 0.03, coldFill160Pq: 0.1, cold480Pq: 0.11, athenaDuck: 1.28, athenaTrino: 1.98 },
  { id: 'DS42', suite: 'tpcds', hot160Pq: 1.48, coldFill160Pq: 1.52, cold480Pq: 3.82, athenaDuck: 7.54, athenaTrino: 7.45 },
  { id: 'DS43', suite: 'tpcds', hot160Pq: 0.78, coldFill160Pq: 0.92, cold480Pq: 1.46, athenaDuck: 6.8, athenaTrino: 12.13 },
  { id: 'DS44', suite: 'tpcds', hot160Pq: 3.86, coldFill160Pq: 3.25, cold480Pq: 4.13, athenaDuck: 10.9, athenaTrino: 31.51 },
  { id: 'DS45', suite: 'tpcds', hot160Pq: 0.77, coldFill160Pq: 1.13, cold480Pq: 1.43, athenaDuck: 10.62, athenaTrino: 8.42 },
  { id: 'DS46', suite: 'tpcds', hot160Pq: 2.14, coldFill160Pq: 2.45, cold480Pq: 3.14, athenaDuck: 9.35, athenaTrino: 12.52 },
  { id: 'DS47', suite: 'tpcds', hot160Pq: 2.75, coldFill160Pq: 2.8, cold480Pq: 2.28, athenaDuck: 7.43, athenaTrino: 24.64 },
  { id: 'DS48', suite: 'tpcds', hot160Pq: 5.53, coldFill160Pq: 5.54, cold480Pq: 6.56, athenaDuck: 7.66, athenaTrino: 8.77 },
  { id: 'DS49', suite: 'tpcds', hot160Pq: 11.88, coldFill160Pq: 15.87, cold480Pq: 16.53, athenaDuck: 10.78, athenaTrino: 11.64 },
  { id: 'DS50', suite: 'tpcds', hot160Pq: 3.21, coldFill160Pq: 3.26, cold480Pq: 5.23, athenaDuck: 9.2, athenaTrino: 12.49 },
  { id: 'DS51', suite: 'tpcds', hot160Pq: 4.44, coldFill160Pq: 4.44, cold480Pq: 2.91, athenaDuck: 17.94, athenaTrino: 13.27 },
  { id: 'DS52', suite: 'tpcds', hot160Pq: 1.35, coldFill160Pq: 1.39, cold480Pq: 5.34, athenaDuck: 7.49, athenaTrino: 7.48 },
  { id: 'DS53', suite: 'tpcds', hot160Pq: 1.37, coldFill160Pq: 1.36, cold480Pq: 2.16, athenaDuck: 6.6, athenaTrino: 9.04 },
  { id: 'DS54', suite: 'tpcds', hot160Pq: 2.99, coldFill160Pq: 2.88, cold480Pq: 3.44, athenaDuck: 9.63, athenaTrino: 16.31 },
  { id: 'DS55', suite: 'tpcds', hot160Pq: 1.36, coldFill160Pq: 1.36, cold480Pq: 5.4, athenaDuck: 7.97, athenaTrino: 7.77 },
  { id: 'DS56', suite: 'tpcds', hot160Pq: 2.49, coldFill160Pq: 2.48, cold480Pq: 3.07, athenaDuck: 10.49, athenaTrino: 8.83 },
  { id: 'DS57', suite: 'tpcds', hot160Pq: 2.89, coldFill160Pq: 3.27, cold480Pq: 1.48, athenaDuck: 11.06, athenaTrino: 16.22 },
  { id: 'DS58', suite: 'tpcds', hot160Pq: 1.87, coldFill160Pq: 1.87, cold480Pq: 2.29, athenaDuck: 9.18, athenaTrino: 12.62 },
  { id: 'DS59', suite: 'tpcds', hot160Pq: 2.13, coldFill160Pq: 2.17, cold480Pq: 1.47, athenaDuck: 8.78, athenaTrino: 13.5 },
  { id: 'DS60', suite: 'tpcds', hot160Pq: 2.5, coldFill160Pq: 2.56, cold480Pq: 2.81, athenaDuck: 12.03, athenaTrino: 11.62 },
  { id: 'DS61', suite: 'tpcds', hot160Pq: 3.22, coldFill160Pq: 3.24, cold480Pq: 3.83, athenaDuck: 8.63, athenaTrino: 18.85 },
  { id: 'DS62', suite: 'tpcds', hot160Pq: 0.58, coldFill160Pq: 0.98, cold480Pq: 0.91, athenaDuck: 7.22, athenaTrino: 13.73 },
  { id: 'DS63', suite: 'tpcds', hot160Pq: 1.21, coldFill160Pq: 1.46, cold480Pq: 3.01, athenaDuck: 6.46, athenaTrino: 19.09 },
  { id: 'DS64', suite: 'tpcds', hot160Pq: 8.53, coldFill160Pq: 9.22, cold480Pq: 10.97, athenaDuck: 23.25, athenaTrino: 33.32 },
  { id: 'DS65', suite: 'tpcds', hot160Pq: 4.32, coldFill160Pq: 4.41, cold480Pq: 7.78, athenaDuck: 16.96, athenaTrino: 15.01 },
  { id: 'DS66', suite: 'tpcds', hot160Pq: 1.17, coldFill160Pq: 1.43, cold480Pq: 2.52, athenaDuck: 8.5, athenaTrino: 8.66 },
  { id: 'DS67', suite: 'tpcds', hot160Pq: 24.18, coldFill160Pq: 24.77, cold480Pq: 13.63, athenaDuck: 18.97, athenaTrino: 57.9 },
  { id: 'DS68', suite: 'tpcds', hot160Pq: 2.13, coldFill160Pq: 2.83, cold480Pq: 3.2, athenaDuck: 7.56, athenaTrino: 12.5 },
  { id: 'DS69', suite: 'tpcds', hot160Pq: 1.81, coldFill160Pq: 2.14, cold480Pq: 3.36, athenaDuck: 8.69, athenaTrino: 10.97 },
  { id: 'DS70', suite: 'tpcds', hot160Pq: 2.05, coldFill160Pq: 2.05, cold480Pq: 2.39, athenaDuck: 17.03, athenaTrino: 22.76 },
  { id: 'DS71', suite: 'tpcds', hot160Pq: 2.77, coldFill160Pq: 2.83, cold480Pq: 5.12, athenaDuck: 12.22, athenaTrino: 16.49 },
  { id: 'DS72', suite: 'tpcds', hot160Pq: 3.0, coldFill160Pq: 3.57, cold480Pq: 3.4, athenaDuck: 20.75, athenaTrino: 33.51 },
  { id: 'DS73', suite: 'tpcds', hot160Pq: 1.23, coldFill160Pq: 1.22, cold480Pq: 2.21, athenaDuck: 5.96, athenaTrino: 14.26 },
  { id: 'DS74', suite: 'tpcds', hot160Pq: 3.15, coldFill160Pq: 3.15, cold480Pq: 2.54, athenaDuck: 19.9, athenaTrino: 16.66 },
  { id: 'DS75', suite: 'tpcds', hot160Pq: 7.37, coldFill160Pq: 7.15, cold480Pq: 8.05, athenaDuck: 13.71, athenaTrino: 38.43 },
  { id: 'DS76', suite: 'tpcds', hot160Pq: 3.23, coldFill160Pq: 3.22, cold480Pq: 4.49, athenaDuck: 11.86, athenaTrino: 33.65 },
  { id: 'DS77', suite: 'tpcds', hot160Pq: 2.62, coldFill160Pq: 2.34, cold480Pq: 2.73, athenaDuck: 14.06, athenaTrino: 10.7 },
  { id: 'DS78', suite: 'tpcds', hot160Pq: 7.75, coldFill160Pq: 7.77, cold480Pq: 5.63, athenaDuck: 41.64, athenaTrino: 55.2 },
  { id: 'DS79', suite: 'tpcds', hot160Pq: 1.77, coldFill160Pq: 1.7, cold480Pq: 2.68, athenaDuck: 8.46, athenaTrino: 12.12 },
  { id: 'DS80', suite: 'tpcds', hot160Pq: 4.73, coldFill160Pq: 4.78, cold480Pq: 7.17, athenaDuck: 12.6, athenaTrino: 13.94 },
  { id: 'DS81', suite: 'tpcds', hot160Pq: 2.2, coldFill160Pq: 2.57, cold480Pq: 2.85, athenaDuck: 4.02, athenaTrino: 4.72 },
  { id: 'DS82', suite: 'tpcds', hot160Pq: 0.43, coldFill160Pq: 0.74, cold480Pq: 1.44, athenaDuck: 8.01, athenaTrino: 11.62 },
  { id: 'DS83', suite: 'tpcds', hot160Pq: 0.62, coldFill160Pq: 0.75, cold480Pq: 1.26, athenaDuck: 5.8, athenaTrino: 5.89 },
  { id: 'DS84', suite: 'tpcds', hot160Pq: 0.59, coldFill160Pq: 1.0, cold480Pq: 1.69, athenaDuck: 4.56, athenaTrino: 5.31 },
  { id: 'DS85', suite: 'tpcds', hot160Pq: 3.36, coldFill160Pq: 3.91, cold480Pq: 5.51, athenaDuck: 7.82, athenaTrino: 6.45 },
  { id: 'DS86', suite: 'tpcds', hot160Pq: 0.51, coldFill160Pq: 0.51, cold480Pq: 1.26, athenaDuck: 6.54, athenaTrino: 8.59 },
  { id: 'DS87', suite: 'tpcds', hot160Pq: 2.11, coldFill160Pq: 2.24, cold480Pq: 2.16, athenaDuck: 14.82, athenaTrino: 10.05 },
  { id: 'DS88', suite: 'tpcds', hot160Pq: 0.91, coldFill160Pq: 1.01, cold480Pq: 1.26, athenaDuck: 14.17, athenaTrino: 9.98 },
  { id: 'DS89', suite: 'tpcds', hot160Pq: 1.41, coldFill160Pq: 1.63, cold480Pq: 2.17, athenaDuck: 6.59, athenaTrino: 9.88 },
  { id: 'DS90', suite: 'tpcds', hot160Pq: 0.61, coldFill160Pq: 0.97, cold480Pq: 1.01, athenaDuck: 6.0, athenaTrino: 5.12 },
  { id: 'DS91', suite: 'tpcds', hot160Pq: 0.5, coldFill160Pq: 1.38, cold480Pq: 1.41, athenaDuck: 3.52, athenaTrino: 5.51 },
  { id: 'DS92', suite: 'tpcds', hot160Pq: 0.46, coldFill160Pq: 0.92, cold480Pq: 2.1, athenaDuck: 9.88, athenaTrino: 5.76 },
  { id: 'DS93', suite: 'tpcds', hot160Pq: 3.26, coldFill160Pq: 3.28, cold480Pq: 3.81, athenaDuck: 10.94, athenaTrino: 16.52 },
  { id: 'DS94', suite: 'tpcds', hot160Pq: 1.81, coldFill160Pq: 4.39, cold480Pq: 5.12, athenaDuck: 9.97, athenaTrino: 9.46 },
  { id: 'DS95', suite: 'tpcds', hot160Pq: 0.96, coldFill160Pq: 0.94, cold480Pq: 2.85, athenaDuck: 10.94, athenaTrino: 12.58 },
  { id: 'DS96', suite: 'tpcds', hot160Pq: 0.86, coldFill160Pq: 0.91, cold480Pq: 1.2, athenaDuck: 6.13, athenaTrino: 14.18 },
  { id: 'DS97', suite: 'tpcds', hot160Pq: 3.24, coldFill160Pq: 3.18, cold480Pq: 3.04, athenaDuck: 14.26, athenaTrino: 12.04 },
  { id: 'DS98', suite: 'tpcds', hot160Pq: 1.57, coldFill160Pq: 1.56, cold480Pq: 3.83, athenaDuck: 8.61, athenaTrino: 10.54 },
  { id: 'DS99', suite: 'tpcds', hot160Pq: 0.67, coldFill160Pq: 0.91, cold480Pq: 1.07, athenaDuck: 9.12, athenaTrino: 8.0 },
]
