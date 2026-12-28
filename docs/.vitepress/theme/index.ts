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

import type { Theme } from 'vitepress'
import DefaultTheme from 'vitepress/theme-without-fonts'
import ArchDiagram from './components/ArchDiagram.vue'
import BenchDriftWidget from './components/blog/BenchDriftWidget.vue'
import BenchGridWidget from './components/blog/BenchGridWidget.vue'
import BenchNoiseWidget from './components/blog/BenchNoiseWidget.vue'
import CardJoinOrderWidget from './components/blog/CardJoinOrderWidget.vue'
import CardQ05Widget from './components/blog/CardQ05Widget.vue'
import CardQErrorWidget from './components/blog/CardQErrorWidget.vue'
import ColdS3BailoutWidget from './components/blog/ColdS3BailoutWidget.vue'
import CompilerAblationWidget from './components/blog/CompilerAblationWidget.vue'
import CompilerCostProfileWidget from './components/blog/CompilerCostProfileWidget.vue'
import CompilerIrShrinkWidget from './components/blog/CompilerIrShrinkWidget.vue'
import CompilerMemoBenchWidget from './components/blog/CompilerMemoBenchWidget.vue'
import ConcurrencyInvarianceWidget from './components/blog/ConcurrencyInvarianceWidget.vue'
import CrossMachineRooflineWidget from './components/blog/CrossMachineRooflineWidget.vue'
import DdzRfAblationWidget from './components/blog/DdzRfAblationWidget.vue'
import DdzRfArchWidget from './components/blog/DdzRfArchWidget.vue'
import DdzRfCompareWidget from './components/blog/DdzRfCompareWidget.vue'
import HeartCounterWidget from './components/blog/HeartCounterWidget.vue'
import HeartQ9ReplayWidget from './components/blog/HeartQ9ReplayWidget.vue'
import PerfMemoryWidget from './components/blog/PerfMemoryWidget.vue'
import PerfRatioWidget from './components/blog/PerfRatioWidget.vue'
import PerfWorkWidget from './components/blog/PerfWorkWidget.vue'
import PrefetchLatencyWidget from './components/blog/PrefetchLatencyWidget.vue'
import PrefetchSaturationWidget from './components/blog/PrefetchSaturationWidget.vue'
import PrefetchSsdWidget from './components/blog/PrefetchSsdWidget.vue'
import PrefetchTimelineWidget from './components/blog/PrefetchTimelineWidget.vue'
import PrologueFormatsWidget from './components/blog/PrologueFormatsWidget.vue'
import PrologueScaleWidget from './components/blog/PrologueScaleWidget.vue'
import PrologueTimelineWidget from './components/blog/PrologueTimelineWidget.vue'
import ScaleClusterCurveWidget from './components/blog/ScaleClusterCurveWidget.vue'
import ScaleSingleNodeWidget from './components/blog/ScaleSingleNodeWidget.vue'
import ScaleoutAthenaCompareWidget from './components/blog/ScaleoutAthenaCompareWidget.vue'
import ScaleoutCurve2026Widget from './components/blog/ScaleoutCurve2026Widget.vue'
import ShuffleBreakevenWidget from './components/blog/ShuffleBreakevenWidget.vue'
import ShuffleQuerySplitWidget from './components/blog/ShuffleQuerySplitWidget.vue'
import ShuffleReservoirWidget from './components/blog/ShuffleReservoirWidget.vue'
import ShuffleTrendWidget from './components/blog/ShuffleTrendWidget.vue'
import ThreadHeatWidget from './components/blog/ThreadHeatWidget.vue'
import Layout from './Layout.vue'
import { installChunkRecovery } from './chunkRecovery'
import './style.css'

export default {
  extends: DefaultTheme,
  Layout,
  enhanceApp({ app, router }) {
    installChunkRecovery(router)
    app.component('ArchDiagram', ArchDiagram)
    app.component('PrefetchSsdWidget', PrefetchSsdWidget)
    app.component('PrefetchLatencyWidget', PrefetchLatencyWidget)
    app.component('PrefetchSaturationWidget', PrefetchSaturationWidget)
    app.component('PrefetchTimelineWidget', PrefetchTimelineWidget)
    app.component('BenchNoiseWidget', BenchNoiseWidget)
    app.component('BenchGridWidget', BenchGridWidget)
    app.component('BenchDriftWidget', BenchDriftWidget)
    app.component('HeartCounterWidget', HeartCounterWidget)
    app.component('HeartQ9ReplayWidget', HeartQ9ReplayWidget)
    app.component('ThreadHeatWidget', ThreadHeatWidget)
    app.component('CardJoinOrderWidget', CardJoinOrderWidget)
    app.component('CardQErrorWidget', CardQErrorWidget)
    app.component('CardQ05Widget', CardQ05Widget)
    app.component('PrologueTimelineWidget', PrologueTimelineWidget)
    app.component('PrologueScaleWidget', PrologueScaleWidget)
    app.component('PrologueFormatsWidget', PrologueFormatsWidget)
    app.component('PerfRatioWidget', PerfRatioWidget)
    app.component('PerfWorkWidget', PerfWorkWidget)
    app.component('PerfMemoryWidget', PerfMemoryWidget)
    app.component('ShuffleBreakevenWidget', ShuffleBreakevenWidget)
    app.component('ShuffleTrendWidget', ShuffleTrendWidget)
    app.component('ShuffleQuerySplitWidget', ShuffleQuerySplitWidget)
    app.component('ShuffleReservoirWidget', ShuffleReservoirWidget)
    app.component('ScaleSingleNodeWidget', ScaleSingleNodeWidget)
    app.component('ScaleClusterCurveWidget', ScaleClusterCurveWidget)
    app.component('ScaleoutAthenaCompareWidget', ScaleoutAthenaCompareWidget)
    app.component('ScaleoutCurve2026Widget', ScaleoutCurve2026Widget)
    app.component('DdzRfArchWidget', DdzRfArchWidget)
    app.component('DdzRfAblationWidget', DdzRfAblationWidget)
    app.component('DdzRfCompareWidget', DdzRfCompareWidget)
    app.component('CompilerIrShrinkWidget', CompilerIrShrinkWidget)
    app.component('CompilerMemoBenchWidget', CompilerMemoBenchWidget)
    app.component('CompilerCostProfileWidget', CompilerCostProfileWidget)
    app.component('CompilerAblationWidget', CompilerAblationWidget)
    app.component('ColdS3BailoutWidget', ColdS3BailoutWidget)
    app.component('ConcurrencyInvarianceWidget', ConcurrencyInvarianceWidget)
    app.component('CrossMachineRooflineWidget', CrossMachineRooflineWidget)
  },
} satisfies Theme
