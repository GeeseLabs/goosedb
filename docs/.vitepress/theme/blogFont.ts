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

import type { InjectionKey, Ref } from 'vue'

export type BlogFont = 'serif' | 'sans'
export type BlogLang = 'en' | 'zh'

export const blogFontKey = 'goose-blog-font'

export function defaultBlogFont(lang: BlogLang): BlogFont {
  return lang === 'en' ? 'serif' : 'sans'
}

export function readSavedBlogFont(): BlogFont | null {
  if (typeof window === 'undefined') return null
  try {
    const saved = window.localStorage.getItem(blogFontKey)
    return saved === 'serif' || saved === 'sans' ? saved : null
  } catch {
    return null
  }
}

export function saveBlogFont(font: BlogFont): void {
  if (typeof window === 'undefined') return
  try {
    window.localStorage.setItem(blogFontKey, font)
  } catch {
    // Session preference remains active even if storage is unavailable.
  }
}

export interface BlogFontContext {
  font: Ref<BlogFont>
  setFont: (font: BlogFont) => void
}

export const blogFontSymbol: InjectionKey<BlogFontContext> = Symbol('goose-blog-font')

// Apply persisted or locale-default blog reading font before first paint.
export const blogFontInitScript = `(() => {
  const isZh = location.pathname.startsWith('/zh/')
  let font = isZh ? 'sans' : 'serif'
  try {
    const saved = localStorage.getItem('${blogFontKey}')
    if (saved === 'serif' || saved === 'sans') font = saved
  } catch {}
  document.documentElement.dataset.blogFont = font
})()`
