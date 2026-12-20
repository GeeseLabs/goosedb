<script setup lang="ts">
import { useRoute, withBase } from 'vitepress'
import { computed, nextTick, onMounted, onUnmounted, ref, watch } from 'vue'
import { data as postsEn } from '../../../blog/posts.data'
import { data as postsZh } from '../../../zh/blog/posts.data'

const props = defineProps<{
  lang: 'en' | 'zh'
}>()

const route = useRoute()

const labels = computed(() =>
  props.lang === 'en'
    ? {
        refLabel: 'Reference preview',
        refIndexPrefix: 'Ref',
        postBadge: 'Post',
        jumpToList: 'View in references',
        backPrefix: 'Back to',
      }
    : {
        refLabel: '引用预览',
        refIndexPrefix: '引用',
        postBadge: '站内文章',
        jumpToList: '文末引用',
        backPrefix: '回到正文',
      },
)

interface PostPreview {
  title: string
  description: string
  metaLine: string
}

function normalizePath(pathname: string): string {
  let path = pathname || '/'
  path = path.replace(/\.html$/, '')
  if (!path.startsWith('/')) path = `/${path}`
  if (path.length > 1 && path.endsWith('/')) path = path.slice(0, -1)
  return path
}

const postPreviews = computed<Record<string, PostPreview>>(() => {
  const entries: Record<string, PostPreview> = {}
  for (const post of [...postsEn, ...postsZh]) {
    const date = post.date.replaceAll('-', '.')
    const metaLine = post.readingTime ? `${date} · ${post.readingTime}` : date
    entries[normalizePath(withBase(post.url))] = {
      title: post.title,
      description: post.summary,
      metaLine,
    }
  }
  return entries
})

const cardRef = ref<HTMLElement | null>(null)
const caretRef = ref<HTMLElement | null>(null)
const domainRef = ref<HTMLElement | null>(null)
const indexRef = ref<HTMLElement | null>(null)
const titleLinkRef = ref<HTMLAnchorElement | null>(null)
const titleTextRef = ref<HTMLElement | null>(null)
const arrowRef = ref<HTMLElement | null>(null)
const fallbackRef = ref<HTMLElement | null>(null)
const metaRef = ref<HTMLElement | null>(null)
const footRef = ref<HTMLElement | null>(null)
const jumpRef = ref<HTMLAnchorElement | null>(null)
const returnBtnRef = ref<HTMLButtonElement | null>(null)
const returnLabelRef = ref<HTMLElement | null>(null)

let cleanupBindings: (() => void) | null = null

interface PopoverData {
  kind: 'citation' | 'post'
  label?: string
  targetId?: string
  container?: HTMLElement
  citeEl?: HTMLElement
  title: string
  meta: string
  fallbackNodes: Node[]
  href: string
  external: boolean
  eyebrowLeft: string
  eyebrowRight: string
}

function setup() {
  if (cleanupBindings) {
    cleanupBindings()
    cleanupBindings = null
  }
  if (typeof window === 'undefined' || typeof document === 'undefined') return

  const prose = document.querySelector<HTMLElement>('.is-blog-post .vp-doc')
  const card = cardRef.value
  const caretEl = caretRef.value
  const domainEl = domainRef.value
  const indexEl = indexRef.value
  const titleLinkEl = titleLinkRef.value
  const titleTextEl = titleTextRef.value
  const arrowEl = arrowRef.value
  const fallbackEl = fallbackRef.value
  const metaEl = metaRef.value
  const footEl = footRef.value
  const jumpEl = jumpRef.value
  const returnBtn = returnBtnRef.value
  const returnLabel = returnLabelRef.value

  if (
    !prose ||
    !card ||
    !caretEl ||
    !domainEl ||
    !indexEl ||
    !titleLinkEl ||
    !titleTextEl ||
    !arrowEl ||
    !fallbackEl ||
    !metaEl ||
    !footEl ||
    !jumpEl ||
    !returnBtn ||
    !returnLabel
  ) {
    return
  }

  const previews = postPreviews.value
  const currentPath = normalizePath(window.location.pathname)

  const triggers = Array.from(
    prose.querySelectorAll<HTMLAnchorElement>(
      'sup.cite > a[href^="#ref-"], sup[id^="cite-"] > a[href^="#ref-"]',
    ),
  )
  const internalLinks = Array.from(prose.querySelectorAll<HTMLAnchorElement>('a[href]')).filter(
    (anchor) => {
      if (anchor.closest('sup.cite, sup[id^="cite-"], .blog-refs, .blog-widget')) return false
      const href = anchor.getAttribute('href') || ''
      if (!href || href.startsWith('#') || href.startsWith('mailto:')) return false
      try {
        const url = new URL(href, window.location.origin)
        if (url.origin !== window.location.origin) return false
        const path = normalizePath(url.pathname)
        return path !== currentPath && Object.prototype.hasOwnProperty.call(previews, path)
      } catch {
        return false
      }
    },
  )

  if (triggers.length === 0 && internalLinks.length === 0) return

  const desktopHover = window.matchMedia('(hover: hover) and (pointer: fine)')
  const reducedMotion = window.matchMedia('(prefers-reduced-motion: reduce)')
  const scrollBehavior = (): ScrollBehavior => (reducedMotion.matches ? 'auto' : 'smooth')

  let activeTrigger: HTMLAnchorElement | null = null
  let activeData: PopoverData | null = null
  let pinned = false
  let hideTimer = 0
  let showTimer = 0
  let returnTarget: HTMLElement | null = null
  let returnArmed = false
  let activeRefRow: HTMLElement | null = null
  let rafId = 0
  let suppressFocusLink: HTMLAnchorElement | null = null

  const disposers: Array<() => void> = []
  const listen = <T extends EventTarget>(
    target: T,
    type: string,
    handler: EventListenerOrEventListenerObject,
    options?: AddEventListenerOptions | boolean,
  ) => {
    target.addEventListener(type, handler, options)
    disposers.push(() => target.removeEventListener(type, handler, options))
  }

  function clearTimers() {
    if (hideTimer) {
      window.clearTimeout(hideTimer)
      hideTimer = 0
    }
    if (showTimer) {
      window.clearTimeout(showTimer)
      showTimer = 0
    }
  }

  function isElementVisibleInViewport(el: HTMLElement) {
    const rect = el.getBoundingClientRect()
    return rect.bottom > 40 && rect.top < window.innerHeight - 40
  }

  function extractRefData(link: HTMLAnchorElement): PopoverData | null {
    const hash = link.getAttribute('href') || ''
    const targetId = hash.startsWith('#') ? hash.slice(1) : ''
    if (!targetId) return null
    const target = document.getElementById(targetId)
    if (!target) return null
    const container = (target.closest('li') as HTMLElement | null) || target
    const clone = container.cloneNode(true) as HTMLElement
    clone.querySelectorAll('a[href^="#cite-"], a[data-footnote-backref]').forEach((el) => el.remove())
    clone.querySelectorAll('[id]').forEach((el) => el.removeAttribute('id'))
    clone.removeAttribute('id')

    let primaryAnchor: HTMLAnchorElement | null = null
    let externalHref = ''
    let domain = ''
    for (const anchor of clone.querySelectorAll<HTMLAnchorElement>('a[href]')) {
      const href = anchor.getAttribute('href') || ''
      if (/^https?:\/\//i.test(href)) {
        anchor.setAttribute('target', '_blank')
        anchor.setAttribute('rel', 'noopener noreferrer')
        if (!primaryAnchor) {
          primaryAnchor = anchor
          externalHref = href
          try {
            domain = new URL(href).hostname.replace(/^www\./, '')
          } catch {
            domain = ''
          }
        }
      }
    }

    let title = ''
    let meta = ''
    if (primaryAnchor) {
      const italic = clone.querySelector('i, em')
      const anchorText = (primaryAnchor.textContent || '').trim()
      const anchorIsUrl = /^https?:\/\//i.test(anchorText) || /^[a-z0-9.-]+\.[a-z]{2,}\//i.test(anchorText)
      const metaClone = clone.cloneNode(true) as HTMLElement
      const firstExt = Array.from(metaClone.querySelectorAll<HTMLAnchorElement>('a[href]')).find(
        (a) => /^https?:\/\//i.test(a.getAttribute('href') || ''),
      )
      if (firstExt) firstExt.remove()
      if (italic) {
        title = (italic.textContent || '').trim()
        const clonedItalic = metaClone.querySelector('i, em')
        if (clonedItalic && (clonedItalic.textContent || '').trim() === title) {
          clonedItalic.remove()
        }
        meta = (metaClone.textContent || '')
          .replace(/\s+/g, ' ')
          .replace(/^[\s·•—–\-:,.]+/, '')
          .replace(/[\s·•.]+$/, '')
          .trim()
      } else if (anchorIsUrl) {
        const cleaned = (metaClone.textContent || '')
          .replace(/\s+/g, ' ')
          .replace(/^[\s·•—–\-:,.]+/, '')
          .replace(/[\s·•.:;,—–-]+$/, '')
          .trim()
        const splitIdx = cleaned.search(/[;；]/)
        if (splitIdx > 0) {
          title = cleaned.slice(0, splitIdx).trim()
          meta = cleaned.slice(splitIdx + 1).replace(/^[\s·•—–\-:,]+/, '').trim()
        } else if (cleaned) {
          title = cleaned
          meta = ''
        } else {
          title = anchorText
        }
      } else {
        title = anchorText
        meta = (metaClone.textContent || '')
          .replace(/\s+/g, ' ')
          .replace(/^[\s·•—–\-:,.]+/, '')
          .replace(/[\s·•.]+$/, '')
          .trim()
      }
    } else {
      const italic = clone.querySelector('i, em')
      if (italic) {
        title = (italic.textContent || '').trim()
      }
      while (clone.lastChild && clone.lastChild.nodeType === Node.TEXT_NODE) {
        const trimmed = (clone.lastChild.textContent || '').replace(/[\s·]+$/g, '')
        if (trimmed) {
          clone.lastChild.textContent = trimmed
          break
        }
        clone.lastChild.remove()
      }
    }

    const rawLabel = (link.textContent || '').trim().replace(/^\[|\]$/g, '')
    const citeSup = (link.closest('sup') as HTMLElement | null) || link
    return {
      kind: 'citation',
      label: rawLabel || targetId,
      targetId,
      container,
      citeEl: citeSup,
      title,
      meta,
      fallbackNodes: Array.from(clone.childNodes),
      href: externalHref,
      external: true,
      eyebrowLeft: domain,
      eyebrowRight: `${labels.value.refIndexPrefix} ${rawLabel || targetId}`,
    }
  }

  function extractPostData(link: HTMLAnchorElement): PopoverData | null {
    const href = link.getAttribute('href') || ''
    try {
      const url = new URL(href, window.location.origin)
      const path = normalizePath(url.pathname)
      const info = previews[path]
      if (!info) return null
      return {
        kind: 'post',
        title: info.title,
        meta: info.description,
        fallbackNodes: [],
        href: `${url.pathname}${url.search}${url.hash}`,
        external: false,
        eyebrowLeft: info.metaLine,
        eyebrowRight: labels.value.postBadge,
      }
    } catch {
      return null
    }
  }

  function positionCard() {
    if (!activeTrigger || !card || !caretEl || card.hidden) return
    const rect = activeTrigger.getBoundingClientRect()
    if (rect.bottom < 0 || rect.top > window.innerHeight) {
      closeCard(false)
      return
    }
    const gap = 11
    const margin = 12
    const pw = card.offsetWidth
    const ph = card.offsetHeight
    const anchorX = rect.left + rect.width / 2
    let left = anchorX - pw / 2
    left = Math.max(margin, Math.min(left, window.innerWidth - pw - margin))
    let top = rect.top - ph - gap
    let placement = 'top'
    if (top < margin) {
      top = rect.bottom + gap
      placement = 'bottom'
    }
    if (top + ph > window.innerHeight - margin) {
      top = Math.max(margin, window.innerHeight - ph - margin)
    }
    const caretX = Math.max(18, Math.min(anchorX - left, pw - 18))
    card.dataset.placement = placement
    card.style.left = `${Math.round(left)}px`
    card.style.top = `${Math.round(top)}px`
    caretEl.style.left = `${Math.round(caretX)}px`
  }

  function openCardWithData(
    link: HTMLAnchorElement,
    data: PopoverData | null,
    pin: boolean,
    moveFocus: boolean,
  ) {
    clearTimers()
    if (!data || !card || !domainEl || !indexEl || !titleLinkEl || !titleTextEl || !arrowEl || !fallbackEl || !metaEl || !footEl || !jumpEl) return

    if (activeTrigger && activeTrigger !== link) {
      if (activeTrigger.hasAttribute('aria-expanded')) {
        activeTrigger.setAttribute('aria-expanded', 'false')
      }
      activeTrigger.classList.remove('cite-open')
    }

    activeTrigger = link
    activeData = data
    pinned = Boolean(pin)

    indexEl.textContent = data.eyebrowRight || ''
    if (data.eyebrowLeft) {
      domainEl.textContent = data.eyebrowLeft
      domainEl.hidden = false
    } else {
      domainEl.textContent = ''
      domainEl.hidden = true
    }

    if (data.href && data.title) {
      titleTextEl.textContent = data.title
      titleLinkEl.setAttribute('href', data.href)
      if (data.external) {
        titleLinkEl.setAttribute('target', '_blank')
        titleLinkEl.setAttribute('rel', 'noopener noreferrer')
        arrowEl.textContent = '↗'
      } else {
        titleLinkEl.removeAttribute('target')
        titleLinkEl.removeAttribute('rel')
        arrowEl.textContent = '→'
      }
      titleLinkEl.hidden = false
      fallbackEl.replaceChildren()
      fallbackEl.hidden = true
    } else {
      titleLinkEl.removeAttribute('href')
      titleLinkEl.hidden = true
      fallbackEl.replaceChildren(...data.fallbackNodes.map((n) => n.cloneNode(true)))
      fallbackEl.hidden = false
    }

    if (data.meta) {
      metaEl.textContent = data.meta
      metaEl.hidden = false
    } else {
      metaEl.textContent = ''
      metaEl.hidden = true
    }

    if (data.kind === 'citation' && data.targetId) {
      jumpEl.setAttribute('href', `#${data.targetId}`)
      footEl.hidden = false
    } else {
      footEl.hidden = true
    }

    card.hidden = false
    card.dataset.open = 'true'
    if (link.hasAttribute('aria-expanded')) {
      link.setAttribute('aria-expanded', 'true')
    }
    link.classList.add('cite-open')
    positionCard()

    if (moveFocus) {
      const focusTarget = !titleLinkEl.hidden ? titleLinkEl : jumpEl
      focusTarget.focus({ preventScroll: true })
    }
  }

  function closeCard(restoreFocus: boolean) {
    clearTimers()
    const triggerToRestore = activeTrigger
    activeTrigger = null
    activeData = null
    pinned = false
    if (card) {
      card.hidden = true
      card.dataset.open = 'false'
    }
    if (titleLinkEl) {
      titleLinkEl.removeAttribute('href')
      titleLinkEl.hidden = true
    }
    if (fallbackEl) {
      fallbackEl.replaceChildren()
      fallbackEl.hidden = true
    }
    if (metaEl) {
      metaEl.textContent = ''
      metaEl.hidden = true
    }
    if (footEl) footEl.hidden = true

    if (triggerToRestore) {
      if (triggerToRestore.hasAttribute('aria-expanded')) {
        triggerToRestore.setAttribute('aria-expanded', 'false')
      }
      triggerToRestore.classList.remove('cite-open')
      if (restoreFocus) {
        suppressFocusLink = triggerToRestore
        triggerToRestore.focus({ preventScroll: true })
        window.setTimeout(() => {
          if (suppressFocusLink === triggerToRestore) suppressFocusLink = null
        }, 0)
      }
    }
  }

  function scheduleClose() {
    if (pinned) return
    clearTimers()
    hideTimer = window.setTimeout(() => {
      if (!pinned) closeCard(false)
    }, 170)
  }

  function highlightRef(container: HTMLElement) {
    if (activeRefRow && activeRefRow !== container) {
      activeRefRow.classList.remove('ref-active')
    }
    activeRefRow = container
    container.classList.remove('ref-active')
    void container.offsetWidth
    container.classList.add('ref-active')
  }

  function showReturnPill(citeEl: HTMLElement, label: string) {
    if (!returnBtn || !returnLabel) return
    returnTarget = citeEl
    returnArmed = !isElementVisibleInViewport(citeEl)
    returnLabel.textContent = `${labels.value.backPrefix} [${label}]`
    returnBtn.hidden = false
  }

  function hideReturnPill() {
    returnTarget = null
    returnArmed = false
    if (returnBtn) returnBtn.hidden = true
  }

  function jumpToReference(data: PopoverData) {
    closeCard(false)
    if (data.container) {
      highlightRef(data.container)
      data.container.scrollIntoView({ behavior: scrollBehavior(), block: 'center' })
    }
    if (data.citeEl && data.label) {
      showReturnPill(data.citeEl, data.label)
    }
  }

  for (const link of triggers) {
    link.setAttribute('aria-haspopup', 'dialog')
    link.setAttribute('aria-expanded', 'false')

    listen(link, 'mouseenter', () => {
      if (!desktopHover.matches) return
      clearTimers()
      showTimer = window.setTimeout(() => {
        openCardWithData(link, extractRefData(link), false, false)
      }, 90)
    })

    listen(link, 'mouseleave', () => {
      if (!desktopHover.matches) return
      scheduleClose()
    })

    listen(link, 'focus', () => {
      if (suppressFocusLink === link) return
      openCardWithData(link, extractRefData(link), false, false)
    })

    listen(link, 'click', (event) => {
      event.preventDefault()
      const data = extractRefData(link)
      if (!data) return
      if (desktopHover.matches) {
        jumpToReference(data)
      } else if (activeTrigger === link && pinned && !card.hidden) {
        jumpToReference(data)
      } else {
        openCardWithData(link, data, true, false)
      }
    })
  }

  for (const link of internalLinks) {
    listen(link, 'mouseenter', () => {
      if (!desktopHover.matches) return
      clearTimers()
      showTimer = window.setTimeout(() => {
        openCardWithData(link, extractPostData(link), false, false)
      }, 150)
    })

    listen(link, 'mouseleave', () => {
      if (!desktopHover.matches) return
      scheduleClose()
    })
  }

  listen(card, 'mouseenter', () => {
    clearTimers()
  })

  listen(card, 'mouseleave', () => {
    if (!desktopHover.matches) return
    scheduleClose()
  })

  listen(jumpEl, 'click', (event) => {
    if (!activeData || activeData.kind !== 'citation') return
    event.preventDefault()
    jumpToReference(activeData)
  })

  listen(returnBtn, 'click', () => {
    if (!returnTarget) return
    const target = returnTarget
    hideReturnPill()
    target.scrollIntoView({ behavior: scrollBehavior(), block: 'center' })
    target.classList.remove('cite-pulse')
    void target.offsetWidth
    target.classList.add('cite-pulse')
    window.setTimeout(() => target.classList.remove('cite-pulse'), 1400)
  })

  listen(document, 'click', (event) => {
    if (card.hidden) return
    const target = event.target as Node | null
    if (!target) return
    if (card.contains(target)) return
    if (activeTrigger && activeTrigger.contains(target)) return
    closeCard(false)
  })

  listen(document, 'keydown', (event) => {
    const e = event as KeyboardEvent
    if (e.key === 'Escape' && !card.hidden) {
      e.preventDefault()
      closeCard(true)
    }
  })

  const onViewportChange = () => {
    if (rafId) return
    rafId = window.requestAnimationFrame(() => {
      rafId = 0
      if (!card.hidden) positionCard()
      if (returnTarget && !returnBtn.hidden) {
        const visible = isElementVisibleInViewport(returnTarget)
        if (!visible) returnArmed = true
        else if (returnArmed) hideReturnPill()
      }
    })
  }

  listen(window, 'scroll', onViewportChange, { passive: true })
  listen(window, 'resize', onViewportChange, { passive: true })

  cleanupBindings = () => {
    clearTimers()
    if (rafId) {
      window.cancelAnimationFrame(rafId)
      rafId = 0
    }
    closeCard(false)
    hideReturnPill()
    if (activeRefRow) {
      activeRefRow.classList.remove('ref-active')
      activeRefRow = null
    }
    for (const dispose of disposers) dispose()
  }
}

onMounted(() => {
  nextTick(setup)
})

watch(
  () => route.path,
  () => {
    nextTick(setup)
  },
)

onUnmounted(() => {
  if (cleanupBindings) {
    cleanupBindings()
    cleanupBindings = null
  }
})
</script>

<template>
  <aside
    ref="cardRef"
    class="cite-card"
    role="dialog"
    aria-modal="false"
    :aria-label="labels.refLabel"
    tabindex="-1"
    hidden
  >
    <span ref="caretRef" class="cite-caret" aria-hidden="true" />
    <div class="cite-card-eyebrow">
      <span ref="domainRef" class="cite-card-domain" hidden />
      <span ref="indexRef" class="cite-card-index" />
    </div>
    <a
      ref="titleLinkRef"
      class="cite-card-title"
      target="_blank"
      rel="noopener noreferrer"
      hidden
    >
      <span ref="titleTextRef" />
      <span ref="arrowRef" class="cite-card-arrow" aria-hidden="true">↗</span>
    </a>
    <div ref="fallbackRef" class="cite-card-fallback" hidden />
    <p ref="metaRef" class="cite-card-meta" hidden />
    <div ref="footRef" class="cite-card-foot" hidden>
      <a ref="jumpRef" class="cite-card-jump" href="#ref-1">
        <span aria-hidden="true">↓</span>
        <span>{{ labels.jumpToList }}</span>
      </a>
    </div>
  </aside>

  <button ref="returnBtnRef" type="button" class="cite-return" hidden>
    <span aria-hidden="true">↑</span>
    <span ref="returnLabelRef" />
  </button>
</template>
