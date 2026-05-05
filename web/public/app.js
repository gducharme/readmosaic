const app = document.getElementById('app');

const DEFAULT_I18N_LANG = 'en';
const PREFACE_FILE = '001-preface.md';
const CHAPTER_ONE_FILE = '002-Chapter1.md';
const SCHEME_STORAGE_KEY = 'mosaic-scheme';
const DAY_SCHEME = 'day';
const NIGHT_SCHEME = 'night';
const HERO_ROTATE_MS = 4800;
const HERO_DECOMPOSE_MS = 460;
const SWIPE_HINT_STORAGE_KEY = 'mosaic-swipe-hint-seen';
const MOBILE_READER_MEDIA = '(max-width: 860px)';
const COARSE_POINTER_MEDIA = '(pointer: coarse)';
const SWIPE_EDGE_GUARD_PX = 32;
const SWIPE_HORIZONTAL_THRESHOLD_PX = 72;
const SWIPE_VERTICAL_LIMIT_PX = 40;
const SWIPE_DOMINANCE_RATIO = 1.8;
const SWIPE_HINT_DISMISS_MS = 5200;
const PAGE_TRANSITION_MS = 220;

const state = {
  lang: null,
  pageIndex: 0,
  pages: [],
  i18nLang: DEFAULT_I18N_LANG,
  i18nDict: {},
  scheme: null,
  readerResizeHandler: null,
  readerSwipeCleanup: null,
  signalCode: null,
  heroRotationTimer: null,
  heroTransitionTimer: null,
  heroLanguages: [],
  heroLines: [],
  heroFrame: null,
  heroScroll: null,
  heroScrolls: [],
};

const rtlLanguageKeys = new Set([
  'ar',
  'arabic',
  'fa',
  'farsi',
  'persian',
  'he',
  'hebrew',
  'ur',
  'urdu',
  'western_punjabi',
]);

const i18nLanguageAliases = {
  en: 'en',
  english: 'en',
  ar: 'ar',
  arabic: 'ar',
  fr: 'fr',
  french: 'fr',
  bengali: 'bengali',
  gujarati: 'gujarati',
  hindi: 'hindi',
  italian: 'italian',
  japanese: 'japanese',
  korean: 'korean',
  mandarin_chinese: 'mandarin_chinese',
  marathi: 'marathi',
  norwegian: 'norwegian',
  persian: 'persian',
  portuguese: 'portuguese',
  russian: 'russian',
  spanish: 'spanish',
  swedish: 'swedish',
  tamazight: 'tamazight',
  tamil: 'tamil',
  telugu: 'telugu',
  turkish: 'turkish',
  vietnamese: 'vietnamese',
  western_punjabi: 'western_punjabi',
};

const htmlLanguageAliases = {
  en: 'en',
  english: 'en',
  ar: 'ar',
  arabic: 'ar',
  fr: 'fr',
  french: 'fr',
  fa: 'fa',
  farsi: 'fa',
  persian: 'fa',
  he: 'he',
  hebrew: 'he',
  ur: 'ur',
  urdu: 'ur',
  mandarin_chinese: 'zh',
  japanese: 'ja',
  korean: 'ko',
  tamil: 'ta',
  telugu: 'te',
  russian: 'ru',
  spanish: 'es',
  swedish: 'sv',
  portuguese: 'pt',
  italian: 'it',
  hindi: 'hi',
  bengali: 'bn',
  marathi: 'mr',
  vietnamese: 'vi',
  norwegian: 'no',
  gujarati: 'gu',
  turkish: 'tr',
  western_punjabi: 'pa-Arab',
  tamazight: 'tzm',
};

const nativeLanguageNames = {
  arabic: 'العربية',
  bengali: 'বাংলা',
  deutch: 'Deutsch',
  english: 'English',
  french: 'Français',
  gujarati: 'ગુજરાતી',
  hindi: 'हिन्दी',
  italian: 'Italiano',
  japanese: '日本語',
  korean: '한국어',
  mandarin_chinese: '中文',
  marathi: 'मराठी',
  norwegian: 'Norsk',
  persian: 'فارسی',
  portuguese: 'Português',
  russian: 'Русский',
  spanish: 'Español',
  swedish: 'Svenska',
  tamazight: 'ⵜⴰⵎⴰⵣⵉⵖⵜ',
  tamil: 'தமிழ்',
  telugu: 'తెలుగు',
  turkish: 'Türkçe',
  vietnamese: 'Tiếng Việt',
  western_punjabi: 'پنجابی',
};

function normalizeLanguageKey(lang) {
  return (lang || '')
    .trim()
    .toLowerCase()
    .replaceAll('-', '_')
    .replace(/\s+/g, '_');
}

function resolveI18nLang(lang) {
  const normalized = normalizeLanguageKey(lang);
  return i18nLanguageAliases[normalized] || normalized || DEFAULT_I18N_LANG;
}

function resolveHtmlLang(lang) {
  const normalized = normalizeLanguageKey(lang);
  return htmlLanguageAliases[normalized] || normalized || DEFAULT_I18N_LANG;
}

function resolveLanguageDisplayName(lang) {
  const normalized = normalizeLanguageKey(lang);
  return nativeLanguageNames[normalized] || lang;
}

function isRtlLanguage(lang) {
  const normalizedLang = normalizeLanguageKey(lang);
  if (!normalizedLang) return false;

  if (rtlLanguageKeys.has(normalizedLang)) return true;

  return (
    normalizedLang.startsWith('ar_') ||
    normalizedLang.startsWith('fa_') ||
    normalizedLang.startsWith('he_') ||
    normalizedLang.startsWith('ur_') ||
    normalizedLang.includes('arab')
  );
}

const escapeHtml = (value) =>
  String(value ?? '')
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
    .replaceAll("'", '&#039;');

function inferSchemeByTime(now = new Date()) {
  const hour = now.getHours();
  return hour >= 7 && hour < 19 ? DAY_SCHEME : NIGHT_SCHEME;
}

function resolveInitialScheme() {
  try {
    const saved = localStorage.getItem(SCHEME_STORAGE_KEY);
    if (saved === DAY_SCHEME || saved === NIGHT_SCHEME) return saved;
  } catch (_error) {
    // Ignore localStorage read failures.
  }
  return inferSchemeByTime();
}

function applyScheme(scheme) {
  const normalized = scheme === DAY_SCHEME ? DAY_SCHEME : NIGHT_SCHEME;
  state.scheme = normalized;
  document.documentElement.setAttribute('data-scheme', normalized);
  const toggle = document.getElementById('scheme-toggle');
  if (toggle) {
    toggle.textContent = normalized === DAY_SCHEME ? '[ NIGHT ]' : '[ DAY ]';
  }
}

function toggleScheme() {
  const next = state.scheme === DAY_SCHEME ? NIGHT_SCHEME : DAY_SCHEME;
  applyScheme(next);
  try {
    localStorage.setItem(SCHEME_STORAGE_KEY, next);
  } catch (_error) {
    // Ignore localStorage write failures.
  }
}

function ensureSchemeToggle() {
  let toggle = document.getElementById('scheme-toggle');
  if (!toggle) {
    toggle = document.createElement('button');
    toggle.id = 'scheme-toggle';
    toggle.className = 'scheme-toggle';
    toggle.addEventListener('click', toggleScheme);
    document.body.appendChild(toggle);
  }
  applyScheme(state.scheme || resolveInitialScheme());
}

function clearReaderResizeHandler() {
  if (state.readerResizeHandler) {
    window.removeEventListener('resize', state.readerResizeHandler);
    state.readerResizeHandler = null;
  }
}

function clearReaderSwipeHandler() {
  if (state.readerSwipeCleanup) {
    state.readerSwipeCleanup();
    state.readerSwipeCleanup = null;
  }
}

function clearHeroRotation() {
  if (state.heroRotationTimer) {
    clearTimeout(state.heroRotationTimer);
    state.heroRotationTimer = null;
  }
  if (state.heroTransitionTimer) {
    clearTimeout(state.heroTransitionTimer);
    state.heroTransitionTimer = null;
  }
}

function isMobileReaderInteraction() {
  if (typeof window.matchMedia !== 'function') return false;
  return (
    window.matchMedia(MOBILE_READER_MEDIA).matches &&
    window.matchMedia(COARSE_POINTER_MEDIA).matches
  );
}

function hasSeenSwipeHint() {
  try {
    return localStorage.getItem(SWIPE_HINT_STORAGE_KEY) === '1';
  } catch (_error) {
    return false;
  }
}

function markSwipeHintSeen() {
  try {
    localStorage.setItem(SWIPE_HINT_STORAGE_KEY, '1');
  } catch (_error) {
    // Ignore localStorage write failures.
  }
}

function dismissSwipeHint(screen, persist = true) {
  const hint = screen.querySelector('.swipe-hint');
  if (!hint) return;

  hint.classList.add('is-dismissing');
  window.setTimeout(() => {
    hint.remove();
  }, 180);

  if (persist) markSwipeHintSeen();
}

function maybeShowSwipeHint(screen) {
  if (!isMobileReaderInteraction() || hasSeenSwipeHint()) return null;

  const hint = document.createElement('div');
  hint.className = 'swipe-hint';
  hint.setAttribute('aria-hidden', 'true');
  hint.innerHTML = `<span class="swipe-hint-arrow">←</span><span>${escapeHtml(t('reader.swipeHint', 'Swipe to continue'))}</span><span class="swipe-hint-arrow">→</span>`;
  screen.appendChild(hint);

  return window.setTimeout(() => {
    dismissSwipeHint(screen);
  }, SWIPE_HINT_DISMISS_MS);
}

function shouldHandleReaderSwipe(startX, startY, endX, endY, viewportWidth = window.innerWidth) {
  if (startX <= SWIPE_EDGE_GUARD_PX || startX >= viewportWidth - SWIPE_EDGE_GUARD_PX) {
    return false;
  }

  const deltaX = endX - startX;
  const deltaY = endY - startY;
  const absX = Math.abs(deltaX);
  const absY = Math.abs(deltaY);

  return (
    absX >= SWIPE_HORIZONTAL_THRESHOLD_PX &&
    absY <= SWIPE_VERTICAL_LIMIT_PX &&
    absX >= absY * SWIPE_DOMINANCE_RATIO
  );
}

function getSwipeDirection(startX, endX) {
  return endX < startX ? 1 : -1;
}

async function loadI18n(lang) {
  const normalizedLang = resolveI18nLang(lang);
  const response = await fetch(`/i18n/${encodeURIComponent(normalizedLang)}`);

  if (response.status === 404 && normalizedLang !== DEFAULT_I18N_LANG) {
    return loadI18n(DEFAULT_I18N_LANG);
  }

  if (!response.ok) {
    throw new Error(`Failed to load translations for ${normalizedLang}.`);
  }

  const dict = await response.json();
  state.i18nLang = normalizedLang;
  state.i18nDict = dict;
}

async function loadHeroScrolls() {
  if (state.heroScrolls.length > 0) return state.heroScrolls;

  const response = await fetch('/hero_scrolls.json');
  if (!response.ok) {
    throw new Error('Failed to load hero scrolls.');
  }

  const scrolls = await response.json();
  state.heroScrolls = Array.isArray(scrolls) ? scrolls : [];
  return state.heroScrolls;
}

function setDir(element, lang = state.lang) {
  if (!lang) {
    element.setAttribute('dir', 'auto');
    element.removeAttribute('lang');
    element.classList.remove('is-rtl');
    return;
  }

  const isRtl = isRtlLanguage(lang);
  element.setAttribute('dir', isRtl ? 'rtl' : 'auto');
  element.setAttribute('lang', resolveHtmlLang(lang));
  element.classList.toggle('is-rtl', isRtl);
}

function currentPath() {
  return window.location.pathname;
}

function currentRouteLanguage() {
  const params = new URLSearchParams(window.location.search);
  return params.get('lang') || 'English';
}

function updateHistory(path, lang, replace = false) {
  const url = new URL(window.location.href);
  url.pathname = path;
  if (lang) {
    url.searchParams.set('lang', lang);
  } else {
    url.searchParams.delete('lang');
  }

  if (replace) {
    window.history.replaceState({}, '', url);
  } else {
    window.history.pushState({}, '', url);
  }
}

function signalHeaders() {
  return state.signalCode ? { 'x-signal-code': state.signalCode } : {};
}

const api = {
  async getLangs() {
    const res = await fetch('/api/langs');
    if (!res.ok) throw new Error(t('error.loadLanguages', 'Failed to load languages.'));
    return res.json();
  },
  async getContent(lang, file, options = {}) {
    const headers = options.requireSignal ? signalHeaders() : {};
    const res = await fetch(`/api/content/${encodeURIComponent(lang)}/${encodeURIComponent(file)}`, { headers });
    if (res.status === 401 && options.requireSignal) {
      const body = await res.json().catch(() => null);
      const code = body?.code;
      const localizedErrors = {
        signal_required: t('gate.signalRequired', 'Enter SIGNAL to continue.'),
        signal_invalid: t('gate.signalInvalid', 'SIGNAL rejected.'),
      };
      throw new Error(localizedErrors[code] || t('gate.signalRequired', 'Enter SIGNAL to continue.'));
    }
    if (!res.ok) throw new Error(t('error.loadContent', 'Failed to load content.'));
    return res.text();
  },
  async unlockChapterOne(code) {
    const res = await fetch('/api/unlock/chapter1', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ code }),
    });

    const body = await res.json().catch(() => ({}));
    if (!res.ok) {
      const localizedErrors = {
        signal_invalid: t('gate.signalInvalid', 'SIGNAL rejected.'),
      };
      throw new Error(localizedErrors[body.code] || t('gate.signalInvalid', 'SIGNAL rejected.'));
    }

    return body;
  },
  async submitMoreSignup(lang, email) {
    const res = await fetch('/api/more-signups', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ lang, email }),
    });

    if (res.status === 429) throw new Error(t('error.rateLimited', 'Too many attempts. Try again soon.'));

    const contentType = res.headers.get('content-type') || '';
    if (!contentType.includes('application/json')) {
      throw new Error(t('error.unexpectedResponse', 'Unexpected server response.'));
    }

    const body = await res.json();
    if (!res.ok) {
      const localizedErrors = {
        missing_language: t('more.signup.languageRequired', 'Please choose a language first.'),
        signup_rate_limited: t('more.signup.rateLimited', 'Too many signup attempts. Please retry later.'),
        invalid_email: t('more.signup.invalidEmail', 'Please enter a valid email address.'),
        signup_storage_limit: t('more.signup.storageUnavailable', 'Signup storage is temporarily unavailable. Please try again later.'),
      };
      throw new Error(localizedErrors[body.code] || body.error || t('error.submitEmail', 'Failed to submit email.'));
    }
    return body;
  },
};

function buildPagesFromHtml(html, viewport) {
  const holder = document.createElement('div');
  holder.style.position = 'absolute';
  holder.style.visibility = 'hidden';
  holder.style.pointerEvents = 'none';
  holder.style.width = `${viewport.clientWidth}px`;
  holder.style.height = `${viewport.clientHeight}px`;
  holder.style.overflow = 'hidden';
  holder.style.lineHeight = getComputedStyle(viewport).lineHeight;
  holder.className = viewport.className;
  holder.setAttribute('dir', viewport.getAttribute('dir') || 'auto');
  const viewportLang = viewport.getAttribute('lang');
  if (viewportLang) holder.setAttribute('lang', viewportLang);
  document.body.appendChild(holder);

  const source = document.createElement('div');
  source.innerHTML = html;
  const nodes = [...source.childNodes].filter(
    (node) => !(node.nodeType === Node.TEXT_NODE && !node.textContent.trim())
  );

  const pages = [];
  let page = document.createElement('div');

  const commitPage = () => {
    if (page.childNodes.length > 0) {
      pages.push(page.innerHTML);
      page = document.createElement('div');
    }
  };

  nodes.forEach((node) => {
    const clone = node.cloneNode(true);
    const candidate = page.cloneNode(true);
    candidate.appendChild(clone);

    holder.innerHTML = '';
    holder.appendChild(candidate);

    const overflow = holder.scrollHeight > holder.clientHeight;

    if (overflow && page.childNodes.length === 0) {
      page.appendChild(clone);
      commitPage();
      return;
    }

    if (overflow) {
      commitPage();
    }

    page.appendChild(clone);
  });

  commitPage();
  if (pages.length === 0) {
    pages.push('<p></p>');
  }

  document.body.removeChild(holder);
  return pages;
}

function t(key, fallback = key) {
  return state.i18nDict[key] || fallback;
}

function tf(key, fallback, params = {}) {
  let text = t(key, fallback);
  Object.entries(params).forEach(([paramKey, paramValue]) => {
    text = text.replaceAll(`{${paramKey}}`, String(paramValue));
  });
  return text;
}

function getRandomHeroScroll() {
  if (state.heroScrolls.length === 0) {
    return {
      key: 'fallback',
      translations: {
        English: {
          title: 'SCROLL 00: THE DIAGNOSTIC',
          body: 'The world is terminally sick. This is the autopsy.',
        },
      },
    };
  }

  return state.heroScrolls[Math.floor(Math.random() * state.heroScrolls.length)];
}

function getHeroLines(scroll) {
  return Object.entries(scroll.translations).map(([lang, value]) => ({
    lang,
    title: value.title,
    body: value.body,
  }));
}

function getRandomHeroFrame() {
  if (state.heroLines.length === 0) return null;
  return state.heroLines[Math.floor(Math.random() * state.heroLines.length)];
}

function getNextHeroFrame() {
  if (state.heroLines.length === 0) return null;
  if (state.heroLines.length === 1) return state.heroLines[0];

  let nextFrame = getRandomHeroFrame();
  while (nextFrame === state.heroFrame) {
    nextFrame = getRandomHeroFrame();
  }
  return nextFrame;
}

function setHeroFrame(heroTitle, heroBody, frame) {
  if (!heroTitle || !heroBody || !frame) return;

  state.heroFrame = frame;
  heroTitle.textContent = frame.title;
  heroBody.textContent = frame.body;
  heroTitle.setAttribute('lang', resolveHtmlLang(frame.lang));
  heroTitle.setAttribute('dir', isRtlLanguage(frame.lang) ? 'rtl' : 'auto');
  heroTitle.classList.toggle('is-rtl', isRtlLanguage(frame.lang));
  heroBody.setAttribute('lang', resolveHtmlLang(frame.lang));
  heroBody.setAttribute('dir', isRtlLanguage(frame.lang) ? 'rtl' : 'auto');
  heroBody.classList.toggle('is-rtl', isRtlLanguage(frame.lang));
}

function startHeroRotation() {
  clearHeroRotation();
  const heroTitle = document.getElementById('hero-title');
  const heroBody = document.getElementById('hero-line');
  if (!heroTitle || !heroBody || state.heroLines.length <= 1) return;

  const scheduleNextFrame = () => {
    state.heroRotationTimer = window.setTimeout(runTransition, HERO_ROTATE_MS);
  };

  const runTransition = () => {
    const nextFrame = getNextHeroFrame();
    if (!nextFrame) return;

    heroTitle.classList.add('is-decomposing');
    heroBody.classList.add('is-decomposing');

    state.heroTransitionTimer = window.setTimeout(() => {
      setHeroFrame(heroTitle, heroBody, nextFrame);
      heroTitle.classList.remove('is-decomposing');
      heroBody.classList.remove('is-decomposing');
      state.heroTransitionTimer = null;
      scheduleNextFrame();
    }, HERO_DECOMPOSE_MS);
  };

  scheduleNextFrame();
}

async function renderLanding() {
  clearReaderResizeHandler();
  clearReaderSwipeHandler();
  clearHeroRotation();
  state.signalCode = null;
  state.lang = null;
  await loadI18n(DEFAULT_I18N_LANG);
  await loadHeroScrolls();
  const langs = await api.getLangs();
  state.heroLanguages = langs;
  state.heroScroll = getRandomHeroScroll();
  state.heroLines = getHeroLines(state.heroScroll);
  state.heroFrame = null;
  const initialHeroFrame = getRandomHeroFrame();

  app.innerHTML = `
    <section class="hero-shell">
      <div class="hero-copy">
        <p class="hero-kicker">${escapeHtml(t('landing.kicker', 'THE DIAGNOSTIC'))}</p>
        <p id="hero-title" class="hero-title">${escapeHtml(initialHeroFrame?.title || '')}</p>
        <h1 id="hero-line" class="hero-line">${escapeHtml(initialHeroFrame?.body || '')}</h1>
        <div class="hero-actions">
          <button class="listen-button" type="button" disabled aria-disabled="true">${escapeHtml(t('landing.listen', 'Listen'))}</button>
          <span class="hero-note">${escapeHtml(t('landing.listenSoon', 'Audio transmission pending.'))}</span>
        </div>
      </div>
      <section class="language-panel">
        <h2>${escapeHtml(t('language.select', 'Select Language'))}</h2>
        <p class="language-intro">${escapeHtml(t('landing.languagePrompt', 'Choose the tongue of the diagnosis.'))}</p>
        <div class="selection-grid" id="langs-grid"></div>
      </section>
    </section>
  `;

  const heroTitle = document.getElementById('hero-title');
  const heroLine = document.getElementById('hero-line');
  setHeroFrame(heroTitle, heroLine, initialHeroFrame);

  const grid = document.getElementById('langs-grid');
  langs.forEach((lang) => {
    const node = document.createElement('button');
    node.className = 'option language-option';
    node.textContent = resolveLanguageDisplayName(lang);
    node.setAttribute('lang', resolveHtmlLang(lang));
    node.setAttribute('dir', isRtlLanguage(lang) ? 'rtl' : 'auto');
    node.classList.toggle('is-rtl', isRtlLanguage(lang));
    node.addEventListener('click', async () => {
      updateHistory('/preface', lang);
      await renderRoute();
    });
    grid.appendChild(node);
  });

  startHeroRotation();

}

function renderSignup() {
  clearReaderResizeHandler();
  clearReaderSwipeHandler();
  clearHeroRotation();

  app.innerHTML = `
    <section class="postlude">
      <h2>${escapeHtml(tf('language.current', 'Language: {lang}', { lang: state.lang }))}</h2>
      <h3>${escapeHtml(t('more.signup.title', 'Want more chapters?'))}</h3>
      <p>${escapeHtml(t('more.signup.description', "Enter your email address and we'll notify you when more chapters are available."))}</p>
      <form id="more-signup-form" class="access-row">
        <input id="more-email" type="email" autocomplete="email" placeholder="${escapeHtml(t('more.signup.placeholder', 'you@example.com'))}" required autofocus />
        <button type="submit">${escapeHtml(t('more.signup.submit', 'Submit'))}</button>
      </form>
      <p id="more-signup-status" class="status"></p>
      <div class="footer-nav">
        <span class="nav-link" id="signup-back">[ &lt; ${escapeHtml(t('nav.back', 'BACK'))} ]</span>
      </div>
    </section>
  `;

  const form = document.getElementById('more-signup-form');
  const emailInput = document.getElementById('more-email');
  const status = document.getElementById('more-signup-status');
  const submitButton = form.querySelector('button[type="submit"]');

  form.addEventListener('submit', async (event) => {
    event.preventDefault();
    const email = emailInput.value.trim();

    if (!email || !emailInput.checkValidity()) {
      status.textContent = t('more.signup.invalidEmail', 'Please enter a valid email address.');
      emailInput.focus();
      return;
    }

    submitButton.disabled = true;
    status.textContent = t('more.signup.submitting', 'Submitting...');

    try {
      const response = await api.submitMoreSignup(state.lang, email);
      status.textContent = response.status === 'already_exists'
        ? t('more.signup.alreadyExists', 'You are already on the list for this language.')
        : t('more.signup.success', 'Thanks! You are on the list for updates.');
      if (response.status !== 'already_exists') {
        form.reset();
      }
    } catch (error) {
      status.textContent = error.message;
    } finally {
      submitButton.disabled = false;
    }
  });

  document.getElementById('signup-back').addEventListener('click', () => {
    renderChapter(CHAPTER_ONE_FILE).catch(renderFatalError);
  });
}

function renderSignalGate() {
  clearReaderResizeHandler();
  clearReaderSwipeHandler();
  clearHeroRotation();

  app.innerHTML = `
    <section class="prompt gate-prompt">
      <p class="gate-label">${escapeHtml(t('preface.complete', 'PREFACE COMPLETE'))}</p>
      <h2>${escapeHtml(t('gate.title', 'To see the Point of Divergence, enter the code [SIGNAL].'))}</h2>
      <p>${escapeHtml(t('gate.description', 'The code is given. Enter SIGNAL to continue.'))}</p>
      <form id="signal-form" class="access-row">
        <input id="signal-code" type="text" autocomplete="off" autocapitalize="characters" spellcheck="false" autofocus />
        <button type="submit">${escapeHtml(t('gate.enter', 'ENTER'))}</button>
      </form>
      <p id="signal-status" class="status"></p>
      <div class="footer-nav">
        <span class="nav-link" id="gate-back">[ &lt; ${escapeHtml(t('nav.back', 'BACK'))} ]</span>
      </div>
    </section>
  `;

  const form = document.getElementById('signal-form');
  const input = document.getElementById('signal-code');
  const status = document.getElementById('signal-status');

  form.addEventListener('submit', async (event) => {
    event.preventDefault();
    const code = input.value.trim();
    if (!code) {
      status.textContent = t('gate.enterCode', 'ENTER SIGNAL');
      input.focus();
      return;
    }

    status.textContent = t('gate.authorizing', 'VERIFYING SIGNAL...');
    try {
      await api.unlockChapterOne(code);
      state.signalCode = code;
      await renderChapter(CHAPTER_ONE_FILE);
    } catch (error) {
      state.signalCode = null;
      status.textContent = error.message;
      input.select();
    }
  });

  document.getElementById('gate-back').addEventListener('click', () => {
    renderPreface().catch(renderFatalError);
  });
}

async function renderChapter(file) {
  clearReaderSwipeHandler();
  app.innerHTML = `<p>${escapeHtml(t('loading.markdown', 'Loading markdown...'))}</p>`;

  try {
    const markdown = await api.getContent(state.lang, file, { requireSignal: file === CHAPTER_ONE_FILE });
    const unsafeHtml = marked.parse(markdown);
    const safeHtml = DOMPurify.sanitize(unsafeHtml);

    app.innerHTML = `
      <h2>${escapeHtml(state.lang)} / ${escapeHtml(file)}</h2>
      <section class="terminal-screen" id="reader-screen"></section>
      <div class="footer-nav">
        <span class="nav-link" id="reader-back">[ &lt; ${escapeHtml(t('nav.back', 'BACK'))} ]</span>
        <span id="page-indicator"></span>
        <span class="nav-link" id="reader-next">[ ${escapeHtml(t('nav.next', 'NEXT'))} &gt; ]</span>
      </div>
    `;

    const screen = document.getElementById('reader-screen');
    setDir(screen);

    const indicator = document.getElementById('page-indicator');
    state.pageIndex = 0;
    let swipeHintTimer = null;

    const updatePageIndicator = () => {
      indicator.textContent = tf('reader.pageIndicator', 'PAGE {current} / {total}', {
        current: state.pageIndex + 1,
        total: state.pages.length,
      });
    };

    const setReaderPage = (transitionDirection = 0) => {
      screen.classList.remove('is-transitioning-next', 'is-transitioning-back');
      screen.innerHTML = state.pages[state.pageIndex] || '<p></p>';
      updatePageIndicator();
      swipeHintTimer = maybeShowSwipeHint(screen);

      if (!transitionDirection) return;

      const transitionClass = transitionDirection > 0 ? 'is-transitioning-next' : 'is-transitioning-back';
      window.requestAnimationFrame(() => {
        screen.classList.add(transitionClass);
        window.setTimeout(() => {
          screen.classList.remove(transitionClass);
        }, PAGE_TRANSITION_MS);
      });
    };

    const goToAdjacentPage = (direction, options = {}) => {
      const nextIndex = state.pageIndex + direction;
      if (nextIndex >= 0 && nextIndex < state.pages.length) {
        if (swipeHintTimer) {
          window.clearTimeout(swipeHintTimer);
          swipeHintTimer = null;
        }
        dismissSwipeHint(screen);
        state.pageIndex = nextIndex;
        setReaderPage(options.animate === false ? 0 : direction);
        return true;
      }

      return false;
    };

    const goReaderBack = () => {
      if (goToAdjacentPage(-1)) {
        return true;
      }

      if (file === PREFACE_FILE) {
        updateHistory('/', null);
        renderRoute().catch(renderFatalError);
        return true;
      }

      renderSignalGate();
      return true;
    };

    const goReaderNext = () => {
      if (goToAdjacentPage(1)) {
        return true;
      }

      if (file === PREFACE_FILE) {
        renderSignalGate();
        return true;
      }

      renderSignup();
      return true;
    };

    const renderPages = () => {
      if (swipeHintTimer) {
        window.clearTimeout(swipeHintTimer);
        swipeHintTimer = null;
      }
      state.pages = buildPagesFromHtml(safeHtml, screen);
      state.pageIndex = Math.min(state.pageIndex, state.pages.length - 1);
      setReaderPage(0);
    };

    renderPages();

    document.getElementById('reader-back').addEventListener('click', () => {
      goReaderBack();
    });

    document.getElementById('reader-next').addEventListener('click', () => {
      goReaderNext();
    });

    clearReaderResizeHandler();
    state.readerResizeHandler = () => {
      renderPages();
    };
    window.addEventListener('resize', state.readerResizeHandler);

    const installSwipeNavigation = () => {
      let touchStart = null;

      const onTouchStart = (event) => {
        if (!isMobileReaderInteraction() || event.touches.length !== 1) {
          touchStart = null;
          return;
        }

        const touch = event.touches[0];
        touchStart = {
          x: touch.clientX,
          y: touch.clientY,
        };
      };

      const onTouchEnd = (event) => {
        if (!touchStart || event.changedTouches.length !== 1 || !isMobileReaderInteraction()) {
          touchStart = null;
          return;
        }

        const touch = event.changedTouches[0];
        const start = touchStart;
        touchStart = null;

        if (!shouldHandleReaderSwipe(start.x, start.y, touch.clientX, touch.clientY)) {
          return;
        }

        const direction = getSwipeDirection(start.x, touch.clientX);
        const handled = direction > 0 ? goReaderNext() : goReaderBack();
        if (handled) {
          event.preventDefault();
        }
      };

      screen.addEventListener('touchstart', onTouchStart, { passive: true });
      screen.addEventListener('touchend', onTouchEnd, { passive: false });

      return () => {
        if (swipeHintTimer) {
          window.clearTimeout(swipeHintTimer);
          swipeHintTimer = null;
        }
        screen.removeEventListener('touchstart', onTouchStart);
        screen.removeEventListener('touchend', onTouchEnd);
      };
    };

    state.readerSwipeCleanup = installSwipeNavigation();
  } catch (error) {
    app.innerHTML = `<p>${escapeHtml(error.message)}</p>`;
  }
}

async function renderPreface() {
  clearHeroRotation();
  state.lang = currentRouteLanguage();
  await loadI18n(state.lang);
  setDir(document.body, state.lang);
  await renderChapter(PREFACE_FILE);
}

function renderFatalError(error) {
  clearReaderResizeHandler();
  clearReaderSwipeHandler();
  clearHeroRotation();
  app.innerHTML = `<p>${escapeHtml(error.message)}</p>`;
}

async function renderRoute() {
  if (currentPath() === '/preface') {
    await renderPreface();
    return;
  }

  setDir(document.body, null);
  await renderLanding();
}

window.addEventListener('popstate', () => {
  renderRoute().catch(renderFatalError);
});

ensureSchemeToggle();
renderRoute().catch(renderFatalError);
