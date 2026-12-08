/**
 * PipeTube Shared Client Engine (Zero External Dependencies)
 * - 2-state OS-aware Theme Toggle (System <-> Explicit Override)
 * - Native Popover Mobile Navigation with lightweight vanilla fallback
 * - YouTube Extraction Pipeline with AbortController & session memoization
 * - Dynamic Quick Actions + WAI-ARIA Format Tabs + Hidden-iframe Error-Safe Downloads
 */
(function () {
  'use strict';

  const YT_URL_RE = /^(https?:\/\/)?(www\.|m\.|music\.)?(youtube\.com\/(watch\?.*v=|shorts\/|embed\/|v\/|live\/)|youtu\.be\/)([a-zA-Z0-9_-]{11})/i;

  /* ------------------------------------------------------------------------
     1. Theme Management (Modern Web Guidance 2-state System/Override)
     ------------------------------------------------------------------------ */
  function getOsScheme() {
    return window.matchMedia && window.matchMedia('(prefers-color-scheme: light)').matches
      ? 'light'
      : 'dark';
  }

  function applyTheme(stored) {
    const metaScheme = document.querySelector('meta[name="color-scheme"]');
    const metaTheme = document.querySelector('meta[name="theme-color"]');
    const effective = stored === 'light' || stored === 'dark' ? stored : getOsScheme();

    if (metaScheme) {
      metaScheme.setAttribute('content', stored === 'light' || stored === 'dark' ? stored : 'light dark');
    }
    if (stored === 'light' || stored === 'dark') {
      document.documentElement.setAttribute('data-theme', stored);
    } else {
      document.documentElement.removeAttribute('data-theme');
    }
    if (metaTheme) {
      metaTheme.setAttribute('content', effective === 'light' ? '#f5f6f8' : '#090a0d');
    }

    const btn = document.getElementById('theme-toggle');
    if (btn) {
      const nextLabel = effective === 'dark' ? 'Switch to light theme' : 'Switch to dark theme';
      btn.setAttribute('aria-label', nextLabel);
      btn.setAttribute('title', nextLabel);
    }
  }

  function initThemeToggle() {
    let stored = null;
    try {
      stored = localStorage.getItem('pipetube_theme');
    } catch (_) {}
    applyTheme(stored);

    const btn = document.getElementById('theme-toggle');
    if (btn) {
      btn.addEventListener('click', () => {
        let currentStored = null;
        try {
          currentStored = localStorage.getItem('pipetube_theme');
        } catch (_) {}
        const osScheme = getOsScheme();
        const effective = currentStored === 'light' || currentStored === 'dark' ? currentStored : osScheme;
        const target = effective === 'dark' ? 'light' : 'dark';

        if (target === osScheme) {
          try { localStorage.removeItem('pipetube_theme'); } catch (_) {}
          applyTheme(null);
        } else {
          try { localStorage.setItem('pipetube_theme', target); } catch (_) {}
          applyTheme(target);
        }
      });
    }

    if (window.matchMedia) {
      const mq = window.matchMedia('(prefers-color-scheme: light)');
      const onOsChange = () => {
        let s = null;
        try { s = localStorage.getItem('pipetube_theme'); } catch (_) {}
        if (!s) applyTheme(null);
      };
      if (mq.addEventListener) mq.addEventListener('change', onOsChange);
    }
  }

  /* ------------------------------------------------------------------------
     2. Responsive Mobile Popover Navigation (Native Popover + 18-line Fallback)
     ------------------------------------------------------------------------ */
  function initNavigation() {
    const toggle = document.getElementById('menu-toggle');
    const menu = document.getElementById('site-menu');
    if (!toggle || !menu) return;

    const nativePopover = Object.hasOwn(HTMLElement.prototype, 'popover');
    const closeMenu = () => {
      if (nativePopover) {
        try {
          if (menu.matches(':popover-open')) menu.hidePopover();
        } catch (_) {}
      } else if (menu.classList.contains('is-fallback-open')) {
        menu.classList.remove('is-fallback-open');
        toggle.setAttribute('aria-expanded', 'false');
      }
    };

    // Close menu when clicking an in-page link (e.g. #faq)
    menu.addEventListener('click', (e) => {
      if (e.target.closest('a')) closeMenu();
    });

    // Dismiss top-layer popover cleanly if viewport widens past mobile breakpoint
    if (window.matchMedia) {
      const wideMq = window.matchMedia('(width > 60rem)');
      const onWideChange = (ev) => {
        if (ev.matches) closeMenu();
      };
      if (wideMq.addEventListener) wideMq.addEventListener('change', onWideChange);
    }

    if (nativePopover) {
      menu.addEventListener('toggle', (ev) => {
        toggle.setAttribute('aria-expanded', ev.newState === 'open' ? 'true' : 'false');
      });
      return;
    }

    // Minimal vanilla fallback when native Popover API is unavailable
    const setOpen = (open) => {
      menu.classList.toggle('is-fallback-open', open);
      toggle.setAttribute('aria-expanded', open ? 'true' : 'false');
    };
    toggle.addEventListener('click', (e) => {
      e.stopPropagation();
      setOpen(!menu.classList.contains('is-fallback-open'));
    });
    document.addEventListener('click', (e) => {
      if (menu.classList.contains('is-fallback-open') && !menu.contains(e.target) && e.target !== toggle) {
        setOpen(false);
      }
    });
    document.addEventListener('keydown', (e) => {
      if (e.key === 'Escape' && menu.classList.contains('is-fallback-open')) {
        setOpen(false);
        toggle.focus();
      }
    });
  }

  function isNavMenuOpen() {
    const menu = document.getElementById('site-menu');
    if (!menu) return false;
    if (menu.classList.contains('is-fallback-open')) return true;
    if (Object.hasOwn(HTMLElement.prototype, 'popover')) {
      try {
        return menu.matches(':popover-open');
      } catch (_) {}
    }
    return false;
  }

  /* ------------------------------------------------------------------------
     3. Safe Helpers
     ------------------------------------------------------------------------ */
  function safeThumbUrl(url) {
    if (!url) return '';
    try {
      const parsed = new URL(url, window.location.origin);
      return parsed.protocol === 'https:' || parsed.protocol === 'http:' ? parsed.href : '';
    } catch (_) {
      return '';
    }
  }

  function extractVideoId(raw) {
    const m = YT_URL_RE.exec((raw || '').trim());
    return m ? m[5] : null;
  }

  function normalizeYouTubeUrl(raw) {
    const trimmed = (raw || '').trim();
    const vid = extractVideoId(trimmed);
    return vid ? ('https://www.youtube.com/watch?v=' + vid) : trimmed;
  }

  function createEl(tag, className, text) {
    const el = document.createElement(tag);
    if (className) el.className = className;
    if (text !== undefined) el.textContent = text;
    return el;
  }

  async function safeParseJson(response) {
    const text = await response.text();
    try {
      return JSON.parse(text);
    } catch (_) {
      return {
        success: false,
        error: {
          code: 'HTTP_' + response.status,
          message: response.ok
            ? 'Unexpected response from server.'
            : 'Server returned HTTP ' + response.status + '. Please try again.'
        }
      };
    }
  }

  /* ------------------------------------------------------------------------
     4. Converter Application (Guarded on #extract-form)
     ------------------------------------------------------------------------ */
  function initConverter() {
    const form = document.getElementById('extract-form');
    if (!form) return;

    const mainEl = document.querySelector('main[data-default-filter]');
    const defaultFilter = (mainEl && mainEl.getAttribute('data-default-filter')) || 'all';

    const urlInput = document.getElementById('url-input');
    const pasteBtn = document.getElementById('paste-btn');
    const clearBtn = document.getElementById('clear-btn');
    const submitBtn = document.getElementById('submit-btn');
    const charCounter = document.getElementById('char-counter');

    const statusPanel = document.getElementById('status-panel');
    const statusTitle = document.getElementById('status-title');
    const statusDetail = document.getElementById('status-detail');
    const statusElapsed = document.getElementById('status-elapsed');
    const statusProgress = document.getElementById('status-progress');

    const errorPanel = document.getElementById('error-panel');
    const errorCode = document.getElementById('error-code');
    const errorMessage = document.getElementById('error-message');

    const resultPanel = document.getElementById('result-panel');
    const thumbContainer = document.getElementById('thumb-container');
    const videoIdEl = document.getElementById('video-id');
    const videoTitleEl = document.getElementById('video-title');
    const videoUploaderEl = document.getElementById('video-uploader');
    const videoDurationMeta = document.getElementById('video-duration-meta');
    const quickActionsEl = document.getElementById('quick-actions');

    const tablist = document.getElementById('format-tablist');
    const tabs = tablist ? Array.from(tablist.querySelectorAll('[role="tab"]')) : [];
    const formatsTbody = document.getElementById('formats-tbody');
    const showMoreWrap = document.getElementById('show-more-container');
    const toggleMoreBtn = document.getElementById('toggle-more-btn');
    const liveAnnouncer = document.getElementById('sr-announcer');

    let currentVideoUrl = '';
    let currentVideoTitle = '';
    let currentFormats = [];
    let activeFilter = defaultFilter;
    let isExpanded = false;
    let activeExtractController = null;
    let isDownloading = false;
    let elapsedTimer = null;
    let statusOwnerSeq = 0;

    // Session-only in-memory cache so re-submitting the same video ID avoids burning rate-limit quota
    const sessionInfoCache = new Map();

    // Hidden same-origin iframe for error-safe downloads
    const dlIframe = document.createElement('iframe');
    dlIframe.name = 'pipetube_dl_frame';
    dlIframe.title = 'Download transport';
    dlIframe.hidden = true;
    dlIframe.setAttribute('aria-hidden', 'true');
    dlIframe.tabIndex = -1;
    document.body.appendChild(dlIframe);

    function announce(msg) {
      if (!liveAnnouncer) return;
      liveAnnouncer.textContent = '';
      window.setTimeout(() => {
        liveAnnouncer.textContent = msg;
      }, 30);
    }

    function showError(code, msg) {
      if (!errorPanel) return;
      if (errorCode) errorCode.textContent = code || 'ERROR';
      if (errorMessage) errorMessage.textContent = msg || 'Something went wrong. Please try again.';
      errorPanel.hidden = false;
    }

    function hideError() {
      if (errorPanel) errorPanel.hidden = true;
    }

    function startStatus(titleText, detailText, indeterminate) {
      statusOwnerSeq++;
      const ownerId = statusOwnerSeq;
      if (!statusPanel) return ownerId;
      if (elapsedTimer) clearInterval(elapsedTimer);
      const t0 = performance.now();
      if (statusTitle) statusTitle.textContent = titleText;
      if (statusDetail) statusDetail.textContent = detailText;
      if (statusElapsed) statusElapsed.textContent = '0.0s';
      if (statusProgress) {
        if (indeterminate) {
          statusProgress.removeAttribute('value');
        } else {
          statusProgress.setAttribute('value', '100');
        }
        statusProgress.setAttribute('aria-label', titleText);
      }
      statusPanel.hidden = false;
      elapsedTimer = window.setInterval(() => {
        if (statusElapsed) {
          statusElapsed.textContent = ((performance.now() - t0) / 1000).toFixed(1) + 's';
        }
      }, 150);
      return ownerId;
    }

    function stopStatus(hideNow, ownerId) {
      if (ownerId !== undefined && ownerId !== statusOwnerSeq) return;
      if (elapsedTimer) {
        clearInterval(elapsedTimer);
        elapsedTimer = null;
      }
      if (statusPanel && hideNow) {
        statusPanel.hidden = true;
      }
    }

    function syncInputControls() {
      const val = urlInput.value.trim();
      if (charCounter) charCounter.textContent = val.length + ' chars';
      if (clearBtn) clearBtn.hidden = val.length === 0;
      if (pasteBtn) pasteBtn.hidden = val.length > 0;
    }

    urlInput.addEventListener('input', syncInputControls);

    if (clearBtn) {
      clearBtn.addEventListener('click', () => {
        urlInput.value = '';
        syncInputControls();
        hideError();
        urlInput.focus();
      });
    }

    if (pasteBtn) {
      pasteBtn.addEventListener('click', async () => {
        try {
          const text = (await navigator.clipboard.readText()).trim();
          if (text) {
            urlInput.value = text;
            syncInputControls();
            if (extractVideoId(text)) {
              form.requestSubmit();
            } else {
              urlInput.focus();
            }
          }
        } catch (_) {
          urlInput.focus();
        }
      });
    }

    // Safe global keyboard shortcuts: '/' focuses input, Cmd/Ctrl+V outside editable fields pastes YouTube URL
    document.addEventListener('keydown', (e) => {
      if (e.isComposing) return;
      const target = e.target;
      const inEditable = target && (
        target.tagName === 'INPUT' ||
        target.tagName === 'TEXTAREA' ||
        target.tagName === 'SELECT' ||
        target.isContentEditable
      );
      if (inEditable) return;
      if (isNavMenuOpen()) return;

      if (e.key === '/' && !e.ctrlKey && !e.metaKey && !e.altKey) {
        e.preventDefault();
        urlInput.focus();
        urlInput.select();
      }
    });

    document.addEventListener('paste', (e) => {
      const target = e.target;
      const inEditable = target && (
        target.tagName === 'INPUT' ||
        target.tagName === 'TEXTAREA' ||
        target.tagName === 'SELECT' ||
        target.isContentEditable
      );
      if (inEditable) return;
      const text = (e.clipboardData && e.clipboardData.getData('text') || '').trim();
      if (extractVideoId(text)) {
        e.preventDefault();
        urlInput.value = text;
        syncInputControls();
        form.requestSubmit();
      }
    });

    /* --- Tabs (Full WAI-ARIA pattern) --- */
    function selectTab(filterKey, moveFocus) {
      activeFilter = filterKey;
      tabs.forEach((tab) => {
        const selected = tab.dataset.filter === filterKey;
        tab.setAttribute('aria-selected', selected ? 'true' : 'false');
        tab.tabIndex = selected ? 0 : -1;
        if (selected && moveFocus) tab.focus();
      });
      applyFormatFilter();
    }

    tabs.forEach((tab) => {
      tab.addEventListener('click', () => selectTab(tab.dataset.filter, false));
      tab.addEventListener('keydown', (e) => {
        const idx = tabs.indexOf(tab);
        if (idx === -1) return;
        if (e.key === 'ArrowRight') {
          e.preventDefault();
          selectTab(tabs[(idx + 1) % tabs.length].dataset.filter, true);
        } else if (e.key === 'ArrowLeft') {
          e.preventDefault();
          selectTab(tabs[(idx - 1 + tabs.length) % tabs.length].dataset.filter, true);
        } else if (e.key === 'Home') {
          e.preventDefault();
          selectTab(tabs[0].dataset.filter, true);
        } else if (e.key === 'End') {
          e.preventDefault();
          selectTab(tabs[tabs.length - 1].dataset.filter, true);
        }
      });
    });

    function updateShowMoreLabel() {
      if (!toggleMoreBtn) return;
      const dict = window.PipeTubeI18n && window.PipeTubeI18n.getDictionary
        ? window.PipeTubeI18n.getDictionary()
        : {};
      toggleMoreBtn.textContent = isExpanded
        ? (dict.btn_show_less || 'Show fewer formats')
        : (dict.btn_show_more || 'Show all resolutions (4K, 2K & mobile)');
    }

    if (toggleMoreBtn) {
      toggleMoreBtn.addEventListener('click', () => {
        isExpanded = !isExpanded;
        applyFormatFilter();
      });
    }

    window.addEventListener('pipetube:langchange', updateShowMoreLabel);

    function applyFormatFilter() {
      if (!formatsTbody) return;
      const rows = Array.from(formatsTbody.querySelectorAll('tr[data-type]'));
      let matchingCount = 0;
      let hiddenExtraCount = 0;

      rows.forEach((row) => {
        const typeMatch = activeFilter === 'all' || row.dataset.type === activeFilter;
        const isExtra = row.dataset.extra === '1';
        if (typeMatch) {
          matchingCount++;
          if (isExtra && !isExpanded && activeFilter === 'all') {
            row.hidden = true;
            hiddenExtraCount++;
          } else {
            row.hidden = false;
          }
        } else {
          row.hidden = true;
        }
      });

      // Fallback to 'all' if the page's default filter yields 0 formats
      if (matchingCount === 0 && activeFilter !== 'all' && rows.length > 0) {
        selectTab('all', false);
        return;
      }

      if (showMoreWrap) {
        const shouldShowToggle = activeFilter === 'all' && (hiddenExtraCount > 0 || isExpanded);
        showMoreWrap.hidden = !shouldShowToggle;
        if (shouldShowToggle) updateShowMoreLabel();
      }
    }

    function setAllDownloadButtonsDisabled(disabled) {
      const btns = document.querySelectorAll('.js-dl-trigger');
      btns.forEach((b) => {
        b.disabled = disabled;
      });
    }

    /* --- Render Extracted Results --- */
    function renderResults(data) {
      currentVideoTitle = data.title || 'video';
      currentFormats = Array.isArray(data.formats) ? data.formats : [];

      if (thumbContainer) {
        thumbContainer.textContent = '';
        const src = safeThumbUrl(data.thumbnail);
        if (src) {
          const img = document.createElement('img');
          img.src = src;
          img.alt = data.title ? ('Thumbnail: ' + data.title) : 'Video thumbnail';
          img.className = 'thumb-img';
          img.referrerPolicy = 'no-referrer';
          img.decoding = 'async';
          img.addEventListener('error', () => { img.remove(); });
          thumbContainer.appendChild(img);
        }
        const dur = createEl('span', 'thumb-duration', data.duration_formatted || '--:--');
        thumbContainer.appendChild(dur);
      }

      if (videoIdEl) videoIdEl.textContent = 'ID: ' + (data.id || '------');
      if (videoTitleEl) videoTitleEl.textContent = data.title || 'Untitled';
      if (videoUploaderEl) videoUploaderEl.textContent = data.uploader || 'Unknown';
      if (videoDurationMeta) videoDurationMeta.textContent = data.duration_formatted || '--:--';

      // Build Quick Actions dynamically from actual returned formats
      if (quickActionsEl) {
        quickActionsEl.textContent = '';
        const videos = currentFormats.filter((f) => !f.is_audio_only);
        const audios = currentFormats.filter((f) => f.is_audio_only);

        const bestVideo =
          videos.find((f) => (parseInt(f.resolution, 10) || 0) === 1080) ||
          videos.find((f) => (parseInt(f.resolution, 10) || 0) <= 1080) ||
          videos[0] ||
          null;
        const bestAudio = audios[0] || null;

        const makeQuickBtn = (fmt, isPrimaryStyle, label) => {
          const btn = createEl('button', (isPrimaryStyle ? 'btn-primary' : 'btn-secondary') + ' js-dl-trigger', label);
          btn.type = 'button';
          btn.dataset.format = fmt.format_id;
          btn.dataset.resolution = fmt.is_audio_only ? (fmt.ext || 'audio').toUpperCase() : (fmt.resolution || 'MP4');
          btn.dataset.isAudio = fmt.is_audio_only ? '1' : '0';
          return btn;
        };

        if (defaultFilter === 'audio') {
          if (bestAudio) {
            const ext = (bestAudio.ext || 'm4a').toUpperCase();
            quickActionsEl.appendChild(makeQuickBtn(bestAudio, true, 'Best Audio · ' + ext + ' ↓'));
          }
          if (bestVideo) {
            quickActionsEl.appendChild(makeQuickBtn(bestVideo, false, 'Best MP4 · ' + bestVideo.resolution + ' ↓'));
          }
        } else {
          if (bestVideo) {
            quickActionsEl.appendChild(makeQuickBtn(bestVideo, true, 'Best MP4 · ' + bestVideo.resolution + ' ↓'));
          }
          if (bestAudio) {
            const ext = (bestAudio.ext || 'm4a').toUpperCase();
            quickActionsEl.appendChild(makeQuickBtn(bestAudio, false, 'Best Audio · ' + ext + ' ↓'));
          }
        }
      }

      // Render semantic 4-column table (Quality + Badge, Size, Format, Action)
      if (formatsTbody) {
        formatsTbody.textContent = '';
        isExpanded = false;

        if (currentFormats.length === 0) {
          const tr = document.createElement('tr');
          const td = createEl('td', 'mono-cell', 'No downloadable formats available for this video.');
          td.colSpan = 4;
          tr.appendChild(td);
          formatsTbody.appendChild(tr);
        } else {
          const videoFormats = currentFormats.filter((f) => !f.is_audio_only);
          const has1080 = videoFormats.some((f) => (parseInt(f.resolution, 10) || 0) === 1080);
          let seenFirstAudio = false;

          currentFormats.forEach((f) => {
            const isAudio = !!f.is_audio_only;
            const height = parseInt(f.resolution, 10) || 0;

            let badgeText = 'VIDEO';
            let badgeClass = 'badge badge-neutral';
            let titleText = f.resolution || 'Standard';
            let subText = f.format_note || 'MP4 + Audio';
            let isPrimary = false;

            if (isAudio) {
              if (!seenFirstAudio) {
                seenFirstAudio = true;
                isPrimary = true;
                badgeText = 'BEST AUDIO';
                badgeClass = 'badge badge-cyan';
                titleText = 'Original Stereo Audio (' + (f.ext || 'm4a').toUpperCase() + ')';
                subText = f.format_note || 'Native lossless extract';
              } else {
                isPrimary = false;
                badgeText = 'AUDIO';
                badgeClass = 'badge badge-neutral';
                titleText = 'Alternative Audio (' + (f.ext || 'webm').toUpperCase() + ')';
                subText = f.format_note || 'Alternative stream';
              }
            } else if (height >= 4320) {
              badgeText = '8K UHD';
              badgeClass = 'badge badge-soft';
              titleText = '8K Ultra HD (' + height + 'p)';
              subText = f.format_note || 'VP9 / AV1 + AAC Muxed';
            } else if (height >= 2160) {
              badgeText = '4K UHD';
              badgeClass = 'badge badge-soft';
              titleText = '4K Ultra HD (2160p)';
              subText = f.format_note || 'H.264 / VP9 + AAC Muxed';
            } else if (height >= 1440) {
              badgeText = '2K QHD';
              badgeClass = 'badge badge-soft';
              titleText = '2K Quad HD (1440p)';
              subText = f.format_note || '1440p + AAC Muxed';
            } else if (height === 1080 || (!has1080 && height === 720)) {
              isPrimary = true;
              badgeText = 'RECOMMENDED';
              badgeClass = 'badge badge-accent';
              titleText = height === 1080 ? '1080p Full HD' : '720p HD';
              subText = f.format_note || 'Full Audio Muxed · MP4';
            } else if (height === 720) {
              isPrimary = true;
              badgeText = 'HD';
              badgeClass = 'badge badge-soft';
              titleText = '720p HD';
              subText = f.format_note || 'Standard HD · MP4';
            } else if (height === 480) {
              isPrimary = true;
              badgeText = 'SD';
              badgeClass = 'badge badge-neutral';
              titleText = '480p SD';
              subText = f.format_note || 'Compact MP4';
            } else {
              badgeText = 'MOBILE';
              badgeClass = 'badge badge-neutral';
              titleText = (height || '360') + 'p Mobile';
              subText = f.format_note || 'Fast save · MP4';
            }

            if (
              !isAudio &&
              !videoFormats.some((v) => {
                const h = parseInt(v.resolution, 10) || 0;
                return h === 1080 || h === 720 || h === 480;
              }) &&
              f === videoFormats[0]
            ) {
              isPrimary = true;
              badgeText = 'RECOMMENDED';
              badgeClass = 'badge badge-accent';
            }

            const tr = document.createElement('tr');
            tr.dataset.type = isAudio ? 'audio' : 'video';
            tr.dataset.extra = isPrimary ? '0' : '1';

            // Column 1: Row header (<th scope="row">) with badge + quality title/spec
            const thQuality = document.createElement('th');
            thQuality.scope = 'row';
            const qCell = createEl('div', 'quality-cell');
            qCell.appendChild(createEl('span', badgeClass, badgeText));
            const qMain = createEl('div', 'quality-main');
            qMain.appendChild(createEl('span', 'quality-title', titleText));
            qMain.appendChild(createEl('span', 'quality-sub', subText));
            qCell.appendChild(qMain);
            thQuality.appendChild(qCell);

            // Column 2: Filesize
            const tdSize = createEl('td', 'mono-cell', f.filesize_formatted || 'Dynamic');

            // Column 3: Container extension
            const tdExt = createEl('td', 'mono-cell col-ext', (f.ext || 'mp4').toUpperCase());

            // Column 4: Download button
            const tdAction = createEl('td', 'col-action');
            const dlBtn = createEl(
              'button',
              'btn-row-dl js-dl-trigger',
              isAudio ? ('Download ' + (f.ext || 'audio').toUpperCase() + ' ↓') : 'Download MP4 ↓'
            );
            dlBtn.type = 'button';
            dlBtn.dataset.format = f.format_id;
            dlBtn.dataset.resolution = titleText;
            dlBtn.dataset.isAudio = isAudio ? '1' : '0';
            tdAction.appendChild(dlBtn);

            tr.appendChild(thQuality);
            tr.appendChild(tdSize);
            tr.appendChild(tdExt);
            tr.appendChild(tdAction);
            formatsTbody.appendChild(tr);
          });
        }
      }

      if (tabs.length > 0) {
        selectTab(defaultFilter, false);
      } else {
        applyFormatFilter();
      }

      if (isDownloading) {
        setAllDownloadButtonsDisabled(true);
      }

      if (resultPanel) {
        resultPanel.hidden = false;
        const reduceMotion = window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;
        resultPanel.scrollIntoView({ behavior: reduceMotion ? 'auto' : 'smooth', block: 'nearest' });
      }
      announce('Found ' + currentFormats.length + ' downloadable formats for ' + currentVideoTitle);
    }

    /* --- Submit Handler (/api/info with AbortController) --- */
    form.addEventListener('submit', async (e) => {
      e.preventDefault();
      const rawUrl = urlInput.value.trim();
      if (!rawUrl) {
        urlInput.focus();
        return;
      }

      hideError();

      // Always abort any in-flight extraction before serving cache or dispatching a new request
      if (activeExtractController) {
        activeExtractController.abort();
        activeExtractController = null;
      }

      const normalizedUrl = normalizeYouTubeUrl(rawUrl);
      const vid = extractVideoId(rawUrl);
      if (vid && sessionInfoCache.has(vid)) {
        if (!isDownloading) stopStatus(true);
        submitBtn.disabled = false;
        currentVideoUrl = normalizedUrl;
        renderResults(sessionInfoCache.get(vid));
        return;
      }

      const controller = new AbortController();
      activeExtractController = controller;

      if (resultPanel) resultPanel.hidden = true;
      submitBtn.disabled = true;
      currentVideoUrl = normalizedUrl;

      const extractStatusId = startStatus(
        'Extracting media streams…',
        'Validating YouTube URI and querying zero-disk pipeline',
        true
      );

      try {
        const response = await fetch('/api/info', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ url: normalizedUrl }),
          signal: controller.signal
        });

        const res = await safeParseJson(response);
        if (controller.signal.aborted) return;

        if (!response.ok || !res.success) {
          stopStatus(true, extractStatusId);
          const err = res.error || { code: 'HTTP_' + response.status, message: 'Failed to extract video info.' };
          showError(err.code, err.message);
          return;
        }

        stopStatus(true, extractStatusId);
        if (vid && res.data) {
          sessionInfoCache.set(vid, res.data);
        }
        renderResults(res.data);
      } catch (err) {
        if (err && err.name === 'AbortError') return;
        stopStatus(true, extractStatusId);
        showError('NETWORK_ERROR', 'Unable to reach extraction server: ' + (err.message || 'Connection failed'));
      } finally {
        if (activeExtractController === controller) {
          submitBtn.disabled = false;
          activeExtractController = null;
        }
      }
    });

    /* --- Unified Download Handler (POST /api/resolve -> Hidden iframe /api/proxy) --- */
    async function triggerDownload(btn) {
      if (isDownloading || !btn || btn.disabled) return;
      isDownloading = true;
      hideError();
      setAllDownloadButtonsDisabled(true);

      const formatId = btn.dataset.format;
      const resolution = btn.dataset.resolution || 'HD';
      const isAudio = btn.dataset.isAudio === '1';
      const originalLabel = btn.textContent;
      btn.textContent = isAudio ? 'Preparing audio…' : 'Muxing stream…';

      const token = 'dl_' + Date.now() + '_' + Math.floor(Math.random() * 100000);
      const cookieKey = 'dl_token_' + token + '=1';

      const dlStatusId = startStatus(
        isAudio ? ('Streaming ' + resolution) : ('Live muxing ' + resolution),
        'Resolving stream and opening zero-disk pipe…',
        true
      );

      let pollTimer = null;
      let timeoutTimer = null;
      let settled = false;

      const finish = (outcome, detailMsg) => {
        if (settled) return;
        settled = true;
        if (pollTimer) clearInterval(pollTimer);
        if (timeoutTimer) clearTimeout(timeoutTimer);
        document.cookie = 'dl_token_' + token + '=; Path=/; Max-Age=0; SameSite=Lax';

        if (outcome === 'error') {
          dlIframe.onload = null;
          stopStatus(true, dlStatusId);
          btn.textContent = originalLabel;
          setAllDownloadButtonsDisabled(false);
          isDownloading = false;
          return;
        }

        if (dlStatusId === statusOwnerSeq) {
          if (statusProgress) statusProgress.setAttribute('value', '100');
          if (statusTitle) {
            statusTitle.textContent = outcome === 'confirmed'
              ? 'Download started'
              : 'Download requested';
          }
          if (statusDetail) statusDetail.textContent = detailMsg;
        }
        stopStatus(false, dlStatusId);

        btn.textContent = outcome === 'confirmed' ? '✓ Started' : '✓ Requested';
        announce(detailMsg);

        window.setTimeout(() => {
          btn.textContent = originalLabel;
          setAllDownloadButtonsDisabled(false);
          isDownloading = false;
          if (statusPanel && dlStatusId === statusOwnerSeq) {
            statusPanel.hidden = true;
          }
        }, 2800);
      };

      try {
        const response = await fetch('/api/resolve', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            url: currentVideoUrl,
            format_id: formatId,
            title: currentVideoTitle
          })
        });

        const data = await safeParseJson(response);
        if (!response.ok || !data.success || !data.data || !data.data.proxy_url) {
          const err = data.error || { code: 'RESOLVE_FAILED', message: 'Could not prepare download stream.' };
          showError(err.code, err.message);
          finish('error');
          return;
        }

        const filename = data.data.filename || 'download.mp4';
        const sep = data.data.proxy_url.includes('?') ? '&' : '?';
        const targetUrl = data.data.proxy_url + sep + 'token=' + encodeURIComponent(token);

        if (statusDetail && dlStatusId === statusOwnerSeq) {
          statusDetail.textContent = 'Streaming ' + filename + ' directly to your browser…';
        }

        // Catch same-origin JSON errors returned by /api/proxy (even if delayed)
        dlIframe.onload = () => {
          try {
            const docText = (dlIframe.contentDocument && dlIframe.contentDocument.body && dlIframe.contentDocument.body.textContent || '').trim();
            if (docText) {
              let parsed = null;
              try { parsed = JSON.parse(docText); } catch (_) {}
              if (parsed && parsed.error) {
                showError(parsed.error.code || 'DOWNLOAD_ERROR', parsed.error.message || 'Download stream failed.');
              } else {
                showError('DOWNLOAD_ERROR', 'Upstream stream returned an unexpected error. Please try again.');
              }
              if (!settled) finish('error');
            }
          } catch (_) {}
        };

        dlIframe.src = targetUrl;

        pollTimer = window.setInterval(() => {
          if (document.cookie.includes(cookieKey)) {
            dlIframe.onload = null;
            finish('confirmed', 'Browser received stream headers for ' + filename + '.');
          }
        }, 120);

        // 45s timeout covers backend mux permit wait + FFmpeg initial handshake + 1 retry
        timeoutTimer = window.setTimeout(() => {
          finish('timeout', 'Download requested for ' + filename + ' — check your browser downloads bar.');
        }, 45000);
      } catch (err) {
        showError('NETWORK_ERROR', 'Download request failed: ' + (err.message || 'Network error'));
        finish('error');
      }
    }

    if (resultPanel) {
      resultPanel.addEventListener('click', (e) => {
        const btn = e.target.closest('.js-dl-trigger');
        if (btn) triggerDownload(btn);
      });
    }

    syncInputControls();
  }

  /* ------------------------------------------------------------------------
     5. Contact Form Honest Mailto Handoff (Guarded on #contact-form)
     ------------------------------------------------------------------------ */
  function initContactForm() {
    const contactForm = document.getElementById('contact-form');
    if (!contactForm) return;
    const statusBox = document.getElementById('contact-status');
    contactForm.addEventListener('submit', (e) => {
      e.preventDefault();
      const name = (document.getElementById('contact-name') || {}).value || '';
      const email = (document.getElementById('contact-email') || {}).value || '';
      const topic = (document.getElementById('contact-topic') || {}).value || 'Support';
      const body = (document.getElementById('contact-message') || {}).value || '';
      const subject = encodeURIComponent('[PipeTube] ' + topic + ' — ' + name);
      const mailBody = encodeURIComponent('From: ' + name + ' <' + email + '>\n\n' + body);
      window.location.href = 'mailto:support@pipetube.my.id?subject=' + subject + '&body=' + mailBody;
      if (statusBox) {
        statusBox.hidden = false;
        statusBox.textContent = 'Opening your email client to send this message to support@pipetube.my.id…';
      }
    });
  }

  function boot() {
    initThemeToggle();
    initNavigation();
    initConverter();
    initContactForm();
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', boot);
  } else {
    boot();
  }
})();
