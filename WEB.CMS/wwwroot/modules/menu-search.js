(function () {
    'use strict';

    var items = [];
    var activeIndex = 0;
    var overlay = null;
    var inputEl = null;
    var listEl = null;

    function loadItems() {
        var el = document.getElementById('hdr_menu_search_data');
        if (!el) return [];
        try {
            return JSON.parse(el.textContent || '[]') || [];
        } catch (e) {
            return [];
        }
    }

    function ensureDom() {
        if (overlay) return;
        var wrap = document.createElement('div');
        wrap.innerHTML = `
<div class="hdr-search-overlay" id="hdr_search_overlay" hidden>
  <div class="hdr-search-modal" role="dialog" aria-modal="true" aria-label="Tìm chức năng">
    <div class="hdr-search-modal__input-wrap">
      <svg class="hdr-search-modal__icon" width="18" height="18" viewBox="0 0 24 24" fill="none" aria-hidden="true">
        <circle cx="11" cy="11" r="7" stroke="currentColor" stroke-width="2"/>
        <path d="M20 20l-3.5-3.5" stroke="currentColor" stroke-width="2" stroke-linecap="round"/>
      </svg>
      <input type="text" id="hdr_search_input" class="hdr-search-modal__input"
             placeholder="Tìm kiếm nhanh các chức năng"
             autocomplete="off" spellcheck="false" />
    </div>
    <div class="hdr-search-modal__section-label">Chức năng</div>
    <div class="hdr-search-modal__list" id="hdr_search_list" role="listbox"></div>
    <div class="hdr-search-modal__footer">
      <span><kbd>↑</kbd><kbd>↓</kbd> chọn</span>
      <span><kbd>Enter</kbd> mở</span>
      <span><kbd>Esc</kbd> đóng</span>
    </div>
  </div>
</div>`;
        document.body.appendChild(wrap.firstElementChild);
        overlay = document.getElementById('hdr_search_overlay');
        inputEl = document.getElementById('hdr_search_input');
        listEl = document.getElementById('hdr_search_list');

        overlay.addEventListener('click', function (e) {
            if (e.target === overlay) close();
        });
        inputEl.addEventListener('input', function () {
            render(inputEl.value);
        });
        listEl.addEventListener('click', function (e) {
            var btn = e.target.closest('.hdr-search-item');
            if (!btn) return;
            var href = btn.getAttribute('data-href');
            if (href) window.location.href = href;
        });
        listEl.addEventListener('mouseover', function (e) {
            var btn = e.target.closest('.hdr-search-item');
            if (!btn) return;
            var rows = listEl.querySelectorAll('.hdr-search-item');
            activeIndex = Array.prototype.indexOf.call(rows, btn);
            highlight();
        });
    }

    function normalize(s) {
        return String(s || '')
            .toLowerCase()
            .normalize('NFD')
            .replace(/[\u0300-\u036f]/g, '')
            .replace(/đ/g, 'd');
    }

    function filter(q) {
        var nq = normalize(q).trim();
        if (!nq) return items.slice(0, 40);
        return items.filter(function (it) {
            var hay = normalize(it.name + ' ' + (it.keywords || '') + ' ' + (it.group || '') + ' ' + (it.link || ''));
            return hay.indexOf(nq) >= 0;
        }).slice(0, 40);
    }

    function iconHtml(it) {
        if (it.icon) {
            return '<img class="hdr-search-item__img" src="' + it.icon + '" alt="" />';
        }
        return '<span class="hdr-search-item__glyph" aria-hidden="true"><svg width="18" height="18" viewBox="0 0 24 24" fill="none"><rect x="3" y="4" width="18" height="16" rx="2" stroke="currentColor" stroke-width="1.8"/><path d="M7 9h10M7 13h6" stroke="currentColor" stroke-width="1.8" stroke-linecap="round"/></svg></span>';
    }

    function escapeHtml(s) {
        return String(s || '')
            .replace(/&/g, '&amp;')
            .replace(/</g, '&lt;')
            .replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;');
    }

    function render(q) {
        var rows = filter(q);
        if (!rows.length) {
            listEl.innerHTML = '<div class="hdr-search-empty">Không tìm thấy chức năng phù hợp</div>';
            activeIndex = 0;
            return;
        }
        listEl.innerHTML = rows.map(function (it, i) {
            return '<button type="button" class="hdr-search-item' + (i === 0 ? ' is-active' : '') + '" role="option" data-href="' +
                String(it.link).replace(/"/g, '&quot;') + '">' +
                iconHtml(it) +
                '<span class="hdr-search-item__name">' + escapeHtml(it.name) + '</span>' +
                '<span class="hdr-search-item__group">' + escapeHtml(it.group || '') + '</span>' +
                '</button>';
        }).join('');
        activeIndex = 0;
    }

    function highlight() {
        var rows = listEl.querySelectorAll('.hdr-search-item');
        if (!rows.length) return;
        if (activeIndex < 0) activeIndex = rows.length - 1;
        if (activeIndex >= rows.length) activeIndex = 0;
        Array.prototype.forEach.call(rows, function (el, i) {
            el.classList.toggle('is-active', i === activeIndex);
        });
        if (rows[activeIndex] && rows[activeIndex].scrollIntoView) {
            rows[activeIndex].scrollIntoView({ block: 'nearest' });
        }
    }

    function isOpen() {
        return !!(overlay && !overlay.hasAttribute('hidden'));
    }

    function open() {
        ensureDom();
        items = loadItems();
        overlay.removeAttribute('hidden');
        document.body.classList.add('hdr-search-open');
        inputEl.value = '';
        render('');
        setTimeout(function () {
            inputEl.focus();
            inputEl.select();
        }, 0);
    }

    function close() {
        if (!overlay) return;
        overlay.setAttribute('hidden', '');
        document.body.classList.remove('hdr-search-open');
    }

    function goActive() {
        var rows = listEl ? listEl.querySelectorAll('.hdr-search-item') : [];
        var cur = rows[activeIndex];
        if (!cur) return;
        var href = cur.getAttribute('data-href');
        if (href) window.location.href = href;
    }

    document.addEventListener('click', function (e) {
        var btn = e.target.closest('#hdr_search_trigger');
        if (!btn) return;
        e.preventDefault();
        open();
    });

    // Chỉ điều khiển khi popup đang mở (không gắn phím tắt global — tránh trùng Chrome Ctrl+T/F/K)
    window.addEventListener('keydown', function (e) {
        if (!isOpen()) return;
        var key = e.key || '';

        if (key === 'Escape') {
            e.preventDefault();
            close();
            return;
        }
        if (key === 'ArrowDown') {
            e.preventDefault();
            activeIndex++;
            highlight();
            return;
        }
        if (key === 'ArrowUp') {
            e.preventDefault();
            activeIndex--;
            highlight();
            return;
        }
        if (key === 'Enter') {
            e.preventDefault();
            goActive();
        }
    });
})();
