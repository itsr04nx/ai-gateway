// @ts-nocheck
/**
 * AI Gateway dashboard behaviour, moved verbatim from app/static/index.html
 * inline script during the Wave 3 React+Vite+TS refactor. DOM ids/classes,
 * API calls and auth are unchanged; inline handlers resolve via the window
 * assignments inserted before the initial refreshAll() call. The only other
 * change is this init wrapper. New code should land as typed modules and
 * shrink this file.
 */
export function initGateway(): void {
    
    if (!window.RunUI) window.RunUI = {};
    if (!RunUI.paginate) {
      RunUI.paginate = (items, page, pageSize) => {
        const total = items.length, totalPages = Math.max(1, Math.ceil(total / pageSize));
        const current = Math.min(Math.max(1, page || 1), totalPages), start = (current - 1) * pageSize;
        return { items: items.slice(start, start + pageSize), page: current, pageSize, total, totalPages, startIndex: total ? start + 1 : 0, endIndex: Math.min(start + pageSize, total) };
      };
    }
    if (!RunUI.renderPagination) {
      RunUI.renderPagination = (sel, meta, onChange) => {
        const el = typeof sel === "string" ? document.querySelector(sel) : sel;
        if (!el) return;
        el.innerHTML = `<div>Showing ${meta.startIndex}-${meta.endIndex} of ${meta.total}</div><div class="rui-page-controls"></div>`;
        const c = el.querySelector(".rui-page-controls");
        const mk = (lbl, p, dis, act) => { const b = document.createElement("button"); b.className = "rui-page-btn" + (act ? " active" : ""); b.textContent = lbl; b.disabled = dis; b.onclick = () => onChange(p); return b; };
        c.appendChild(mk("Prev", meta.page - 1, meta.page <= 1, false));
        for (let i = Math.max(1, meta.page - 2); i <= Math.min(meta.totalPages, Math.max(1, meta.page - 2) + 4); i++) c.appendChild(mk(String(i), i, false, i === meta.page));
        c.appendChild(mk("Next", meta.page + 1, meta.page >= meta.totalPages, false));
      };
    }

    const esc = s => String(s ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
    const logoFallback = label => {
      const ch = (String(label || 'AI').replace(/[^a-zA-Z0-9]/g, '').slice(0, 2) || 'AI').toUpperCase();
      return 'data:image/svg+xml;utf8,' + encodeURIComponent(`<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64"><rect width="64" height="64" rx="14" fill="#2563eb"/><text x="32" y="40" text-anchor="middle" font-family="sans-serif" font-weight="700" font-size="24" fill="#fff">${ch}</text></svg>`);
    };
    function gwStateHtml(msg, retry) {
      return '<div class="gw-state" role="status"><span>' + esc(msg) + '</span>' + (retry ? '<button class="rui-btn rui-btn-primary rui-btn-sm" onclick="refreshAll()">Retry</button>' : '') + '</div>';
    }
    function setTableCards(tableEl, tableHtml, cardsHtml) {
      if (!tableEl) return;
      tableEl.innerHTML = tableHtml;
      tableEl.setAttribute('aria-busy', 'false');
      const parent = tableEl.parentElement;
      if (!parent) return;
      parent.classList.add('gw-table-wrap');
      let cards = parent.querySelector(':scope > .gw-table-cards');
      if (!cards) { cards = document.createElement('div'); cards.className = 'gw-table-cards'; cards.setAttribute('role', 'list'); parent.appendChild(cards); }
      cards.innerHTML = cardsHtml;
    }
    const logoUrl = (domain, provId) => `/api/favicon?domain=${encodeURIComponent(domain || '')}&provider=${encodeURIComponent(provId || '')}`;

    const SVG = {
      play: '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><polygon points="5 3 19 12 5 21 5 3"/></svg>',
      toggleOn: '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M18.36 6.64a9 9 0 1 1-12.73 0"/><line x1="12" y1="2" x2="12" y2="12"/></svg>',
      reset: '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><polyline points="1 4 1 10 7 10"/><path d="M3.51 15a9 9 0 1 0 2.13-9.36L1 10"/></svg>',
      copy: '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="9" y="9" width="13" height="13" rx="2" ry="2"/><path d="M5 15H4a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h9a2 2 0 0 1 2 2v1"/></svg>',
      info: '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="10"/><line x1="12" y1="16" x2="12" y2="12"/><line x1="12" y1="8" x2="12.01" y2="8"/></svg>',
    };

    const state = {
      ov: null,
      models: [],
      tiers: [],
      now: 0,
      logs: [], audit: null,
      keys: [],
      modelView: 'cards',
      tierFilter: 'all', provBilling: 'all',
      modelPage: 1,
      logPage: 1,
      keyPage: 1,
    };

    // ===== Mobile Sidebar Drawer =====
    function openSidebar() {
      const sidebar = document.getElementById('sidebar');
      const backdrop = document.getElementById('sidebarBackdrop');
      const toggle = document.getElementById('sidebarToggle');
      if (sidebar && backdrop) {
        sidebar.classList.add('open');
        backdrop.classList.add('open');
        if (toggle) {
          toggle.setAttribute('aria-expanded', 'true');
          toggle.setAttribute('aria-label', 'Close navigation menu');
        }
        document.body.style.overflow = 'hidden';
      }
    }
    function closeSidebar() {
      const sidebar = document.getElementById('sidebar');
      const backdrop = document.getElementById('sidebarBackdrop');
      const toggle = document.getElementById('sidebarToggle');
      if (sidebar && backdrop) {
        sidebar.classList.remove('open');
        backdrop.classList.remove('open');
        if (toggle) {
          toggle.setAttribute('aria-expanded', 'false');
          toggle.setAttribute('aria-label', 'Open navigation menu');
        }
        document.body.style.overflow = '';
      }
    }
    function toggleSidebar() {
      const sidebar = document.getElementById('sidebar');
      if (sidebar && sidebar.classList.contains('open')) {
        closeSidebar();
      } else {
        openSidebar();
      }
    }
    // Close sidebar when a nav item is clicked on mobile
    function setupSidebarNav() {
      document.querySelectorAll('#sidebar .rui-nav-item').forEach(item => {
        item.addEventListener('click', () => {
          if (window.innerWidth <= 960) closeSidebar();
        });
      });
    }

    function showTab(name, btn) {
      ['overview', 'adaptive', 'models', 'logs', 'keys'].forEach(t => {
        document.getElementById('tab-' + t).style.display = (t === name) ? '' : 'none';
      });
      document.querySelectorAll('.rui-sidebar button.rui-nav-item').forEach(b => b.classList.remove('active'));
      if (btn) btn.classList.add('active');
      if (name === 'models' && state.models.length) renderModels();
      if (name === 'logs' && state.logs.length) renderLogs();
      if (name === 'keys' && state.keys.length) renderKeys();
      if (name === 'adaptive') { loadAdaptive(); loadMlStatus(); }
    }

    function setModelView(v) {
      state.modelView = v;
      document.getElementById('view-cards-btn').classList.toggle('active', v === 'cards');
      document.getElementById('view-table-btn').classList.toggle('active', v === 'table');
      document.getElementById('models-cards-view').style.display = (v === 'cards') ? '' : 'none';
      document.getElementById('models-table-view').style.display = (v === 'table') ? '' : 'none';
      renderModels();
    }

    function setTierFilter(t) {
      state.tierFilter = t;
      state.modelPage = 1;
      renderTierPills();
      renderModels();
    }

    function renderTierPills() {
      const tiers = state.tiers.length ? state.tiers.map(t => t.id) : [...new Set(state.models.map(m => m.tier))];
      const pills = ['all', ...tiers];
      document.getElementById('tierPills').innerHTML = pills.map(t => `
        <button class="rui-filter-btn ${state.tierFilter === t ? 'active' : ''}" onclick="setTierFilter('${esc(t)}')">${t === 'all' ? 'All Tiers' : esc(t)}</button>
      `).join('');
    }

    function modelStateKey(m, now) {
      if (!m.enabled || !m.provider_enabled) return 'disabled';
      if (m.cooldown_until > now) return 'cooldown';
      if (m.last_status && m.last_status >= 200 && m.last_status < 300) return 'healthy';
      return 'untested';
    }

        function billingBadge(m) {
      if (m.is_free) return '<span class="rui-badge rui-badge-success">$0 Free</span>';
      const ci = Number(m.cost_input || 0), co = Number(m.cost_output || 0);
      if (ci > 0 || co > 0) return `<span class="rui-badge rui-badge-warning">$${ci}/$${co} /1M</span>`;
      return '<span class="rui-badge rui-badge-warning">Paid / Credits</span>';
    }
    function provBillingBadge(p) {
      if (p.billing_mode === 'paid' || !p.is_free) return '<span class="rui-badge rui-badge-warning">Paid</span>';
      if (p.billing_mode === 'mixed') return '<span class="rui-badge rui-badge-primary">Free + Paid</span>';
      return '<span class="rui-badge rui-badge-success">Free Tier</span>';
    }
    function setProvBilling(mode, btn) {
      state.provBilling = mode;
      btn.parentElement.querySelectorAll('.rui-filter-btn').forEach(b => b.classList.remove('active'));
      btn.classList.add('active');
      renderProvidersTable();
    }

    function statusBadge(m, now) {
      const st = modelStateKey(m, now);
      if (st === 'disabled') return '<span class="rui-badge rui-badge-neutral">Disabled</span>';
      if (st === 'cooldown') {
        const mins = Math.ceil((m.cooldown_until - now) / 60);
        return `<span class="rui-badge rui-badge-danger">Cooldown ${mins}m (HTTP ${m.last_status || 'err'})</span>`;
      }
      if (st === 'healthy') return `<span class="rui-badge rui-badge-success">Healthy · ${m.last_latency_ms || 0}ms</span>`;
      return '<span class="rui-badge rui-badge-warning">Untested</span>';
    }

    function openModelModal(id) {
      const m = state.models.find(x => x.id === id);
      if (!m) return;
      document.getElementById('mm-logo').src = logoUrl(m.provider_domain, m.provider_id);
      document.getElementById('mm-title').textContent = m.model_id;
      document.getElementById('mm-sub').textContent = `${m.provider_name} (${m.provider_id})`;
      document.getElementById('mm-badge-row').innerHTML = `
        <span class="rui-badge rui-badge-primary">${esc(m.tier)}</span>
        ${statusBadge(m, state.now)}
        <span class="rui-badge rui-badge-neutral">Priority ${m.priority}</span>
        ${billingBadge(m)}
      `;
      const checked = m.last_checked_at ? new Date(m.last_checked_at * 1000).toLocaleString() : 'Never';
      const cd = m.cooldown_until > state.now ? `${Math.ceil((m.cooldown_until - state.now) / 60)}m remaining` : 'None';
      document.getElementById('mm-kv').innerHTML = `
        <dt>Full Route ID</dt><dd><span class="gw-code">${esc(m.provider_id)}/${esc(m.model_id)}</span></dd>
        <dt>Upstream Base URL</dt><dd><span class="gw-code">${esc(m.base_url)}</span></dd>
        <dt>Priority</dt><dd><div style="display:flex;gap:8px;align-items:center"><input class="rui-input" id="mm-prio" type="number" value="${m.priority}" style="width:90px"> <button class="rui-btn rui-btn-secondary rui-btn-sm" onclick="savePriority(${m.id})">Update Priority</button></div></dd>
        <dt>24h Traffic</dt><dd>${m.req_24h || 0} requests · ${m.err_24h || 0} errors · ${(m.tokens_24h || 0).toLocaleString()} tokens</dd>
        <dt>Provider Limits</dt><dd>${m.provider_rpm || '-'} RPM / ${m.provider_daily || '-'} RPD (${esc(m.provider_notes || '')})</dd>
        <dt>Latency / Status</dt><dd>${m.last_latency_ms ? m.last_latency_ms + ' ms' : '-'} · HTTP ${m.last_status || '-'}</dd>
        <dt>Cooldown</dt><dd>${cd} (${m.consecutive_failures || 0} consecutive failures)</dd>
        <dt>Last Checked</dt><dd>${checked}</dd>
        <dt>Notes</dt><dd>${esc(m.notes || '-')}</dd>
        <dt>Last Error</dt><dd>${m.last_error ? `<span class="gw-code">${esc(m.last_error)}</span>` : '<span style="color:var(--rui-text-muted)">None</span>'}</dd>
      `;
      document.getElementById('mm-footer').innerHTML = `
        <button class="rui-btn rui-btn-danger" onclick="deleteRoute(${m.id})">Remove Route</button>
        <button class="rui-btn rui-btn-secondary" onclick="RunUI.copy('${esc(m.provider_id + '/' + m.model_id)}')">Copy ID</button>
        ${m.cooldown_until > state.now ? `<button class="rui-btn rui-btn-secondary" onclick="clearCd(${m.id}, true)">Clear Cooldown</button>` : ''}
        <button class="rui-btn ${m.enabled ? 'rui-btn-danger' : 'rui-btn-secondary'}" onclick="toggleModel(${m.id}, true)">${m.enabled ? 'Disable' : 'Enable'}</button>
        <button class="rui-btn rui-btn-primary" onclick="probeOne('${esc(m.provider_id)}','${esc(m.model_id)}', true)">Probe Now</button>
      `;
      RunUI.openModal('#modelModal');
    }

    function renderModels() {
      const q = (document.getElementById('modelSearch').value || '').trim().toLowerCase();
      const prov = document.getElementById('modelProvFilter').value;
      const bil = document.getElementById('modelBillingFilter').value;
      const st = document.getElementById('modelStatusFilter').value;
      const pageSize = Number(document.getElementById('modelPageSize').value || 12);

      const filtered = state.models.filter(m => {
        if (state.tierFilter !== 'all' && m.tier !== state.tierFilter) return false;
        if (prov !== 'all' && m.provider_id !== prov) return false;
        if (bil === 'free' && !m.is_free) return false;
        if (bil === 'paid' && m.is_free) return false;
        if (st !== 'all' && modelStateKey(m, state.now) !== st) return false;
        if (q && !(`${m.tier} ${m.provider_id} ${m.provider_name} ${m.model_id} ${m.notes}`).toLowerCase().includes(q)) return false;
        return true;
      });

      const meta = RunUI.paginate(filtered, state.modelPage, pageSize);
      state.modelPage = meta.page;

      document.getElementById('models-cards-view').innerHTML = meta.items.length
        ? meta.items.map(m => `
            <button type="button" class="gw-model-card" onclick="openModelModal(${m.id})">
              <div class="gw-card-icon"><img src="${logoUrl(m.provider_domain, m.provider_id)}" alt=""></div>
              <div class="gw-card-body">
                <h3 class="gw-card-title" title="${esc(m.model_id)}">${esc(m.model_id)}</h3>
                <div class="gw-card-sub">${esc(m.provider_name)} · Prio ${m.priority}</div>
                <div class="gw-card-meta">
                  <span class="rui-badge rui-badge-primary">${esc(m.tier)}</span>
                  ${billingBadge(m)}
                  ${statusBadge(m, state.now)}
                  <span class="rui-badge rui-badge-neutral">${m.req_24h || 0} req</span>
                </div>
              </div>
            </button>`).join('')
        : (state.models.length ? '<div style="padding:20px;color:var(--rui-text-muted)">No models match the active filters.</div>' : gwStateHtml('No models returned by the gateway yet.', true));

      const modelsTableHtml = '<thead><tr><th>Tier</th><th>Prio</th><th>Provider / Model</th><th>Status</th><th>24h Req</th><th>Last Error</th><th>Actions</th></tr></thead><tbody>' +
        (meta.items.length ? meta.items.map(m => `<tr style="cursor:pointer" onclick="if(!event.target.closest('button')) openModelModal(${m.id})">
          <td><span class="gw-code">${esc(m.tier)}</span></td>
          <td>${m.priority}</td>
          <td><div class="gw-prov-cell"><img class="gw-prov-logo" src="${logoUrl(m.provider_domain, m.provider_id)}" alt=""><div><b>${esc(m.model_id)}</b><br><span style="color:var(--rui-text-muted);font-size:0.74rem">${esc(m.provider_id)}</span></div></div></td>
          <td>${statusBadge(m, state.now)}</td>
          <td>${m.req_24h || 0} / ${m.err_24h || 0}</td>
          <td class="gw-truncate" title="${esc(m.last_error || '')}">${esc(m.last_error || '')}</td>
          <td>
            <div class="rui-icon-actions">
              <button class="rui-icon-btn" onclick="openModelModal(${m.id})" title="More Info" aria-label="More Info">${SVG.info}</button>
              <button class="rui-icon-btn rui-icon-btn-primary" onclick="probeOne('${esc(m.provider_id)}','${esc(m.model_id)}')" title="Probe Model Now" aria-label="Probe Model Now">${SVG.play}</button>
              <button class="rui-icon-btn ${m.enabled ? 'rui-icon-btn-danger' : 'rui-icon-btn-success'}" onclick="toggleModel(${m.id})" title="${m.enabled ? 'Disable Model' : 'Enable Model'}" aria-label="${m.enabled ? 'Disable Model' : 'Enable Model'}">${SVG.toggleOn}</button>
              ${m.cooldown_until > state.now ? `<button class="rui-icon-btn rui-icon-btn-success" onclick="clearCd(${m.id})" title="Clear Cooldown" aria-label="Clear Cooldown">${SVG.reset}</button>` : ''}
            </div>
          </td>
        </tr>`).join('') : '<tr><td colspan="7" style="color:var(--rui-text-muted)">No models match the active filters.</td></tr>') + '</tbody>';

      // Mobile card fallback for models table
      const modelsCardsHtml = meta.items.length ? meta.items.map(m => `
        <div class="gw-table-card" role="listitem">
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Tier</span>
            <span class="gw-table-card-value"><span class="rui-badge rui-badge-primary">${esc(m.tier)}</span></span>
          </div>
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Priority</span>
            <span class="gw-table-card-value">${m.priority}</span>
          </div>
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Provider / Model</span>
            <span class="gw-table-card-value"><strong>${esc(m.model_id)}</strong><br><span style="color:var(--rui-text-muted);font-size:0.74rem">${esc(m.provider_id)}</span></span>
          </div>
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Status</span>
            <span class="gw-table-card-value">${statusBadge(m, state.now)}</span>
          </div>
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">24h Req / Err</span>
            <span class="gw-table-card-value">${m.req_24h || 0} / ${m.err_24h || 0}</span>
          </div>
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Billing</span>
            <span class="gw-table-card-value">${billingBadge(m)}</span>
          </div>
          <div class="gw-table-card-actions">
            <button class="rui-icon-btn" onclick="openModelModal(${m.id})" title="More Info" aria-label="More Info">${SVG.info}</button>
            <button class="rui-icon-btn rui-icon-btn-primary" onclick="probeOne('${esc(m.provider_id)}','${esc(m.model_id)}')" title="Probe Model Now" aria-label="Probe Model Now">${SVG.play}</button>
            <button class="rui-icon-btn ${m.enabled ? 'rui-icon-btn-danger' : 'rui-icon-btn-success'}" onclick="toggleModel(${m.id})" title="${m.enabled ? 'Disable Model' : 'Enable Model'}" aria-label="${m.enabled ? 'Disable Model' : 'Enable Model'}">${SVG.toggleOn}</button>
            ${m.cooldown_until > state.now ? `<button class="rui-icon-btn rui-icon-btn-success" onclick="clearCd(${m.id})" title="Clear Cooldown" aria-label="Clear Cooldown">${SVG.reset}</button>` : ''}
          </div>
        </div>`).join('') : '<div style="padding:20px;color:var(--rui-text-muted)">No models match the active filters.</div>';

      document.getElementById('models-table-view').innerHTML =
        '<div class="rui-table-wrap gw-table-wrap"><table class="rui-table" id="tbl-models">' + modelsTableHtml + '</table><div class="gw-table-cards" role="list">' + modelsCardsHtml + '</div></div>';

      const cardsEl = document.getElementById('models-cards-view');
      if (cardsEl) cardsEl.setAttribute('aria-busy', 'false');
      RunUI.renderPagination('#models-pager', meta, p => { state.modelPage = p; renderModels(); });
    }

        function renderProvidersTable() {
      const ov = state.ov;
      if (!ov) {
        const msg = 'Providers unavailable \u2014 gateway data has not loaded yet.';
        setTableCards(document.getElementById('tbl-providers'), '<tbody><tr><td>' + gwStateHtml(msg, true) + '</td></tr></tbody>', gwStateHtml(msg, true));
        return;
      }
      const rows = (ov.by_provider || []).filter(p => {
        if (state.provBilling === 'free') return p.is_free === 1;
        if (state.provBilling === 'paid') return p.billing_mode === 'paid' || p.billing_mode === 'mixed' || !p.is_free;
        return true;
      });
      const tableHtml = '<thead><tr><th>Provider</th><th>Billing</th><th>Models / Ready</th><th>24h Req / Err</th><th>Toggle</th></tr></thead><tbody>' +
        (rows.length ? rows.map(p => `<tr style="${p.enabled ? '' : 'opacity:0.65'}">
          <td>
            <div class="gw-prov-cell">
              <img class="gw-prov-logo" src="${logoUrl(p.domain, p.id)}" alt="">
              <div><b>${esc(p.name)}</b> ${p.enabled ? '' : '<span class="rui-badge rui-badge-neutral">Off</span>'}<br><span style="color:var(--rui-text-muted);font-size:0.74rem">${esc(p.notes)}</span></div>
            </div>
          </td>
          <td>${provBillingBadge(p)}</td>
          <td><span class="rui-badge ${p.ready_routes > 0 ? 'rui-badge-success' : (p.enabled ? 'rui-badge-danger' : 'rui-badge-neutral')}">${p.model_count || 0} total · ${p.ready_routes} ready</span></td>
          <td style="white-space:nowrap">${p.req_24h} / <span style="color:${p.err_24h ? 'var(--rui-danger)' : 'var(--rui-text-muted)'}">${p.err_24h}</span></td>
          <td><div class="rui-icon-actions"><button class="rui-icon-btn ${p.enabled ? 'rui-icon-btn-danger' : 'rui-icon-btn-success'}" onclick="toggleProv('${esc(p.id)}')" title="${p.enabled ? 'Disable Provider' : 'Enable Provider'}" aria-label="${p.enabled ? 'Disable Provider' : 'Enable Provider'}">${SVG.toggleOn}</button></div></td>
        </tr>`).join('') : '<tr><td colspan="5" style="color:var(--rui-text-muted)">No providers match filter.</td></tr>') + '</tbody>';

      const cardsHtml = rows.length ? rows.map(p => `
        <div class="gw-table-card">
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Provider</span>
            <span class="gw-table-card-value"><strong>${esc(p.name)}</strong> ${p.enabled ? '' : '<span class="rui-badge rui-badge-neutral">Off</span>'}</span>
          </div>
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Billing</span>
            <span class="gw-table-card-value">${provBillingBadge(p)}</span>
          </div>
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Models / Ready</span>
            <span class="gw-table-card-value"><span class="rui-badge ${p.ready_routes > 0 ? 'rui-badge-success' : (p.enabled ? 'rui-badge-danger' : 'rui-badge-neutral')}">${p.model_count || 0} total · ${p.ready_routes} ready</span></span>
          </div>
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">24h Req / Err</span>
            <span class="gw-table-card-value">${p.req_24h} / <span style="color:${p.err_24h ? 'var(--rui-danger)' : 'var(--rui-text-muted)'}">${p.err_24h}</span></span>
          </div>
          <div class="gw-table-card-actions">
            <button class="rui-icon-btn ${p.enabled ? 'rui-icon-btn-danger' : 'rui-icon-btn-success'}" onclick="toggleProv('${esc(p.id)}')" title="${p.enabled ? 'Disable Provider' : 'Enable Provider'}" aria-label="${p.enabled ? 'Disable Provider' : 'Enable Provider'}">${SVG.toggleOn}</button>
          </div>
        </div>`).join('') : '<div style="padding:20px;color:var(--rui-text-muted)">No providers match filter.</div>';

      const wrap = document.getElementById('tbl-providers');
      wrap.parentElement.classList.add('gw-table-wrap');
      setTableCards(wrap, tableHtml, cardsHtml);
    }

    function renderAuditSummary() {
      const au = state.audit;
      if (!au) return;
      const tot = au.totals || {};
      const hoursLabel = au.hours > 0 ? `Last ${au.hours}h` : 'All time';
      document.getElementById('audit-summary-sub').textContent =
        `${hoursLabel} · ${tot.distinct_requests || 0} distinct requests (${tot.total_attempts || 0} upstream attempts) · ${tot.ok_count || 0} OK · ${tot.err_count || 0} Err · ${(tot.total_tokens || 0).toLocaleString()} tokens`;

      const rows = au.by_upstream_model || [];
      const sumReq = Math.max(1, rows.reduce((acc, r) => acc + (r.requests || 0), 0));

      const tableHtml = '<thead><tr><th>Upstream Model (Provider)</th><th>Requests</th><th>Share</th><th>OK / Err</th><th>Avg Latency</th><th>Tokens</th><th>Callers</th></tr></thead><tbody>' +
        (rows.length ? rows.map(r => {
          const pct = Math.round((r.requests || 0) * 1000 / sumReq) / 10;
          return `<tr>
            <td><div class="gw-prov-cell"><img class="gw-prov-logo" src="${logoUrl(r.provider_domain, r.provider_id)}" alt=""><div><b>${esc(r.upstream_model)}</b><br><span style="color:var(--rui-text-muted);font-size:0.74rem">${esc(r.provider_id)}</span></div></div></td>
            <td><b>${r.requests || 0}</b></td>
            <td style="min-width:110px"><div>${pct}%</div><div class="gw-meter"><span style="width:${Math.min(100, pct)}%"></span></div></td>
            <td><span class="rui-badge rui-badge-success">${r.ok_count || 0}</span> <span class="rui-badge ${r.err_count ? 'rui-badge-danger' : 'rui-badge-neutral'}">${r.err_count || 0}</span></td>
            <td>${r.avg_latency_ms || 0}ms</td>
            <td>${(r.total_tokens || 0).toLocaleString()}</td>
            <td class="gw-truncate" title="${esc(r.callers || '')}">${esc(r.callers || '-')}</td>
          </tr>`;
        }).join('') : '<tr><td colspan="7" style="color:var(--rui-text-muted)">No matching traffic in this window.</td></tr>') + '</tbody>';

      const cardsHtml = rows.length ? rows.map(r => {
        const pct = Math.round((r.requests || 0) * 1000 / sumReq) / 10;
        return `
        <div class="gw-table-card">
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Upstream Model</span>
            <span class="gw-table-card-value"><strong>${esc(r.upstream_model)}</strong><br><span style="color:var(--rui-text-muted);font-size:0.74rem">${esc(r.provider_id)}</span></span>
          </div>
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Requests / Share</span>
            <span class="gw-table-card-value"><b>${r.requests || 0}</b> (${pct}%)</span>
          </div>
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">OK / Err</span>
            <span class="gw-table-card-value"><span class="rui-badge rui-badge-success">${r.ok_count || 0}</span> <span class="rui-badge ${r.err_count ? 'rui-badge-danger' : 'rui-badge-neutral'}">${r.err_count || 0}</span></span>
          </div>
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Avg Latency</span>
            <span class="gw-table-card-value">${r.avg_latency_ms || 0}ms</span>
          </div>
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Tokens</span>
            <span class="gw-table-card-value">${(r.total_tokens || 0).toLocaleString()}</span>
          </div>
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Callers</span>
            <span class="gw-table-card-value">${esc(r.callers || '-')}</span>
          </div>
        </div>`;
      }).join('') : '<div style="padding:20px;color:var(--rui-text-muted)">No matching traffic in this window.</div>';

      const wrap = document.getElementById('tbl-audit-models');
      wrap.parentElement.classList.add('gw-table-wrap');
      setTableCards(wrap, tableHtml, cardsHtml);
    }

    function renderLogs() {
      const q = (document.getElementById('logSearch').value || '').trim().toLowerCase();
      const caller = document.getElementById('logCallerFilter').value;
      const st = document.getElementById('logStatusFilter').value;
      const pageSize = Number(document.getElementById('logPageSize').value || 15);
      const sourceLogs = (state.audit && state.audit.events) ? state.audit.events : state.logs;

      const filtered = sourceLogs.filter(l => {
        if (caller !== 'all' && (l.caller_name || '') !== caller) return false;
        if (st === 'ok' && (l.status_code < 200 || l.status_code >= 300)) return false;
        if (st === 'err' && l.status_code < 400) return false;
        if (st === 'fb' && !l.fallback_count) return false;
        if (q && !(`${l.request_id || ''} ${l.caller_name} ${l.client_ip || ''} ${l.requested_model} ${l.provider_id} ${l.upstream_model} ${l.error_detail || ''}`).toLowerCase().includes(q)) return false;
        return true;
      });

      const callerSel = document.getElementById('logCallerFilter');
      const curCaller = callerSel.value;
      const callers = [...new Set(sourceLogs.map(l => l.caller_name).filter(Boolean))].sort();
      callerSel.innerHTML = '<option value="all">All Callers</option>' + callers.map(c => `<option value="${esc(c)}">${esc(c)}</option>`).join('');
      if (callers.includes(curCaller)) callerSel.value = curCaller;

      const meta = RunUI.paginate(filtered, state.logPage, pageSize);
      state.logPage = meta.page;

      const tableHtml = '<thead><tr><th>Time</th><th>Req ID</th><th>Caller</th><th>Requested</th><th>Routed Upstream Model</th><th>Status</th><th>Latency</th><th>Tokens</th><th>Error</th></tr></thead><tbody>' +
        (meta.items.length ? meta.items.map(l => `<tr>
          <td style="white-space:nowrap">${new Date(l.ts * 1000).toLocaleTimeString()}</td>
          <td><span class="gw-code">${esc(l.request_id || ('#' + l.id))}</span></td>
          <td>${(() => { const ck = keyByCaller(l.caller_name, l.key_id); return `<div class="gw-entity-cell" style="gap:7px">${callerAvatarImg(ck ? ck.id : l.key_id, l.caller_name, 'gw-avatar-xs')}<div>${esc(l.caller_name)}${l.client_ip ? `<br><span style="color:var(--rui-text-muted);font-size:0.72rem">${esc(l.client_ip)}</span>` : ''}</div></div>`; })()}</td>
          <td><span class="gw-code">${esc(l.requested_model)}</span></td>
          <td><div class="gw-prov-cell"><img class="gw-prov-logo" style="width:18px;height:18px" src="${logoUrl(l.provider_domain, l.provider_id)}" alt=""><div><b>${esc(l.provider_id)}/${esc(l.upstream_model)}</b> ${l.fallback_count ? `<span class="rui-badge rui-badge-warning">+${l.fallback_count} fb</span>` : ''} ${l.is_stream ? '<span class="rui-badge rui-badge-primary">stream</span>' : ''}</div></div></td>
          <td><span class="rui-badge ${l.status_code < 300 ? 'rui-badge-success' : 'rui-badge-danger'}">${l.status_code}</span></td>
          <td>${l.latency_ms}ms</td>
          <td>${l.total_tokens || 0}</td>
          <td class="gw-truncate" title="${esc(l.error_detail || '')}">${esc(l.error_detail || '')}</td>
        </tr>`).join('') : '<tr><td colspan="9" style="color:var(--rui-text-muted)">No matching log entries.</td></tr>') + '</tbody>';

      const cardsHtml = meta.items.length ? meta.items.map(l => {
        const statusBadge = l.status_code < 300 ? 'rui-badge-success' : 'rui-badge-danger';
        const fbBadge = l.fallback_count ? `<span class="rui-badge rui-badge-warning">+${l.fallback_count} fb</span>` : '';
        const streamBadge = l.is_stream ? '<span class="rui-badge rui-badge-primary">stream</span>' : '';
        return `
        <div class="gw-table-card">
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Time</span>
            <span class="gw-table-card-value">${new Date(l.ts * 1000).toLocaleTimeString()}</span>
          </div>
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Req ID</span>
            <span class="gw-table-card-value"><span class="gw-code">${esc(l.request_id || ('#' + l.id))}</span></span>
          </div>
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Caller</span>
            <span class="gw-table-card-value">${(() => { const ck = keyByCaller(l.caller_name, l.key_id); return `<div class="gw-entity-cell" style="gap:7px">${callerAvatarImg(ck ? ck.id : l.key_id, l.caller_name, 'gw-avatar-xs')}<span>${esc(l.caller_name)}${l.client_ip ? `<br><span style="color:var(--rui-text-muted);font-size:0.72rem">${esc(l.client_ip)}</span>` : ''}</span></div>`; })()}</span>
          </div>
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Requested</span>
            <span class="gw-table-card-value"><span class="gw-code">${esc(l.requested_model)}</span></span>
          </div>
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Routed Model</span>
            <span class="gw-table-card-value"><strong>${esc(l.provider_id)}/${esc(l.upstream_model)}</strong> ${fbBadge} ${streamBadge}</span>
          </div>
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Status</span>
            <span class="gw-table-card-value"><span class="rui-badge ${statusBadge}">${l.status_code}</span></span>
          </div>
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Latency</span>
            <span class="gw-table-card-value">${l.latency_ms}ms</span>
          </div>
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Tokens</span>
            <span class="gw-table-card-value">${l.total_tokens || 0}</span>
          </div>
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Error</span>
            <span class="gw-table-card-value">${esc(l.error_detail || '') || '<span style="color:var(--rui-text-muted)">None</span>'}</span>
          </div>
        </div>`;
      }).join('') : '<div style="padding:20px;color:var(--rui-text-muted)">No matching log entries.</div>';

      const wrap = document.getElementById('tbl-logs');
      wrap.parentElement.classList.add('gw-table-wrap');
      setTableCards(wrap, tableHtml, cardsHtml);

      RunUI.renderPagination('#logs-pager', meta, p => { state.logPage = p; renderLogs(); });
    }

    async function refreshAudit() {
      const hours = document.getElementById('auditHours')?.value ?? '24';
      const inc = document.getElementById('auditIncludeProbes')?.checked ? 1 : 0;
      const csvBtn = document.getElementById('audit-csv-btn');
      if (csvBtn) csvBtn.href = `/api/audit?hours=${hours}&include_probes=${inc}&format=csv`;
      const au = await fetch(`/api/audit?hours=${hours}&include_probes=${inc}&limit=500`).then(r => r.json());
      state.audit = au;
      state.logPage = 1;
      renderAuditSummary();
      renderLogs();
    }

    function keyByCaller(callerName, keyId) {
      if (keyId) {
        const byId = (state.keys || []).find(k => k.id === keyId);
        if (byId) return byId;
      }
      if (!callerName) return null;
      const q = String(callerName).toLowerCase();
      return (state.keys || []).find(k =>
        String(k.owner || '').toLowerCase() === q ||
        String(k.name || '').toLowerCase() === q ||
        String(k.id || '').toLowerCase() === q
      ) || null;
    }
    function callerAvatarImg(keyId, label, sizeClass) {
      const cls = sizeClass ? `gw-avatar ${sizeClass}` : 'gw-avatar';
      const kid = keyId || encodeURIComponent(label || 'ai');
      return `<img class="${cls}" src="/api/avatar/${encodeURIComponent(kid)}" alt="${esc(label || '')}" loading="lazy">`;
    }

    function renderKeys() {
      const q = (document.getElementById('keySearch').value || '').trim().toLowerCase();
      const filtered = state.keys.filter(k => !q || (`${k.name} ${k.owner} ${k.role}`).toLowerCase().includes(q));
      const meta = RunUI.paginate(filtered, state.keyPage, 10);
      state.keyPage = meta.page;

      const tableHtml = '<thead><tr><th>Name</th><th>Owner</th><th>Role</th><th>Token</th><th>RPM</th><th>Status</th><th>Actions</th></tr></thead><tbody>' +
        meta.items.map(k => `<tr>
          <td><div class="gw-entity-cell">${callerAvatarImg(k.id, k.owner || k.name)}<b>${esc(k.name)}</b></div></td>
          <td>${esc(k.owner)}</td>
          <td><span class="rui-badge rui-badge-primary">${esc(k.role)}</span></td>
          <td><span class="gw-code">${esc(k.token.slice(0, 14))}...</span></td>
          <td>${k.rpm_limit}</td>
          <td><span class="rui-badge ${k.enabled ? 'rui-badge-success' : 'rui-badge-danger'}">${k.enabled ? 'Active' : 'Revoked'}</span></td>
          <td>
            <div class="rui-icon-actions">
              <button class="rui-icon-btn rui-icon-btn-primary" onclick="RunUI.copy('${esc(k.token)}')" title="Copy Virtual Key" aria-label="Copy Virtual Key">${SVG.copy}</button>
              <button class="rui-icon-btn ${k.enabled ? 'rui-icon-btn-danger' : 'rui-icon-btn-success'}" onclick="toggleKey('${esc(k.id)}')" title="${k.enabled ? 'Revoke Key' : 'Enable Key'}" aria-label="${k.enabled ? 'Revoke Key' : 'Enable Key'}">${SVG.toggleOn}</button>
            </div>
          </td>
        </tr>`).join('') + '</tbody>';

      const cardsHtml = meta.items.length ? meta.items.map(k => `
        <div class="gw-table-card">
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Name</span>
            <span class="gw-table-card-value"><div class="gw-entity-cell">${callerAvatarImg(k.id, k.owner || k.name, 'gw-avatar-sm')}<strong>${esc(k.name)}</strong></div></span>
          </div>
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Owner</span>
            <span class="gw-table-card-value">${esc(k.owner)}</span>
          </div>
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Role</span>
            <span class="gw-table-card-value"><span class="rui-badge rui-badge-primary">${esc(k.role)}</span></span>
          </div>
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Token</span>
            <span class="gw-table-card-value"><span class="gw-code">${esc(k.token.slice(0, 14))}...</span> <button class="rui-icon-btn rui-icon-btn-primary" onclick="RunUI.copy('${esc(k.token)}')" title="Copy Virtual Key" aria-label="Copy Virtual Key">${SVG.copy}</button></span>
          </div>
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">RPM Limit</span>
            <span class="gw-table-card-value">${k.rpm_limit}</span>
          </div>
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Status</span>
            <span class="gw-table-card-value"><span class="rui-badge ${k.enabled ? 'rui-badge-success' : 'rui-badge-danger'}">${k.enabled ? 'Active' : 'Revoked'}</span></span>
          </div>
          <div class="gw-table-card-actions">
            <button class="rui-icon-btn ${k.enabled ? 'rui-icon-btn-danger' : 'rui-icon-btn-success'}" onclick="toggleKey('${esc(k.id)}')" title="${k.enabled ? 'Revoke Key' : 'Enable Key'}" aria-label="${k.enabled ? 'Revoke Key' : 'Enable Key'}">${SVG.toggleOn}</button>
          </div>
        </div>`).join('') : '<div style="padding:20px;color:var(--rui-text-muted)">No keys found.</div>';

      const wrap = document.getElementById('tbl-keys');
      wrap.parentElement.classList.add('gw-table-wrap');
      setTableCards(wrap, tableHtml, cardsHtml);

      RunUI.renderPagination('#keys-pager', meta, p => { state.keyPage = p; renderKeys(); });
    }

    let _refreshInFlight = false;
    async function fetchJsonSafe(url) {
      const r = await fetch(url, { credentials: 'same-origin' });
      if (!r.ok) throw new Error(`${url} -> HTTP ${r.status}`);
      const ct = (r.headers.get('content-type') || '').toLowerCase();
      if (!ct.includes('application/json')) throw new Error(`${url} -> non-JSON response (session expired?)`);
      return r.json();
    }
    async function refreshAll() {
      if (_refreshInFlight) return;
      _refreshInFlight = true;
      const dot = document.getElementById('hdr-dot');
      if (!state.ov) { const p = document.getElementById('tbl-providers'); if (p && !p.querySelector('thead')) { p.setAttribute('aria-busy', 'true'); p.innerHTML = '<tbody><tr class="gw-skel-row"><td><div class="rui-skel" style="min-height:64px" role="status" aria-label="Loading providers"></div></td></tr></tbody>'; } }
      if (!state.models.length) { const mc = document.getElementById('models-cards-view'); if (mc && !mc.querySelector('.gw-model-card')) { mc.setAttribute('aria-busy', 'true'); mc.innerHTML = '<div class="rui-skel rui-skel-card" role="status" aria-label="Loading models"></div>'.repeat(6); } }
      try {
      const [ov, md, lg, ky] = await Promise.all([
        fetchJsonSafe('/api/overview'),
        fetchJsonSafe('/api/models'),
        fetchJsonSafe('/api/logs?limit=300'),
        fetchJsonSafe('/api/keys'),
      ]);
      state.ov = ov;
      state.models = md.models;
      state.tiers = md.tiers || ov.tiers || [];
      state.now = md.now;
      state.logs = lg.logs;
      state.keys = ky.keys;

      const provSel = document.getElementById('modelProvFilter');
      const curProv = provSel.value;
      provSel.innerHTML = '<option value="all">All Providers</option>' +
        ov.by_provider.map(p => `<option value="${esc(p.id)}">${esc(p.name)}</option>`).join('');
      if ([...provSel.options].some(o => o.value === curProv)) provSel.value = curProv;

      const arProv = document.getElementById('ar-prov');
      arProv.innerHTML = ov.by_provider.map(p => `<option value="${esc(p.id)}">${esc(p.name)} (${esc(p.id)})</option>`).join('');

      const callerSel = document.getElementById('logCallerFilter');
      const curCaller = callerSel.value;
      const callers = [...new Set(lg.logs.map(l => l.caller_name).filter(Boolean))].sort();
      callerSel.innerHTML = '<option value="all">All Callers</option>' + callers.map(c => `<option value="${esc(c)}">${esc(c)}</option>`).join('');
      if (callers.includes(curCaller)) callerSel.value = curCaller;

      const s = ov.stats_24h || {};
      const rate = s.total ? Math.round((s.ok || 0) * 100 / s.total) : 100;
      const u = ov.user || 'rohan';
      const hu = document.getElementById('hdr-user');
      if (hu && (!hu.textContent || hu.textContent === 'rohan')) hu.textContent = u;
      const ha = document.getElementById('hdr-avatar');
      if (ha && ha.tagName !== 'IMG') ha.textContent = u.charAt(0).toUpperCase();
      const hs = document.getElementById('hdr-status');
      if (hs) hs.textContent = ov.synced_at ? 'Console Synced · micro-1' : 'Awaiting Auth Sync';
      const ps = ov.probe_stats || {};
      const psEl = document.getElementById('probe-summary');
      if (psEl) psEl.textContent = `Probes 24h: ${ps.ok || 0} OK / ${ps.errors || 0} Err`;

      document.getElementById('kpis').innerHTML = [
        ['Requests (24h)', s.total || 0, 'Traffic + Probes'],
        ['Success Rate', rate + '%', (s.ok || 0) + ' HTTP 200'],
        ['Failover Rescues', s.saved_by_fallback || 0, 'Auto-switched'],
        ['Avg Latency', (s.avg_latency_ms || 0) + ' ms', 'Upstream TTFT'],
        ['Tokens (24h)', (s.total_tokens || 0).toLocaleString(), '$0 Free Tier'],
        ['Errors (24h)', s.err || 0, 'Cooldown guarded'],
      ].map(([k, v, m]) => `
        <div class="rui-kpi-card">
          <div class="rui-kpi-label">${k}</div>
          <div class="rui-kpi-value">${v}</div>
          <div class="rui-kpi-meta">${m}</div>
        </div>`).join('');

      renderProvidersTable();

      const maxReq = Math.max(1, ...ov.by_caller.map(c => c.requests));
      const callersTableHtml = '<thead><tr><th>Paperclip Agent / User</th><th>Role</th><th>Req (OK / Err)</th><th>Tokens</th></tr></thead><tbody>' +
        ov.by_caller.map(c => { const ck = keyByCaller(c.caller, c.key_id || c.id); return `<tr>
          <td>
            <div class="gw-entity-cell">${callerAvatarImg(ck ? ck.id : (c.key_id || c.id), c.caller, 'gw-avatar-sm')}<div style="flex:1;min-width:0"><b>${esc(c.caller)}</b>
            <div class="rui-progress" style="margin-top:6px"><div class="rui-progress-bar" style="width:${c.requests ? Math.max(6, Math.round(c.requests * 100 / maxReq)) : 0}%"></div></div></div></div>
          </td>
          <td><span class="rui-badge rui-badge-primary">${esc(c.role)}</span></td>
          <td style="white-space:nowrap">${c.requests} (${c.ok || 0} / ${c.errors || 0})</td>
          <td>${(c.tokens || 0).toLocaleString()}</td>
        </tr>`; }).join('') + '</tbody>';

      const callersCardsHtml = ov.by_caller.length ? ov.by_caller.map(c => { const ck = keyByCaller(c.caller, c.key_id || c.id); return `
        <div class="gw-table-card">
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Agent / User</span>
            <span class="gw-table-card-value"><div class="gw-entity-cell">${callerAvatarImg(ck ? ck.id : (c.key_id || c.id), c.caller, 'gw-avatar-xs')}<strong>${esc(c.caller)}</strong> <span class="rui-badge rui-badge-primary">${esc(c.role)}</span></div></span>
          </div>
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Requests</span>
            <span class="gw-table-card-value">${c.requests} (${c.ok || 0} / ${c.errors || 0} Err)</span>
          </div>
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Utilization</span>
            <span class="gw-table-card-value"><div class="rui-progress" style="width:100%"><div class="rui-progress-bar" style="width:${c.requests ? Math.max(6, Math.round(c.requests * 100 / maxReq)) : 0}%"></div></div></span>
          </div>
          <div class="gw-table-card-row">
            <span class="gw-table-card-label">Tokens</span>
            <span class="gw-table-card-value">${(c.tokens || 0).toLocaleString()}</span>
          </div>
        </div>`; }).join('') : '<div style="padding:20px;color:var(--rui-text-muted)">No caller data.</div>';

      const callersWrap = document.getElementById('tbl-callers');
      callersWrap.parentElement.classList.add('gw-table-wrap');
      setTableCards(callersWrap, callersTableHtml, callersCardsHtml);

      const tierMap = {};
      state.tiers.forEach(t => { tierMap[t.id] = { name: t.label }; });
      document.getElementById('tier-list-summary').innerHTML =
        `Firm-Wide URL: <span class="gw-code">${location.origin}/v1</span> &nbsp;·&nbsp; Internal Mesh: <span class="gw-code">http://100.100.224.19:4000/v1</span> &nbsp;·&nbsp; Active Tiers: ` +
        state.tiers.map(t => `<span class="gw-code">${esc(t.id)}</span>`).join(' ');
      document.getElementById('dynamic-snippet').textContent = JSON.stringify({
        providers: {
          "firm-gateway": {
            name: "Firm AI Gateway",
            package: "aisdk:@ai-sdk/openai-compatible",
            settings: { baseURL: "http://100.100.224.19:4000/v1", apiKey: "{env:FIRM_AI_KEY}" },
            models: tierMap,
          }
        }
      }, null, 2);

      renderTierPills();
      renderModels();
      renderAuditSummary();
      renderLogs();
      renderKeys();
      const kpisEl = document.getElementById('kpis');
      if (kpisEl) kpisEl.setAttribute('aria-busy', 'false');
      if (dot) { dot.className = 'rui-dot rui-dot-success'; }
      } catch (err) {
        console.error('AI Gateway refresh failed:', err);
        const stEl = document.getElementById('hdr-status');
        if (stEl) stEl.textContent = 'Sync error · retrying';
        if (dot) { dot.className = 'rui-dot rui-dot-danger'; }
        const kpisEl = document.getElementById('kpis');
        if (kpisEl && kpisEl.getAttribute('aria-busy') === 'true') {
          kpisEl.setAttribute('aria-busy', 'false');
          kpisEl.innerHTML = `<div class="rui-card" style="grid-column:1/-1;padding:16px;display:flex;align-items:center;justify-content:space-between;gap:12px"><span>Failed to load gateway data: ${esc(err.message || err)}</span><button class="rui-btn rui-btn-primary rui-btn-sm" onclick="refreshAll()">Retry</button></div>`;
        }
        if (!state.ov) {
          const pMsg = 'Failed to load providers: ' + (err.message || err);
          setTableCards(document.getElementById('tbl-providers'), '<tbody><tr><td>' + gwStateHtml(pMsg, true) + '</td></tr></tbody>', gwStateHtml(pMsg, true));
          const cMsg = 'Failed to load agents: ' + (err.message || err);
          setTableCards(document.getElementById('tbl-callers'), '<tbody><tr><td>' + gwStateHtml(cMsg, true) + '</td></tr></tbody>', gwStateHtml(cMsg, true));
        }
        if (!state.models.length) {
          const mc = document.getElementById('models-cards-view');
          if (mc) { mc.setAttribute('aria-busy', 'false'); mc.innerHTML = gwStateHtml('Failed to load models: ' + (err.message || err), true); }
        }
      } finally {
        _refreshInFlight = false;
      }
    }

    ['modelSearch', 'modelProvFilter', 'modelStatusFilter', 'modelPageSize'].forEach(id => {
      document.getElementById(id).addEventListener('input', () => { state.modelPage = 1; renderModels(); });
      document.getElementById(id).addEventListener('change', () => { state.modelPage = 1; renderModels(); });
    });
    ['logSearch', 'logCallerFilter', 'logStatusFilter', 'logPageSize'].forEach(id => {
      document.getElementById(id).addEventListener('input', () => { state.logPage = 1; renderLogs(); });
      document.getElementById(id).addEventListener('change', () => { state.logPage = 1; renderLogs(); });
    });
    document.getElementById('keySearch').addEventListener('input', () => { state.keyPage = 1; renderKeys(); });

    // Sidebar toggle button
    document.getElementById('sidebarToggle')?.addEventListener('click', toggleSidebar);
    setupSidebarNav();

    // Close sidebar on window resize to desktop
    window.addEventListener('resize', () => {
      if (window.innerWidth > 960) closeSidebar();
    });

    async function probeOne(p, m, fromModal) {
      RunUI.toast(`Probing ${p}/${m}...`);
      const res = await fetch('/api/probe', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ provider_id: p, model_id: m }) }).then(r => r.json());
      await refreshAll();
      if (fromModal) {
        const hit = state.models.find(x => x.provider_id === p && x.model_id === m);
        if (hit) openModelModal(hit.id);
      }
      const r0 = (res.results || [])[0] || {};
      RunUI.toast(`${p}/${m}: HTTP ${r0.status || '?'}`);
    }
    async function probeAll() {
      RunUI.toast('Probing all enabled free models...');
      await fetch('/api/probe', { method: 'POST', body: '{}' });
      RunUI.toast('Probe complete');
  
    refreshAll();
    }
    async function toggleModel(id, fromModal) {
      await fetch(`/api/models/${id}/toggle`, { method: 'POST' });
      await refreshAll();
      if (fromModal) openModelModal(id);
    }
    async function clearCd(id, fromModal) {
      await fetch(`/api/models/${id}/clear-cooldown`, { method: 'POST' });
      RunUI.toast('Cooldown cleared');
      await refreshAll();
      if (fromModal) openModelModal(id);
    }
    async function savePriority(id) {
      const p = Number(document.getElementById('mm-prio').value || 50);
      await fetch(`/api/models/${id}/priority`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ priority: p }) });
      RunUI.toast('Priority updated');
      await refreshAll();
      openModelModal(id);
    }
    async function deleteRoute(id) {
      await fetch(`/api/models/${id}`, { method: 'DELETE' });
      RunUI.closeModal('#modelModal');
      RunUI.toast('Route removed');
      refreshAll();
    }
    async function addRoute() {
      const provider_id = document.getElementById('ar-prov').value;
      const model_id = document.getElementById('ar-model').value.trim();
      const tier = document.getElementById('ar-tier').value.trim();
      const priority = Number(document.getElementById('ar-prio').value || 50);
      const notes = document.getElementById('ar-notes').value.trim();
      if (!model_id || !tier) return RunUI.toast('Model ID and tier are required');
      await fetch('/api/models', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ provider_id, model_id, tier, priority, notes }) });
      RunUI.closeModal('#addRouteModal');
      RunUI.toast('Route saved');
      refreshAll();
    }
    async function toggleProv(id) { await fetch(`/api/providers/${id}/toggle`, { method: 'POST' }); refreshAll(); }
    async function toggleKey(id) { await fetch(`/api/keys/${id}/toggle`, { method: 'POST' }); refreshAll(); }
    async function createKey() {
      const name = document.getElementById('nk-name').value.trim();
      const owner = document.getElementById('nk-owner').value.trim();
      const role = document.getElementById('nk-role').value;
      const rpm = document.getElementById('nk-rpm').value;
      if (!name || !owner) return RunUI.toast('Name and owner are required');
      await fetch('/api/keys', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ name, owner, role, rpm_limit: Number(rpm) }) });
      document.getElementById('nk-name').value = '';
      document.getElementById('nk-owner').value = '';
      RunUI.toast('Virtual API key created');
      refreshAll();
    }

    let _adpData = null;
    function fmtDur(s) {
      s = Math.max(0, Math.round(s || 0));
      if (!s) return '—';
      if (s < 60) return s + 's';
      if (s < 3600) return Math.round(s / 60) + 'm';
      return (s / 3600).toFixed(1) + 'h';
    }

    let _mlData = null;
    async function loadMlStatus() {
      try {
        const r = await fetch('/api/ml/status', { credentials: 'same-origin' });
        if (!r.ok) throw new Error('HTTP ' + r.status);
        _mlData = await r.json();
        renderMl();
      } catch (e) {
        const k = document.getElementById('ml-kpis');
        if (k) k.innerHTML = `<div class="adp-kpi" style="grid-column:1/-1;color:#ef4444">ML status error: ${e.message || e}</div>`;
      }
    }
    async function trainMlNow() {
      const btn = document.getElementById('ml-train-btn');
      if (btn) { btn.disabled = true; btn.textContent = 'Training RF + RL…'; }
      try {
        const r = await fetch('/api/ml/train', { method: 'POST', credentials: 'same-origin' });
        const j = await r.json();
        _mlData = j.status;
        renderMl();
        const m = (j.rf && j.rf.metrics) || {};
        if (window.RunUI) RunUI.toast(`RF v${j.rf.version || '?'} trained · Acc ${Math.round((m.accuracy||0)*100)}% · AUC ${(m.auc_roc||0).toFixed(3)}`);
      } finally {
        if (btn) { btn.disabled = false; btn.textContent = 'Train ML + RL Now'; }
      }
    }
    function renderMl() {
      if (!_mlData) return;
      const rf = _mlData.rf || {};
      const m = rf.metrics || {};
      document.getElementById('ml-kpis').innerHTML = [
        ['Model Version', rf.version ? 'v' + rf.version : '—'],
        ['Holdout Accuracy', m.accuracy != null ? (m.accuracy * 100).toFixed(1) + '%' : '—'],
        ['Holdout AUC-ROC', m.auc_roc != null ? Number(m.auc_roc).toFixed(3) : '—'],
        ['Brier Score', m.brier != null ? Number(m.brier).toFixed(3) : '—'],
        ['RF Trees / Depth', `${rf.n_trees || 0} / ${m.max_depth || 5}`],
        ['RL Bandit Arms', rf.rl_arms_cached || 0],
        ['Pending Samples', rf.new_samples_pending || 0],
      ].map(([l, v]) => `<div class="adp-kpi"><div class="adp-kpi-l">${l}</div><div class="adp-kpi-v">${v}</div></div>`).join('');

      const fi = Object.entries(rf.feat_imp || {}).sort((a, b) => b[1] - a[1]);
      const fiMax = fi.length ? Math.max(0.01, fi[0][1]) : 1;
      document.getElementById('ml-feat-imp').innerHTML = fi.length ? fi.map(([k, v]) =>
        `<div class="ml-bar-row"><span class="ml-bar-lbl">${k}</span><div class="ml-bar-track"><div class="ml-bar-fill" style="width:${Math.round((v / fiMax) * 100)}%"></div></div><span class="ml-bar-val">${(v * 100).toFixed(1)}%</span></div>`
      ).join('') : '<div style="font-size:12px;opacity:.6">Not trained yet.</div>';

      const runs = _mlData.runs || [];
      document.getElementById('ml-runs-tbl').innerHTML =
        '<thead><tr><th>Ver</th><th>Samples</th><th>Acc</th><th>AUC</th><th>Brier</th><th>Time</th></tr></thead><tbody>' +
        runs.map(x => `<tr><td>v${x.version}</td><td>${x.train_samples}/${x.test_samples}</td><td>${(x.accuracy*100).toFixed(1)}%</td><td>${x.auc_roc.toFixed(3)}</td><td>${x.brier.toFixed(3)}</td><td>${x.duration_ms}ms</td></tr>`).join('') +
        '</tbody>';

      const arms = _mlData.top_rl_arms || [];
      document.getElementById('ml-arms-tbl').innerHTML =
        '<thead><tr><th>Provider / Model</th><th>Context</th><th>&alpha; / &beta;</th><th>Pulls</th><th>Avg Reward</th><th>RF P(200)</th></tr></thead><tbody>' +
        arms.map(a => `<tr><td class="mono" style="font-size:11.5px">${a.provider_id} / ${a.model_id}</td><td><span class="adp-badge">${a.context_key}</span></td><td class="mono" style="font-size:11.5px">${a.alpha} / ${a.beta}</td><td>${a.pulls}</td><td><strong>${(a.avg_reward*100).toFixed(1)}%</strong></td><td>${(a.rf_prob*100).toFixed(1)}%</td></tr>`).join('') +
        '</tbody>';
    }

    async function loadAdaptive() {
      try {
        const r = await fetch('/api/adaptive/status', { credentials: 'same-origin' });
        if (!r.ok) throw new Error('HTTP ' + r.status);
        _adpData = await r.json();
        renderAdaptive();
      } catch (e) { console.error(e); const k = document.getElementById('adp-kpis'); if (k) k.innerHTML = `<div class="adp-kpi" style="grid-column:1/-1;color:#ef4444">Failed to load adaptive status: ${e.message || e}</div>`; }
    }
    async function runAdaptiveNow() {
      const btn = document.getElementById('adp-run-btn');
      if (btn) { btn.disabled = true; btn.textContent = 'Learning…'; }
      try {
        const r = await fetch('/api/adaptive/run', { method: 'POST' });
        const j = await r.json();
        _adpData = j.status;
        renderAdaptive();
        if (window.RunUI) RunUI.toast(`Scanned ${j.result.logs_scanned} logs · ${j.result.adjustments} priorities adjusted`);
        refreshAll();
      } finally {
        if (btn) { btn.disabled = false; btn.textContent = 'Re-Learn & Re-Rank Now'; }
      }
    }
    async function triggerCanary(pid) {
      const r = await fetch('/api/adaptive/canary/' + encodeURIComponent(pid), { method: 'POST' });
      const j = await r.json();
      if (window.RunUI) RunUI.toast(j.recovered ? `${pid} RECOVERED (${j.latency_ms}ms)` : `${pid} still failing (HTTP ${j.status || 'err'})`);
      loadAdaptive();
      refreshAll();
    }
    function renderAdaptive() {
      if (!_adpData) return;
      const s = _adpData.summary || {};
      const nowHr = s.hour_utc || 0;
      document.getElementById('adp-kpis').innerHTML = [
        ['UTC Hour', String(nowHr).padStart(2, '0') + ':00'],
        ['Logs Learned (14d)', (s.logs_scanned || 0).toLocaleString()],
        ['Auto-Adjustments', s.adjustments_last || 0],
        ['Free Models Ready', `${s.available_free_models || 0} / ${(s.available_free_models || 0) + (s.cooling_free_models || 0)}`],
        ['Providers Live', `${s.providers_available || 0} / ${s.providers_total || 0}`],
      ].map(([l, v]) => `<div class="adp-kpi"><div class="adp-kpi-l">${l}</div><div class="adp-kpi-v">${v}</div></div>`).join('');

      document.getElementById('adp-providers').innerHTML = (_adpData.providers || []).map(p => {
        const live = p.available_now > 0;
        const cells = (p.hourly_rates || Array(24).fill(null)).map((v, hr) => {
          const cls = v == null ? '' : (v >= 75 ? 'ok-hi' : (v >= 40 ? 'ok-mid' : 'ok-lo'));
          const tip = `UTC ${String(hr).padStart(2,'0')}:00 — ${v == null ? 'no data' : v + '% ok'}`;
          return `<div class="adp-cell ${cls} ${hr === nowHr ? 'now' : ''}" title="${tip}"></div>`;
        }).join('');
        const resetLbl = p.learned_reset_utc_hour != null ? `resets ~${String(p.learned_reset_utc_hour).padStart(2,'0')}:00 UTC` : p.reset_type;
        const canaryBtn = p.cooldown_remaining_sec > 0 ? `<button class="rui-btn rui-btn-sm" onclick="triggerCanary('${p.provider_id}')">Canary Probe</button>` : '';
        return `<div class="adp-prov-card">
          <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap">
            <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap">
              <strong>${p.provider_id}</strong>
              <span class="adp-badge ${live ? 'live' : 'cool'}">${live ? `${p.available_now} live` : `cooling ${fmtDur(p.cooldown_remaining_sec)}`}</span>
              <span class="adp-badge">${resetLbl}</span>
              ${p.median_outage_sec ? `<span class="adp-badge">median outage ${fmtDur(p.median_outage_sec)} (n=${p.outage_samples})</span>` : ''}
            </div>
            <div>${canaryBtn}</div>
          </div>
          <div class="adp-hm">${cells}</div>
        </div>`;
      }).join('');

      const tier = document.getElementById('adp-tier-sel').value;
      const rows = (_adpData.tiers || {})[tier] || [];
      document.getElementById('adp-tier-tbl').innerHTML =
        `<thead><tr><th>Provider / Model</th><th>Priority</th><th>24h OK</th><th>UTC ${String(nowHr).padStart(2,'0')}h OK</th><th>Avg Latency</th><th>State</th><th>Reason</th></tr></thead><tbody>` +
        rows.map(m => {
          const delta = m.priority - m.base_priority;
          const dBadge = delta === 0 ? '' : `<span class="adp-badge ${delta < 0 ? 'up' : 'down'}">${delta < 0 ? '▲' : '▼'}${Math.abs(delta)}</span>`;
          return `<tr>
            <td class="mono" style="font-size:12px">${m.provider_id} / ${m.model_id}</td>
            <td><strong>${m.priority}</strong> <span style="opacity:.55;font-size:11px">(base ${m.base_priority})</span> ${dBadge}${m.manual_override ? ' 🔒' : ''}</td>
            <td>${m.recent_ok_pct}%</td>
            <td>${m.hour_ok_pct}%</td>
            <td>${Math.round(m.avg_latency_ms)} ms</td>
            <td><span class="adp-badge ${m.cooling ? 'cool' : 'live'}">${m.cooling ? 'cooling' : 'ready'}</span></td>
            <td style="font-size:11.5px;opacity:.8">${m.reason}</td>
          </tr>`;
        }).join('') + '</tbody>';

      const evs = _adpData.events || [];
      document.getElementById('adp-events-tbl').innerHTML =
        `<thead><tr><th>Time</th><th>Event</th><th>Provider / Model</th><th>Change</th><th>Reason</th></tr></thead><tbody>` +
        evs.slice(0, 30).map(e => `<tr>
          <td style="font-size:11.5px;white-space:nowrap">${new Date(e.ts * 1000).toLocaleTimeString()}</td>
          <td><span class="adp-badge ${e.event_type === 'canary_recovered' ? 'live' : ''}">${e.event_type}</span></td>
          <td class="mono" style="font-size:11.5px">${e.provider_id}${e.model_id ? ' / ' + e.model_id : ''}</td>
          <td class="mono" style="font-size:11.5px">${e.old_val} → ${e.new_val}</td>
          <td style="font-size:11.5px;opacity:.8">${e.reason}</td>
        </tr>`).join('') + '</tbody>';
    }

    Object.assign(window, { addRoute, clearCd, closeSidebar, createKey, deleteRoute, openModelModal, probeAll, probeOne, refreshAll, refreshAudit, renderAdaptive, runAdaptiveNow, savePriority, setModelView, setProvBilling, setTierFilter, showTab, toggleKey, toggleModel, toggleProv, trainMlNow, triggerCanary, openSidebar, toggleSidebar, loadAdaptive, loadMlStatus });
    refreshAll();
    setInterval(() => { if (!document.hidden) refreshAll(); }, 20000);
    document.addEventListener('visibilitychange', () => { if (!document.hidden) refreshAll(); });
}
