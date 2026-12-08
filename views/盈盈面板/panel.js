(() => {
  "use strict";

  const THEME_KEY = "yy_ui_theme";
  const TAB_KEY = "yy_panel_tab";
  const SUBTAB_KEYS = {
    activity: "yy_activity_subtab",
    people: "yy_people_subtab",
  };
  const SETTINGS_TABS = new Set([
    "overview", "models", "core", "expression", "prompts", "privacy", "advanced", "platforms",
  ]);
  const TAB_META = {
    overview: {
      eyebrow: "OVERVIEW & PRESETS",
      title: "总览与预设",
      hint: "运行状态、快捷预设与常用入口；低频选项与排障工具已归入独立分页。",
    },
    activity: {
      eyebrow: "EXPLORATION & ACTIONS",
      title: "行动观察",
      hint: "从兴趣、探索到行动、自主偏好与长片深看，查看盈盈实际留下的记录。",
    },
    people: {
      eyebrow: "PEOPLE & MEMORY",
      title: "身边人与记忆",
      hint: "她认识的人、个人记忆、跨通道账号关联与结构化记忆管理。",
    },
    models: {
      eyebrow: "MODEL ROUTING",
      title: "模型配置",
      hint: "绑定主对话、表达、多模态与语义向量模型，查看能力探测与缓存命中。",
    },
    core: {
      eyebrow: "CORE CAPABILITIES",
      title: "核心功能",
      hint: "高频开关：记忆维护、QQ 主动交流、用户提醒与长片深看。",
    },
    expression: {
      eyebrow: "INTERACTION & AFFECT",
      title: "互动与表达",
      hint: "QQ 多段投递、双气泡、模拟打字、群氛围感知与同群词义表达。",
    },
    prompts: {
      eyebrow: "SCENE PROMPTS",
      title: "场景措辞",
      hint: "低频个性化模板：为群聊、私聊、长答与主动分享定制口吻。",
    },
    privacy: {
      eyebrow: "ISOLATION & SCOPES",
      title: "隔离与分享",
      hint: "低频安全门控：受众隔离、自主分享静默时段及精确会话白名单。",
    },
    advanced: {
      eyebrow: "ADVANCED & TUNING",
      title: "高级与调优",
      hint: "低频工程参数：时间窗天数、合批毫秒窗、双模型底层优化与工具路径。",
    },
    platforms: {
      eyebrow: "PLATFORMS & TASKS",
      title: "平台接入",
      hint: "查看 QQ 账号、B 站任务及微信/飞书等宿主通道授权。",
    },
    diagnostics: {
      eyebrow: "DIAGNOSTICS & LOGS",
      title: "系统与排障",
      hint: "数据库健康检查、账本诊断、内存日志、跨通道接续与回合瀑布诊断。",
    },
  };

  const modules = {};
  const loaded = { settings: false, activity: false, people: false };
  let activeTab = "overview";
  let settingsDirty = false;
  let searchActive = false;

  const byId = (id) => document.getElementById(id);

  function currentTheme() {
    return document.documentElement.dataset.theme === "dark" ? "dark" : "light";
  }

  function syncThemeButton() {
    const dark = currentTheme() === "dark";
    const btn = byId("theme-toggle");
    const label = byId("theme-toggle-label");
    if (btn) btn.setAttribute("aria-pressed", String(dark));
    if (label) label.textContent = dark ? "深色主题" : "浅色主题";
  }

  function toggleTheme() {
    const next = currentTheme() === "dark" ? "light" : "dark";
    document.documentElement.dataset.theme = next;
    try { localStorage.setItem(THEME_KEY, next); } catch {}
    syncThemeButton();
  }

  function updateChrome() {
    const isSettings = SETTINGS_TABS.has(activeTab);
    const isPeople = activeTab === "people";
    const isActivity = activeTab === "activity";
    const isDiag = activeTab === "diagnostics";

    const overviewEl = byId("overview");
    if (overviewEl) overviewEl.hidden = searchActive || activeTab !== "overview";

    const issueEl = byId("issue");
    if (issueEl) {
      const hasIssueText = Boolean(issueEl.textContent && issueEl.textContent.trim());
      issueEl.hidden = !(hasIssueText && (isSettings || isDiag || searchActive));
    }

    const settingsSearchWrap = byId("settings-search-wrap");
    if (settingsSearchWrap) settingsSearchWrap.hidden = isPeople || isActivity;

    const peopleSearchWrap = byId("people-search-wrap");
    if (peopleSearchWrap) peopleSearchWrap.hidden = !isPeople;

    const autoWrap = byId("auto-wrap");
    if (autoWrap) autoWrap.hidden = !(isActivity || isPeople);

    const actionsEl = byId("settings-actions");
    if (actionsEl) actionsEl.hidden = !searchActive && !isSettings && !settingsDirty;

    const refreshBtn = byId("refresh");
    if (refreshBtn) {
      refreshBtn.textContent = isSettings ? "刷新状态" : "刷新";
    }
  }

  function setActiveTab(tabId, { persist = true, scroll = true } = {}) {
    if (!TAB_META[tabId]) tabId = "overview";
    activeTab = tabId;
    if (persist) {
      try { localStorage.setItem(TAB_KEY, tabId); } catch {}
    }

    for (const btn of document.querySelectorAll("[data-tab]")) {
      const active = btn.dataset.tab === tabId;
      btn.classList.toggle("is-active", active);
      btn.setAttribute("aria-current", active ? "page" : "false");
    }
    for (const panel of document.querySelectorAll("[data-tab-panel]")) {
      panel.classList.toggle("is-active", panel.dataset.tabPanel === tabId);
    }

    const meta = TAB_META[tabId];
    const eyebrow = byId("tab-eyebrow");
    const title = byId("tab-title");
    const hint = byId("tab-hint");
    if (eyebrow) eyebrow.textContent = meta.eyebrow;
    if (title) title.textContent = meta.title;
    if (hint) hint.textContent = meta.hint;

    updateChrome();

    if ((tabId === "activity" || tabId === "diagnostics") && !loaded.activity && modules.activity) {
      loaded.activity = true;
      modules.activity.refresh();
    }
    if (tabId === "people" && !loaded.people && modules.people) {
      loaded.people = true;
      modules.people.refresh();
    }
    if (tabId === "activity" && modules.activity?.schedule) {
      modules.activity.schedule();
    }
    if (tabId === "people" && modules.people?.schedule) {
      modules.people.schedule();
    }

    if (scroll) {
      window.scrollTo?.({ top: 0, behavior: "smooth" });
    }
  }

  function setSubTab(group, subtab, { persist = true } = {}) {
    if (persist && SUBTAB_KEYS[group]) {
      try { localStorage.setItem(SUBTAB_KEYS[group], subtab); } catch {}
    }
    for (const btn of document.querySelectorAll(`[data-subtab-group="${group}"]`)) {
      const active = btn.dataset.subtab === subtab;
      btn.classList.toggle("is-active", active);
      btn.setAttribute("aria-selected", String(active));
    }
    for (const panel of document.querySelectorAll(`[data-subtab-panel^="${group}:"]`)) {
      panel.classList.toggle("is-active", panel.dataset.subtabPanel === `${group}:${subtab}`);
    }
  }

  function setSearchMode(on) {
    searchActive = Boolean(on);
    for (const nonSettings of ["activity", "people", "diagnostics"]) {
      const el = document.querySelector(`[data-tab-panel="${nonSettings}"]`);
      if (el) el.hidden = searchActive;
    }
    updateChrome();
  }

  function setSettingsDirty(dirty) {
    settingsDirty = Boolean(dirty);
    updateChrome();
  }

  function refreshActive() {
    if (activeTab === "activity") {
      loaded.activity = true;
      return modules.activity?.refresh?.();
    }
    if (activeTab === "people") {
      loaded.people = true;
      return modules.people?.refresh?.(true);
    }
    if (activeTab === "diagnostics") {
      loaded.settings = true;
      loaded.activity = true;
      modules.settings?.refresh?.();
      modules.activity?.refresh?.();
      return;
    }
    loaded.settings = true;
    return modules.settings?.refresh?.();
  }

  function handleAutoChange() {
    if (activeTab === "activity") {
      modules.activity?.schedule?.();
    } else if (activeTab === "people") {
      modules.people?.schedule?.();
    }
  }

  function updateNavBadge(id, count) {
    const el = byId(id);
    if (!el) return;
    el.textContent = String(count);
    el.hidden = !count;
  }

  window.YingyingPanel = {
    registerModule(name, api) {
      modules[name] = api;
    },
    getActiveTab() {
      return activeTab;
    },
    isSettingsTab(tabId = activeTab) {
      return SETTINGS_TABS.has(tabId);
    },
    setActiveTab,
    setSubTab,
    setSearchMode,
    setSettingsDirty,
    updateNavBadge,
    refreshActive,
  };

  window.addEventListener("DOMContentLoaded", () => {
    syncThemeButton();
    byId("theme-toggle")?.addEventListener("click", toggleTheme);

    for (const btn of document.querySelectorAll("[data-tab]")) {
      btn.addEventListener("click", () => {
        if (searchActive && modules.settings?.clearSearch) {
          modules.settings.clearSearch();
        }
        setActiveTab(btn.dataset.tab);
      });
    }

    for (const btn of document.querySelectorAll("[data-subtab-group]")) {
      btn.addEventListener("click", () => {
        setSubTab(btn.dataset.subtabGroup, btn.dataset.subtab);
      });
    }

    for (const group of Object.keys(SUBTAB_KEYS)) {
      try {
        const savedSub = localStorage.getItem(SUBTAB_KEYS[group]);
        if (savedSub && document.querySelector(`[data-subtab-panel="${group}:${savedSub}"]`)) {
          setSubTab(group, savedSub, { persist: false });
        }
      } catch {}
    }

    byId("refresh")?.addEventListener("click", refreshActive);
    byId("auto")?.addEventListener("change", handleAutoChange);
    document.addEventListener("visibilitychange", handleAutoChange);

    let initialTab = "overview";
    try {
      const candidate = localStorage.getItem(TAB_KEY);
      if (candidate && TAB_META[candidate]) initialTab = candidate;
    } catch {}
    setActiveTab(initialTab, { persist: false, scroll: false });

    loaded.settings = true;
    modules.settings?.refresh?.();
  });
})();
