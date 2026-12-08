(() => {
  "use strict";

  const byId = (id) => document.getElementById(id);
  const roles = {
    text: "文本与行为决策", expression: "语言表达", vision: "视觉",
    asr: "语音转写", audio: "声音理解", video: "原生视频", embedding: "语义向量",
  };
  const roleGroups = {
    text: "核心对话", expression: "口语润色", vision: "多模态",
    asr: "多模态", audio: "多模态", video: "多模态", embedding: "语义索引",
  };
  const switches = { memory_enabled: "memory", m4_enabled: "m4", m5_enabled: "m5" };
  const tools = { ffmpeg_path: "ffmpeg", ffprobe_path: "ffprobe" };
  const SCENE_KEYS = ["group", "private", "long_answer", "proactive_share"];

  const TAB_FIELDS = {
    models: ["models"],
    core: [
      "memory_enabled", "memory_maintenance_limit", "memory_extraction_v2_enabled",
      "rolling_summary_enabled", "memory_humanization_enabled", "person_card_enabled",
      "autonomous_interest_v1_enabled", "m4_enabled", "qq_m4_groups", "m4_batch_enabled",
      "m5_enabled",
      "reminder_confirm_card_enabled", "media_full_review_enabled",
      "media_full_review_on_share", "media_review_route_mode",
    ],
    expression: [
      "multi_segment_delivery_enabled", "casual_bubble_split_enabled", "casual_bubble_max_segments",
      "typing_simulation_enabled", "typing_delay_max_ms", "qq_quote_enabled", "qq_quote_mode",
      "qq_voice_enabled", "group_mood_enabled", "joke_boundary_enabled", "reply_temperature_enabled",
      "private_burst_merge_enabled", "group_expression_enabled", "group_expression_max_phrases",
      "group_expression_auto_candidates_enabled", "memory_management_view_enabled",
    ],
    prompts: ["scene_prompts_enabled", "scene_prompts"],
    privacy: [
      "audience_isolation_enabled", "autonomous_share_mode", "share_quiet_hours_start",
      "share_quiet_hours_end", "share_followup_window_ms", "autonomous_share_allowed_scopes",
      "link_preread_enabled", "link_preread_daily_limit", "link_preread_allowed_scopes",
      "qq_emoji_enabled", "qq_emoji_allowed_scopes", "qq_semantic_emoji_enabled",
      "autonomous_interest_help_scope",
    ],
    advanced: [
      "memory_vector_enabled", "self_experience_enabled", "memory_drain_enabled",
      "memory_recall_relax_enabled", "memory_recall_window_days",
      "rolling_summary_trigger_messages", "rolling_summary_keep_recent", "rolling_summary_ttl_hours",
      "m4_batch_window_ms", "m4_batch_max_messages", "m4_background_pending_limit",
      "m4_wait_enabled", "m4_wait_max_ms", "proactive_circuit_breaker_enabled",
      "expression_fast_path_enabled", "expression_fallback_to_main_enabled",
      "media_chapter_entities_enabled", "media_segment_parallel_tracks_enabled",
      "reminder_draft_ttl_ms", "ffmpeg_path", "ffprobe_path",
    ],
    platforms: ["channel_accounts"],
  };

  const BOOLEAN_EXTRA_FIELDS = [
    "scene_prompts_enabled",
    "m4_batch_enabled",
    "m4_wait_enabled",
    "memory_extraction_v2_enabled",
    "memory_recall_relax_enabled",
    "rolling_summary_enabled",
    "qq_quote_enabled",
    "multi_segment_delivery_enabled",
    "casual_bubble_split_enabled",
    "typing_simulation_enabled",
    "qq_emoji_enabled",
    "qq_voice_enabled",
    "audience_isolation_enabled",
    "link_preread_enabled",
    "group_expression_enabled",
    "reminder_confirm_card_enabled",
    "memory_management_view_enabled",
    "autonomous_interest_v1_enabled",
    "media_full_review_enabled",
    "media_full_review_on_share",
    "media_chapter_entities_enabled",
    "media_segment_parallel_tracks_enabled",
    "memory_vector_enabled",
    "memory_humanization_enabled",
    "person_card_enabled",
    "self_experience_enabled",
    "memory_drain_enabled",
    "group_mood_enabled",
    "joke_boundary_enabled",
    "reply_temperature_enabled",
    "private_burst_merge_enabled",
    "group_expression_auto_candidates_enabled",
    "expression_fallback_to_main_enabled",
    "expression_fast_path_enabled",
    "qq_semantic_emoji_enabled",
    "proactive_circuit_breaker_enabled",
    "host_capabilities_enabled",
  ];
  const INTEGER_FIELDS = [
    "m4_batch_window_ms",
    "m4_batch_max_messages",
    "m4_wait_max_ms",
    "m4_background_pending_limit",
    "memory_recall_window_days",
    "rolling_summary_trigger_messages",
    "rolling_summary_keep_recent",
    "rolling_summary_ttl_hours",
    "casual_bubble_max_segments",
    "typing_delay_max_ms",
    "link_preread_daily_limit",
    "share_quiet_hours_start",
    "share_quiet_hours_end",
    "share_followup_window_ms",
    "group_expression_max_phrases",
    "reminder_draft_ttl_ms",
  ];
  const SELECT_FIELDS = ["qq_quote_mode", "autonomous_share_mode", "media_review_route_mode"];
  const OPTIONAL_STRING_FIELDS = ["autonomous_interest_help_scope"];
  const SCOPE_LIST_FIELDS = [
    "qq_emoji_allowed_scopes",
    "link_preread_allowed_scopes",
    "autonomous_share_allowed_scopes",
  ];
  const fields = {
    ...roles, memory_enabled: "记忆维护", memory_maintenance_limit: "每日维护额度",
    m4_enabled: "QQ 主动交流", qq_m4_groups: "主动交流群", m4_groups: "主动交流群", m5_enabled: "用户提醒",
    ffmpeg_path: "FFmpeg", ffprobe_path: "ffprobe", model: "模型 ID", provider_id: "提供方",
    scene_prompts_enabled: "场景口吻与措辞模板", scene_prompts: "场景措辞模板",
    "scene_prompts.group": "群聊场景措辞", "scene_prompts.private": "私聊场景措辞",
    "scene_prompts.long_answer": "长答与教程措辞", "scene_prompts.proactive_share": "主动分享措辞",
    m4_batch_enabled: "群聊按批查看", m4_wait_enabled: "群聊一次等待补充材料",
    m4_batch_window_ms: "群聊合批等待窗（毫秒）", m4_batch_max_messages: "单批最多合并消息数",
    m4_wait_max_ms: "一次等待最长时长（毫秒）", m4_background_pending_limit: "后台群聊观测并发待办上限",
    memory_extraction_v2_enabled: "长期记忆严谨抽取增强", memory_recall_relax_enabled: "记忆检索单次放宽时间窗",
    memory_recall_window_days: "记忆检索默认时间窗（天）", rolling_summary_enabled: "同会话长聊五栏滚动摘要",
    rolling_summary_trigger_messages: "触发滚动摘要最小活跃消息数", rolling_summary_keep_recent: "滚动摘要保留最近原文条数",
    rolling_summary_ttl_hours: "滚动摘要有效期（小时）",
    qq_quote_enabled: "QQ 条件原生引用", qq_quote_mode: "QQ 引用触发策略",
    multi_segment_delivery_enabled: "QQ 多段安全投递与长稿适配",
    casual_bubble_split_enabled: "闲聊自然气泡分段", casual_bubble_max_segments: "闲聊最大气泡数（1–2）",
    typing_simulation_enabled: "气泡间隔模拟打字（非阻塞）", typing_delay_max_ms: "单段打字延时上限（毫秒）",
    qq_emoji_enabled: "会话授权精选表情", qq_emoji_allowed_scopes: "允许精选表情会话白名单",
    qq_voice_enabled: "按需语音表达（能力门控）",
    audience_isolation_enabled: "统一受众隔离与作品发布门控",
    link_preread_enabled: "同意会话链接规范化预读",
    link_preread_allowed_scopes: "允许链接预读的会话白名单",
    link_preread_daily_limit: "每日链接预读上限",
    autonomous_share_mode: "自主分享模式",
    autonomous_share_allowed_scopes: "允许自主开话头分享的会话白名单",
    share_quiet_hours_start: "自主分享静默开始时段（小时）",
    share_quiet_hours_end: "自主分享静默结束时段（小时）",
    share_followup_window_ms: "自主分享等待接续窗口（毫秒）",
    group_expression_enabled: "同群词义与精选表达",
    group_expression_max_phrases: "同群精选短句上限",
    reminder_confirm_card_enabled: "自然语言提醒确认卡",
    reminder_draft_ttl_ms: "提醒草稿有效期（毫秒）",
    memory_management_view_enabled: "人物与记忆管理扩展视图",
    autonomous_interest_v1_enabled: "自主兴趣与偏好",
    autonomous_interest_help_scope: "自主兴趣私聊求助范围",
    media_full_review_enabled: "完整视频与音频理解",
    media_full_review_on_share: "分享视频自动深入审阅",
    media_review_route_mode: "深看路线选择模式",
    media_chapter_entities_enabled: "跨章实体词表与首尾不可裁剪保护",
    media_segment_parallel_tracks_enabled: "单窗预分析抽帧与声学提速",
    memory_vector_enabled: "启用语义向量召回",
    memory_humanization_enabled: "启用拟人化衰减与模糊印象",
    person_card_enabled: "启用人卡分量注入",
    self_experience_enabled: "启用自身经历与感悟",
    memory_drain_enabled: "启用长尾会话自动排空整理",
    group_mood_enabled: "群氛围与社交紧张度感知",
    joke_boundary_enabled: "按人玩笑边界护栏",
    reply_temperature_enabled: "回复温度与轻量节律",
    private_burst_merge_enabled: "私聊连发合并防补答",
    group_expression_auto_candidates_enabled: "同群表达半自动候选池",
    expression_fallback_to_main_enabled: "表达模型故障安全退回主模型",
    expression_fast_path_enabled: "短闲聊双模型单跳直出",
    qq_semantic_emoji_enabled: "可控语义表情池与防刷屏冷却",
    proactive_circuit_breaker_enabled: "主动通道连续拒收指数退避熔断",
    host_capabilities_enabled: "借用宿主已安装插件能力",
  };
  const errors = {
    PROFILE_REQUIRED: "请在 AstrBot 插件配置中填写 profile 的绝对路径。",
    MVP0_PROFILE_REQUIRED: "启动需要 profile 的绝对路径。",
    PROFILE_IO_ERROR: "无法读写 profile，请检查文件与权限。",
    PROFILE_INVALID: "profile 校验失败。",
    PROFILE_READ_ONLY: "当前 profile 版本仅支持查看。",
    PROFILE_CHANGED: "profile 已变化。请刷新后重新编辑。",
    INVALID_SETTINGS: "提交的配置格式有误。",
    INVALID_MODEL_SELECTION: "请选择 AstrBot 模型，或为已有连接填写模型 ID。",
    ASTRBOT_MODEL_UNAVAILABLE: "这个 AstrBot 模型已停用、配置有变，或不支持该用途。请重新选择。",
    INVALID_FFMPEG_PATHS: "FFmpeg 和 ffprobe 需要成对填写绝对路径，或同时清空。",
    TOOL_UNAVAILABLE: "找不到可用的程序，请检查路径。",
    M4_GROUPS_REQUIRED: "请在至少一个账号下勾选一个群。",
    M4_ACCOUNT_GROUPS_INVALID: "账号或群已变化。请刷新后，从该账号的群列表中重新选择。",
    M4_DISABLED: "关闭主动交流时需清空相关账号的主动交流群。",
    M2_MEMORY_BUDGET_REQUIRED: "每日维护额度必须为 1 至当日总额度之间的整数。",
    M2_MEMORY_DISABLED: "关闭记忆时请清空维护额度。",
    MAINTENANCE_RECOVERY_PROFILE_REQUIRED: "当前记忆恢复任务需要开启记忆维护。",
    N5_BINDING_REQUIRED: "当前 B 站访问配置需要开启记忆维护。",
    MVP0_CONNECTION_REQUIRED: "受保护的连接文件缺失。",
    MVP0_CONNECTION_INVALID: "受保护的连接配置校验失败。",
    MVP0_MEMORY_V2_VERSION_DENIED: "当前发布版本不支持记忆 2.0 扩展选项。",
    MVP0_MEMORY_V2_REQUIRES_MEMORY: "启用记忆 2.0 开关前请先开启记忆维护。",
    MVP0_EMBEDDING_REQUIRED: "启用语义向量召回前请先选择或配置 Embedding 模型。",
    MVP0_SOCIAL_AFFECT_QQ_ONLY: "当前发布版本不支持社交情商与活人节律扩展选项。",
    GROUP_EXPR_CANDIDATES_REQUIRES_ENABLED: "启用同群表达半自动候选池前请先开启同群词义与精选表达。",
    MVP0_NATIVE_REGISTRY_TIMEOUT: "等待宿主模型或 QQ 账号注册超时。",
    MVP0_STARTUP_FAILED: "核心启动失败，请查看 AstrBot 日志。",
    RUNTIME_BACKGROUND_FAILED: "盈盈后台调度已停止，请查看 AstrBot 日志。",
    SCENE_PROMPTS_QQ_ONLY: "场景措辞仅支持 QQ 插件配置（mvp0-plugin-qq-v1）。",
    SCENE_PROMPT_UNKNOWN_SCENE: "包含未知的场景键名。",
    SCENE_PROMPT_INVALID_TYPE: "场景措辞必须为字符串或 null。",
    SCENE_PROMPT_EMPTY: "场景措辞不能为空白。",
    SCENE_PROMPT_TOO_LONG: "场景措辞长度超过上限（1000 字符）。",
    SCENE_PROMPT_SYNTAX_ERROR: "场景措辞占位符花括号或格式修饰语法无效。",
    SCENE_PROMPT_INVALID_PLACEHOLDER: "包含未在白名单内的占位变量。",
    M4_BATCH_REQUIRES_M4: "群聊按批查看需要在 QQ 插件配置下开启 QQ 主动交流。",
    M4_WAIT_REQUIRES_BATCH: "群聊一次等待需要先开启群聊按批查看。",
    MEMORY_V2_REQUIRES_MEMORY: "长期记忆严谨抽取增强需要在 QQ 插件配置下开启记忆维护。",
    MEMORY_RECALL_RELAX_REQUIRES_MEMORY: "记忆检索时间窗放宽需要在 QQ 插件配置下开启记忆维护。",
    ROLLING_SUMMARY_REQUIRES_MEMORY: "同会话长聊五栏滚动摘要需要在 QQ 插件配置下开启记忆维护。",
    ROLLING_SUMMARY_KEEP_RECENT_INVALID: "滚动摘要保留最近原文条数必须严格小于触发消息数。",
    QQ_EXPRESSION_QQ_ONLY: "QQ 引用、气泡与媒体表达配置仅支持 QQ 插件配置（mvp0-plugin-qq-v1）。",
    CASUAL_BUBBLE_REQUIRES_MULTI_SEGMENT: "闲聊语义双气泡需要先开启 QQ 多段安全投递与长稿适配。",
    QQ_EMOJI_SCOPES_INVALID: "允许精选表情的会话白名单不能包含空值或重复项。",
    AUTONOMOUS_SHARING_QQ_ONLY: "受众隔离、链接预读与自主分享门控仅支持 QQ 插件配置（mvp0-plugin-qq-v1）。",
    LINK_PREREAD_SCOPES_INVALID: "允许链接预读的会话白名单不能包含空值或重复项。",
    AUTONOMOUS_SHARE_SCOPES_INVALID: "允许自主分享的会话白名单不能包含空值或重复项。",
    PERSONALIZATION_ADMIN_QQ_ONLY: "同群表达、提醒确认卡与记忆管理配置仅支持 QQ 插件配置（mvp0-plugin-qq-v1）。",
    AUTONOMOUS_INTEREST_REQUIRES_MEMORY: "自主兴趣与偏好需要在 QQ 插件配置下开启记忆维护。",
    AUTONOMOUS_INTEREST_HELP_SCOPE_INVALID: "自主兴趣私聊求助范围必须是当前账号允许范围内的私聊 Scope。",
    MEDIA_FULL_REVIEW_QQ_ONLY: "完整视频与音频理解配置仅支持 QQ 插件配置（mvp0-plugin-qq-v1）。",
    MEDIA_FULL_REVIEW_SHARE_REQUIRES_ENABLED: "开启分享视频自动深入审阅前，需先开启完整视频与音频理解。",
    MEDIA_REVIEW_ROUTE_REQUIRES_ENABLED: "切换按问题自适应路线前，需先开启完整视频与音频理解。",
    MEDIA_W4_REQUIRES_FULL_REVIEW: "启用跨章实体、首尾保护或预分析加速前，需先开启完整视频与音频理解。",
    DB_CORRUPT_READ_ONLY: "检测到 SQLite 完整性异常，核心已切入只读告警态并拦截写入。",
    OWNER_LOCK_HELD: "当前账本正被其他进程持有，本实例已切入只读诊断模式。",
    COLD_CONFIG_REQUIRES_RELOAD: "包含冷配置改动，需要重载插件生效。",
    W5_OPTIMIZATION_QQ_ONLY: "双模型提速、语义表情池与主动熔断仅支持 QQ 插件配置（mvp0-plugin-qq-v1）。",
    PROACTIVE_BREAKER_REQUIRES_M4: "主动通道连续拒收熔断需要在 QQ 插件配置下开启 QQ 主动交流。",
    QQ_SEMANTIC_EMOJI_REQUIRES_EMOJI: "启用可控语义表情池前请先开启会话授权精选表情。",
    REMINDER_CARD_REQUIRES_M5: "自然语言提醒确认卡需要先开启用户提醒（m5_enabled）。",
    GROUP_EXPRESSION_PROFANITY_DENIED: "同群表达包含粗口或不文明词汇，已被拦截。",
    GROUP_EXPRESSION_NICKNAME_DENIED: "不允许录入私人绰号、外号或 @ 指向个人的称呼。",
    CLAIM_REVISION_CONFLICT: "该记忆声明已变化或不再有效，请刷新后重试。",
    CLAIM_NOT_FOUND: "未找到对应的记忆声明。",
  };
  const states = {
    ready: "已就绪", starting: "正在启动", failed: "启动失败", disabled: "核心已禁用",
    idle: "等待启动", closed: "已关闭", new: "等待启动", degraded: "运行异常",
    corrupt: "数据库只读保护", read_only: "只读诊断（账本被其他进程占用）",
    superseded: "已由新实例接管",
  };
  const taskStates = {
    ready: "待执行", running: "执行中", succeeded: "已完成", failed: "失败",
    cancelled: "已取消", blocked: "已暂停", waiting: "等待中",
  };
  const taskResults = {
    keep_read_only: "只读留存", keep_frames_unavailable: "画面不可用，已留存",
    keep: "已留存", comment: "已进入评论流程",
  };
  const modelRows = new Map();
  let current;
  let busy = false;
  let bridge;

  function text(id, value) {
    const el = byId(id);
    if (el) el.textContent = value;
  }
  function node(tag, className, content) {
    const element = document.createElement(tag);
    if (className) element.className = className;
    element.textContent = content;
    return element;
  }
  function notice(id, value, tone) {
    const element = byId(id);
    if (!element) return;
    element.textContent = value;
    element.dataset.tone = tone;
    element.hidden = !value;
  }
  function message(value) {
    const [code, keys] = (value || "").split(": ");
    const detail = errors[code] || (code ? `操作未完成（${code}）。` : "操作未完成，请重试。");
    const labels = keys?.split(", ").map((key) => fields[key]).filter(Boolean);
    return labels?.length ? `${labels.join("、")} · ${detail}` : detail;
  }

  function parseScopeList(raw) {
    return String(raw || "")
      .split(/[\r\n,]+/)
      .map((item) => item.trim())
      .filter(Boolean);
  }

  function sameStringList(a, b) {
    const listA = Array.isArray(a) ? a : [];
    const listB = Array.isArray(b) ? b : [];
    return listA.length === listB.length && listA.every((item, idx) => item === listB[idx]);
  }

  function formatBooleanLiveStatus(data, key) {
    const loaded = data.loaded_settings?.[key];
    const saved = Boolean(data.settings[key]);
    if (loaded === undefined) return "尚未加载";
    if (loaded !== saved) return `运行中已${loaded ? "开启" : "关闭"}（已保存为${saved ? "开启" : "关闭"}，待重载）`;
    return loaded ? "运行中已开启" : "运行中已关闭";
  }

  function renderEffectBadges(data) {
    const hotSet = new Set(Array.isArray(data.config_hot_fields) ? data.config_hot_fields : []);
    for (const pill of document.querySelectorAll("[data-field-effect]")) {
      const field = pill.dataset.fieldEffect;
      const isHot = hotSet.has(field);
      pill.dataset.effect = isHot ? "hot" : "cold";
      pill.textContent = isHot ? "热生效" : "需重载";
    }
  }

  function qqGroupAccounts(data) {
    return (data.accounts || []).filter((account) =>
      account.enabled && account.groups.length && ["qq_official", "aiocqhttp"].includes(account.adapter)
    );
  }

  function renderOverviewSummary(data) {
    if (!data?.settings) return;
    const s = data.settings;
    const setBadge = (id, on, onText, offText) => {
      const el = byId(id);
      if (!el) return;
      el.textContent = on ? onText : offText;
      el.dataset.tone = on ? "good" : "muted";
    };
    setBadge("overview-cap-memory", s.memory_enabled, `已开启 · 额度 ${s.memory_maintenance_limit ?? 0}`, "已关闭");
    const m4Count = qqGroupAccounts(data).reduce((count, account) => count + account.m4_groups.length, 0);
    setBadge("overview-cap-m4", s.m4_enabled, `已开启 · ${m4Count} 个账号群设置`, "已关闭");
    const exprCount = [
      s.multi_segment_delivery_enabled,
      s.group_mood_enabled,
      s.joke_boundary_enabled,
      s.reply_temperature_enabled,
      s.group_expression_enabled,
    ].filter(Boolean).length;
    setBadge("overview-cap-expression", exprCount > 0, `已启用 ${exprCount} 项`, "默认关闭");
    setBadge(
      "overview-cap-privacy",
      s.audience_isolation_enabled || s.autonomous_share_mode === "gated",
      s.audience_isolation_enabled ? "受众隔离已开启" : "分享已门控",
      "未启用隔离",
    );
    if (data.config_presets) {
      for (const [key, preset] of Object.entries(data.config_presets)) {
        if (preset?.description) text(`preset-desc-${key}`, preset.description);
      }
    }
  }

  function buildModels(data) {
    byId("model-rows").replaceChildren();
    modelRows.clear();
    for (const [role, label] of Object.entries(roles)) {
      const saved = data.models[role];
      const loaded = data.loaded_models[role];
      const row = node("div", "model-row", "");
      const sourceCell = node("div", "", "");
      const source = document.createElement("select");
      source.id = `source-${role}`;
      source.setAttribute("aria-label", `${label}模型或连接`);
      source.add(new Option(role === "text" ? "选择模型" : "未配置", ""));
      const hostRole = role === "expression" ? data.expression_model_schema?.host_role || "text" : role;
      const hostModels = new Map(Object.entries(data.astrbot_models || {}).filter(([, entry]) => entry.roles.includes(hostRole)));
      const hostGroup = document.createElement("optgroup");
      hostGroup.label = "AstrBot 已配置模型";
      for (const [id, entry] of hostModels) hostGroup.append(new Option(entry.provider, id));
      if (hostGroup.childElementCount) source.append(hostGroup);
      const legacyGroup = document.createElement("optgroup");
      legacyGroup.label = "盈盈已有连接";
      for (const entry of data.sources) legacyGroup.append(new Option(entry.label, entry.id));
      if (role !== "expression" && legacyGroup.childElementCount) source.append(legacyGroup);
      if (saved?.source && ![...source.options].some((option) => option.value === saved.source)) {
        const unavailable = new Option(`${saved.provider}（当前不可用）`, saved.source);
        unavailable.disabled = true;
        source.add(unavailable);
      }
      source.value = saved?.source || "";
      sourceCell.append(node("span", "mobile-label description", "模型或连接"), source);
      const modelCell = node("div", "model-input", "");
      const input = document.createElement("input");
      input.type = "text";
      input.id = `model-${role}`;
      input.spellcheck = false;
      input.autocomplete = "off";
      input.setAttribute("aria-label", `${label}模型 ID`);
      const suggestions = document.createElement("datalist");
      suggestions.id = `suggestions-${role}`;
      input.setAttribute("list", suggestions.id);
      const health = node("p", "description", "");
      const updateModel = () => {
        const host = hostModels.get(source.value);
        const legacy = data.sources.find((item) => item.id === source.value);
        const isSaved = Boolean(saved?.source && saved.source === source.value);
        const legacyModels = legacy?.models || [];
        const previous = data.legacy_models?.[role];
        const previousModel = legacy && previous?.source === source.value ? previous.model : "";
        suggestions.replaceChildren(...legacyModels.map((model) => new Option(model)));
        input.value = isSaved ? saved.model : host?.model || previousModel || legacyModels[0] || "";
        input.disabled = !source.value;
        input.readOnly = !legacy;
        health.textContent = isSaved && saved.error ? message(saved.error) :
          host ? "使用 AstrBot 已配置的模型" : legacy ? "使用盈盈已有连接" : "";
      };
      source.addEventListener("change", () => {
        updateModel();
        controls();
      });
      updateModel();
      modelCell.append(node("span", "mobile-label description", "模型 ID"), input, suggestions, health);
      const liveCell = node("div", "loaded", "");
      liveCell.append(node("p", "", loaded ? loaded.model : "尚未加载"));
      if (loaded) {
        const sourceLabel = data.sources.find((item) => item.id === loaded.source)?.label;
        liveCell.append(node("p", "description", sourceLabel || loaded.provider));
      }
      const roleCell = node("div", "model-role", "");
      roleCell.append(node("span", "", label), node("small", "", roleGroups[role] || ""));
      row.append(roleCell, sourceCell, modelCell, liveCell);
      byId("model-rows").append(row);
      modelRows.set(role, { source, input });
    }
  }

  function buildScenePrompts(data) {
    const schema = data.scene_prompts_schema?.scenes || {};
    const savedScenes = data.scene_prompts_status?.saved?.scenes || {};
    const loadedScenes = data.scene_prompts_status?.loaded?.active || {};
    const overrides = data.settings.scene_prompts || {};
    for (const scene of SCENE_KEYS) {
      const meta = schema[scene] || {};
      const savedInfo = savedScenes[scene] || {};
      const loadedInfo = loadedScenes[scene];
      const input = byId(`scene_prompts.${scene}`);
      input.value = Object.hasOwn(overrides, scene) ? (overrides[scene] ?? "") : "";
      input.placeholder = meta.default || "";
      if (meta.label) text(`scene-label-${scene}`, meta.label);
      if (meta.description) text(`scene-desc-${scene}`, meta.description);
      const allowed = Array.isArray(meta.allowed_placeholders) ? meta.allowed_placeholders : [];
      text(
        `scene-vars-${scene}`,
        allowed.length
          ? `允许变量：${allowed.map((item) => `{${item.name}}（${item.description}）`).join(" · ")}`
          : "",
      );
      const savedBadge = byId(`scene-saved-${scene}`);
      if (savedInfo.valid === false) {
        savedBadge.textContent = `无效 · ${savedInfo.error_code || "校验失败"}`;
        savedBadge.dataset.tone = "error";
      } else if (savedInfo.source === "custom") {
        savedBadge.textContent = `自定义 ${savedInfo.version || ""}`.trim();
        savedBadge.dataset.tone = "good";
      } else {
        savedBadge.textContent = "内置默认";
        savedBadge.dataset.tone = "muted";
      }
      text(
        `scene-loaded-${scene}`,
        loadedInfo ? `运行：${loadedInfo.version}${loadedInfo.fallback ? "（回退）" : ""}` : "运行：未加载",
      );
    }
  }

  function buildFeatures(data) {
    for (const [key, short] of Object.entries(switches)) {
      byId(key).checked = Boolean(data.settings[key]);
      const value = data.loaded_settings?.[key];
      let status = value === undefined ? "尚未加载" : value ? "运行中已开启" : "运行中已关闭";
      if (value && key === "memory_enabled") status += ` · 每日 ${data.loaded_settings.memory_maintenance_limit}`;
      if (value && key === "m4_enabled" && data.loaded_qq_m4_group_count != null) {
        status += ` · ${data.loaded_qq_m4_group_count} 个账号群设置`;
      }
      text(`${short}-live`, status);
    }
    byId("memory_enabled").disabled = data.memory_required;
    byId("memory-required").hidden = !data.memory_required;
    const limit = byId("memory_maintenance_limit");
    limit.max = data.daily_limit;
    limit.value = data.settings.memory_maintenance_limit ? String(data.settings.memory_maintenance_limit) : "";
    const groups = byId("m4_groups");
    groups.replaceChildren();
    const accounts = qqGroupAccounts(data);
    if (!accounts.length) groups.append(node("p", "muted", "当前没有可选的 QQ 群。"));
    for (const [index, account] of accounts.entries()) {
      const row = node("fieldset", "m4-account");
      row.dataset.accountIndex = index;
      const adapter = account.adapter === "aiocqhttp" ? "NapCat / OneBot" : "QQ 官方";
      row.append(node("legend", "", `${account.platform} · ${adapter} · ${account.account}`));
      const choices = node("div", "m4-group-choices");
      for (const group of account.groups) {
        const label = node("label", "group-label", group);
        const input = document.createElement("input");
        input.type = "checkbox";
        input.value = group;
        input.checked = account.m4_groups.includes(group);
        label.prepend(input);
        choices.append(label);
      }
      row.append(choices);
      groups.append(row);
    }

    for (const key of BOOLEAN_EXTRA_FIELDS) {
      byId(key).checked = Boolean(data.settings[key]);
      const live = byId(`live-${key}`);
      if (live) live.textContent = formatBooleanLiveStatus(data, key);
    }
    for (const key of INTEGER_FIELDS) {
      const val = data.settings[key];
      byId(key).value = val === null || val === undefined ? "" : String(val);
    }
    for (const key of SELECT_FIELDS) {
      byId(key).value = data.settings[key] ?? "";
    }
    const routeLive = byId("live-media_review_route_mode");
    if (routeLive) {
      const loadedMode = data.loaded_settings?.media_review_route_mode;
      const savedMode = data.settings.media_review_route_mode;
      routeLive.textContent = loadedMode === undefined ? "尚未加载" : loadedMode !== savedMode ? `运行中：${loadedMode}（已保存：${savedMode}，待重载）` : `运行中：${loadedMode}`;
    }
    for (const key of OPTIONAL_STRING_FIELDS) {
      byId(key).value = data.settings[key] ?? "";
    }
    for (const key of SCOPE_LIST_FIELDS) {
      const items = Array.isArray(data.settings[key]) ? data.settings[key] : [];
      byId(key).value = items.join("\n");
    }
    buildScenePrompts(data);

    for (const [key, short] of Object.entries(tools)) {
      const saved = data.settings[key];
      const loaded = data.loaded_settings?.[key];
      byId(key).value = saved ?? "";
      const availability = saved ? (data.tools[key] ? "路径可用" : "程序不可用") : "未配置";
      text(`${short}-status`, `${availability} · ${loaded ? `已加载 ${loaded}` : "尚未加载"}`);
    }
    const webSearch = data.web_search || {
      enabled: Boolean(data.tavily?.enabled),
      provider: data.tavily?.selected ? "tavily" : "",
      supported: Boolean(data.tavily?.selected),
      configured: Boolean(data.tavily?.configured),
      loaded: Boolean(data.tavily?.loaded),
      search_ready: Boolean(data.tavily?.loaded),
      extract_ready: Boolean(data.tavily?.loaded),
      missing_reason: null,
    };
    const providerLabel = webSearch.provider === "tavily"
      ? "Tavily"
      : webSearch.provider === "deepseek"
        ? "DeepSeek"
        : (webSearch.provider || "未选择");
    const status = !webSearch.enabled
      ? "宿主搜索已关闭"
      : !webSearch.supported
        ? `宿主使用未适配提供方（${providerLabel}）`
        : !webSearch.configured
          ? `缺少 ${providerLabel} 宿主密钥`
          : webSearch.loaded
            ? (webSearch.search_ready && webSearch.extract_ready
              ? `${providerLabel} 搜索与提取就绪`
              : webSearch.search_ready
                ? `${providerLabel} 仅搜索就绪`
                : `${providerLabel} 宿主工具不可用`)
            : `宿主已配置 ${providerLabel}`;
    notice("tavily", status, webSearch.loaded && webSearch.search_ready ? "good" : "muted");
    const reasonMap = {
      web_search_disabled: "宿主网页搜索开关未开启。",
      unsupported_provider: `当前宿主提供方（${providerLabel}）暂未接入盈盈，可切换为 Tavily 或 DeepSeek。`,
      missing_api_key: `请在宿主配置中填写 ${providerLabel} API 密钥。`,
      host_tool_unavailable: "当前运行宿主缺少对应网页搜索工具导出。",
      extract_unavailable: "当前提供方仅搜索就绪，缺少正文提取入口。",
      not_loaded: "当前运行时尚未加载网页阅读适配器。",
    };
    const liveText = webSearch.loaded
      ? (webSearch.search_ready
        ? `运行时已加载 ${providerLabel}（搜索：${webSearch.search_ready ? "可用" : "不可用"} · 正文提取：${webSearch.extract_ready ? "可用" : "不可用"}）。`
        : `运行时已加载 ${providerLabel}，但宿主工具不可用（${reasonMap[webSearch.missing_reason] || "请检查宿主版本"}）。`)
      : (reasonMap[webSearch.missing_reason] || "运行时尚未加载网页阅读适配器。");
    text("tavily-live", liveText);
    renderEffectBadges(data);
    renderOverviewSummary(data);
    syncVisibility();
  }

  function addChannelAccount(saved = {}) {
    const row = node("fieldset", "channel-account");
    const select = document.createElement("select");
    const options = new Map((current.discovered_channels || []).map((item) => [item.platform, item.adapter]));
    if (saved.platform_instance && !options.has(saved.platform_instance)) {
      options.set(saved.platform_instance, saved.adapter);
    }
    select.append(new Option("选择已登记的平台", ""));
    for (const [platform, adapter] of options) {
      const option = new Option(`${platform} · ${adapter}`, platform);
      option.dataset.adapter = adapter;
      select.append(option);
    }
    select.value = saved.platform_instance || "";
    const field = (label, name, value, type = "text") => {
      const wrapper = node("label", "", label);
      const input = document.createElement("input");
      input.type = type;
      input.name = name;
      if (type === "checkbox") input.checked = Boolean(value);
      else input.value = value || "";
      wrapper.append(input);
      row.append(wrapper);
    };
    const label = node("label", "", "平台实例");
    label.append(select);
    row.append(label);
    field("机器人真实账号", "self_account", saved.self_account);
    field("接收私聊", "allow_private", saved.allow_private, "checkbox");
    field("允许群 ID（逗号分隔）", "groups", saved.groups?.join(", "));
    field("允许主动发送", "active_send", saved.active_send, "checkbox");
    field("可主动发言的群 ID（逗号分隔）", "m4_groups", saved.m4_groups?.join(", "));
    const running = current.channel_accounts?.find((item) => item.platform === saved.platform_instance);
    if (running) {
      row.append(node("p", "description", `${running.registered ? "宿主已登记" : "宿主未登记"} · ${running.loaded ? "配置已加载" : "等待重载"} · ${running.available ? "账号身份匹配" : "账号待验证"} · 送达状态由平台回执决定`));
    }
    const remove = node("button", "secondary mini-btn", "移除此授权");
    remove.type = "button";
    remove.addEventListener("click", () => { row.remove(); controls(); });
    row.append(remove);
    byId("channel_accounts").append(row);
  }

  function readChannelAccounts() {
    return [...byId("channel_accounts").children].map((row) => {
      const select = row.querySelector("select");
      const field = (key) => row.querySelector(`[name="${key}"]`);
      return {
        platform_instance: select.value,
        adapter: select.selectedOptions[0]?.dataset.adapter || "",
        self_account: field("self_account").value.trim(),
        allow_private: field("allow_private").checked,
        groups: field("groups").value.split(",").map((id) => id.trim()).filter(Boolean),
        m4_groups: field("m4_groups").value.split(",").map((id) => id.trim()).filter(Boolean),
        active_send: field("active_send").checked,
      };
    });
  }

  function buildPlatforms(data) {
    byId("channel_accounts").replaceChildren();
    for (const account of data.settings.channel_accounts || []) addChannelAccount(account);
    const list = byId("qq-list");
    list.replaceChildren();
    data.qq.forEach((item, index) => {
      const row = node("li", "", `${index === 0 ? "主账号" : "附加账号"} · ${item.account} · ${item.platform}`);
      const registry = item.registered ? "宿主已登记" : "宿主未登记";
      row.append(node("p", "description", `${registry} · ${item.loaded ? "绑定已加载" : "绑定尚未加载"}`));
      list.append(row);
    });
    const visit = data.bilibili;
    text("bilibili-target", visit?.bvid ? `${visit.bvid} · ${visit.read_only ? "只读模式" : "允许评论"}` : visit ? "已配置 B 站账号 · 无固定访问目标" : "未配置 B 站账号");
    let task = "";
    if (visit?.bvid) {
      task = visit.task ? (taskStates[visit.task.state] || visit.task.state) : "当前无可显示的运行记录";
      if (taskResults[visit.task?.result]) task += ` · ${taskResults[visit.task.result]}`;
    }
    text("bilibili-task", task);
  }

  function render(data) {
    current = data;
    const status = states[data.state] || data.state || "未知";
    notice("state", status, data.state === "ready" ? "good" : data.error ? "error" : "muted");
    text("state-summary", status);
    text("schema", data.schema ?? "尚未读取");
    const configState = data.profile_issue ? "配置不可读" : data.pending ?
      (data.loaded_settings ? "等待重载" : "等待加载") : data.loaded_settings ? "已加载" : "已保存";
    text("profile-state", configState);
    text("qq-summary", data.qq ? `${data.qq.filter((item) => item.registered).length} / ${data.qq.length} 已登记` : "—");
    const issues = [data.error && message(data.error), data.profile_issue && message(data.profile_issue.message)].filter(Boolean);
    if (data.revision && !data.editable) issues.push(message("PROFILE_READ_ONLY"));
    notice("issue", [...new Set(issues)].join(" "), data.error || data.profile_issue ? "error" : "warn");
    byId("settings").hidden = !data.revision;
    if (data.revision) {
      buildModels(data);
      buildFeatures(data);
      buildPlatforms(data);
      const probeEl = byId("model-probe-summary");
      if (probeEl && data.model_probe) {
        const rolesOk = Object.entries(data.model_probe)
          .filter(([, info]) => info.configured)
          .map(([role, info]) => {
            const caps = [];
            if (info.supports_tools) caps.push("工具");
            if (info.supports_vision) caps.push("视觉");
            if (info.supports_audio) caps.push("音频");
            if (info.supports_video) caps.push("视频");
            if (info.supports_prompt_cache) caps.push("缓存");
            return `${roles[role] || role}(${caps.join("/") || "基础"})`;
          });
        probeEl.textContent = rolesOk.length ? `模型能力探测：${rolesOk.join(" · ")}` : "模型能力探测：未检测到已配置模型";
      }
      const cacheEl = byId("prompt-cache-summary");
      if (cacheEl) {
        if (data.prompt_cache_stats) {
          const cs = data.prompt_cache_stats;
          const pct = ((cs.cache_hit_ratio || 0) * 100).toFixed(1);
          cacheEl.textContent = `Prompt Cache 命中：${pct}%（缓存 ${cs.cached_prompt_tokens || 0} / 输入 ${cs.total_prompt_tokens || 0} tokens，近 ${cs.sample_attempts || 0} 次调用）`;
        } else {
          cacheEl.textContent = data.prompt_cache_issue ? "Prompt Cache 统计暂时无法读取，请稍后刷新。" : "";
        }
      }
      renderDbHealth(data);
      filterSettingsByQuery(byId("settings-search")?.value || "");
    }
  }

  function renderDbHealth(data) {
    const healthEl = byId("db-health-summary");
    const checkBtn = byId("check-db-health");
    if (checkBtn) {
      checkBtn.disabled = busy || !["ready", "corrupt"].includes(data?.state);
    }
    if (!healthEl) return;
    const health = data?.db_health;
    if (!health) {
      healthEl.textContent = "数据库健康检查：尚未记录";
      return;
    }
    const labels = { ok: "正常", unchecked: "暂未检查", corrupt: "已确认损坏", disk_low: "磁盘空间不足" };
    const statusText = labels[health.status] || health.status || "未知";
    const parts = [`数据库健康：${statusText}`];
    if (Number.isFinite(health.checked_at)) {
      parts.push(`时间 ${new Date(health.checked_at).toLocaleString("zh-CN")}`);
    }
    if (Number.isFinite(health.elapsed_ms)) {
      parts.push(`耗时 ${health.elapsed_ms} ms`);
    }
    if (health.reason) {
      parts.push(`原因：${health.reason}`);
    }
    healthEl.textContent = parts.join(" · ");
  }

  function applyPresetValues(presetKey) {
    const preset = current?.config_presets?.[presetKey];
    if (!preset || !preset.values) return;
    const memOn = byId("memory_enabled").checked;
    const m4On = byId("m4_enabled").checked;
    const mediaOn = byId("media_full_review_enabled").checked;
    const groupExprOn = byId("group_expression_enabled").checked;
    for (const [key, value] of Object.entries(preset.values)) {
      if (!memOn && ["memory_humanization_enabled", "person_card_enabled", "self_experience_enabled", "memory_drain_enabled"].includes(key)) continue;
      if (!m4On && key === "proactive_circuit_breaker_enabled") continue;
      if (!mediaOn && ["media_chapter_entities_enabled", "media_segment_parallel_tracks_enabled", "media_review_route_mode"].includes(key)) continue;
      if (!groupExprOn && key === "group_expression_auto_candidates_enabled") continue;
      const el = byId(key);
      if (!el) continue;
      if (el.type === "checkbox") {
        el.checked = Boolean(value);
      } else {
        el.value = String(value);
      }
    }
    syncVisibility();
    controls();
    notice("feedback", `已套用预设「${preset.label}」（请确认并点击保存）。`, "muted");
  }

  function filterSettingsByQuery(rawQuery) {
    const form = byId("settings");
    const q = String(rawQuery || "").trim().toLowerCase();
    const rows = form?.querySelectorAll(".feature-row, .subfeature-row, .scene-card, .setting-item") || [];
    let matches = 0;

    for (const row of rows) {
      if (!q) {
        row.hidden = false;
        continue;
      }
      const ctrl = row.querySelector("input, select, textarea");
      const ctrlId = ctrl?.id || "";
      const metaLabel = fields[ctrlId] || "";
      const desc = row.nextElementSibling?.classList?.contains("description") ? row.nextElementSibling.textContent : "";
      const textMatch = `${row.textContent} ${ctrlId} ${metaLabel} ${desc}`.toLowerCase();
      const hit = textMatch.includes(q);
      row.hidden = !hit;
      if (hit) matches += 1;
    }

    form?.classList.toggle("is-searching", Boolean(q));
    window.YingyingPanel?.setSearchMode?.(Boolean(q));
    const banner = byId("search-status-bar");
    if (banner) {
      banner.hidden = !q;
      if (q) {
        text("search-status-text", matches ? `跨分页找到 ${matches} 项匹配「${rawQuery.trim()}」` : `没有找到匹配「${rawQuery.trim()}」的配置项`);
      }
    }

    for (const panel of form?.querySelectorAll("[data-tab-panel]") || []) {
      if (!q) {
        panel.hidden = false;
        for (const card of panel.querySelectorAll(".panel.card")) card.hidden = false;
        continue;
      }
      let panelVisible = false;
      for (const card of panel.querySelectorAll(".panel.card")) {
        const cardRows = [...card.querySelectorAll(".feature-row, .subfeature-row, .scene-card, .setting-item")];
        const hasVisible = cardRows.some((el) => !el.hidden);
        card.hidden = !hasVisible;
        if (hasVisible) panelVisible = true;
      }
      panel.hidden = !panelVisible;
    }
    if (!q) syncVisibility();
  }

  function clearSearch() {
    const search = byId("settings-search");
    if (search) {
      search.value = "";
      filterSettingsByQuery("");
    }
  }

  function syncCascade(changedId) {
    if (changedId === "memory_enabled" && !byId("memory_enabled").checked) {
      byId("memory_extraction_v2_enabled").checked = false;
      byId("memory_recall_relax_enabled").checked = false;
      byId("rolling_summary_enabled").checked = false;
      byId("autonomous_interest_v1_enabled").checked = false;
      byId("autonomous_interest_help_scope").value = "";
      byId("memory_vector_enabled").checked = false;
      byId("memory_humanization_enabled").checked = false;
      byId("person_card_enabled").checked = false;
      byId("self_experience_enabled").checked = false;
      byId("memory_drain_enabled").checked = false;
    }
    if (changedId === "m4_enabled" && !byId("m4_enabled").checked) {
      byId("m4_batch_enabled").checked = false;
      byId("m4_wait_enabled").checked = false;
      byId("proactive_circuit_breaker_enabled").checked = false;
    }
    if (changedId === "qq_emoji_enabled" && !byId("qq_emoji_enabled").checked) {
      byId("qq_semantic_emoji_enabled").checked = false;
    }
    if (changedId === "m4_batch_enabled" && !byId("m4_batch_enabled").checked) {
      byId("m4_wait_enabled").checked = false;
    }
    if (changedId === "multi_segment_delivery_enabled" && !byId("multi_segment_delivery_enabled").checked) {
      byId("casual_bubble_split_enabled").checked = false;
    }
    if (changedId === "m5_enabled" && !byId("m5_enabled").checked) {
      byId("reminder_confirm_card_enabled").checked = false;
    }
    if (changedId === "group_expression_enabled" && !byId("group_expression_enabled").checked) {
      byId("group_expression_auto_candidates_enabled").checked = false;
    }
    if (changedId === "media_full_review_enabled" && !byId("media_full_review_enabled").checked) {
      byId("media_full_review_on_share").checked = false;
      byId("media_review_route_mode").value = "legacy";
      byId("media_chapter_entities_enabled").checked = false;
      byId("media_segment_parallel_tracks_enabled").checked = false;
    }
  }

  function setBannerState(key, ok) {
    for (const el of document.querySelectorAll(`[data-dep-banner="${key}"]`)) {
      el.hidden = Boolean(ok);
    }
  }

  function syncVisibility() {
    const memoryOn = byId("memory_enabled").checked;
    const rollingOn = memoryOn && byId("rolling_summary_enabled").checked;
    const interestOn = memoryOn && byId("autonomous_interest_v1_enabled").checked;
    byId("memory-options").hidden = !memoryOn;
    byId("memory-recall-window-wrap").hidden = !memoryOn || !byId("memory_recall_relax_enabled").checked;

    setBannerState("memory_enabled", memoryOn);
    setBannerState("rolling_summary_enabled", rollingOn);
    setBannerState("autonomous_interest", interestOn);

    for (const id of [
      "memory_vector_enabled", "self_experience_enabled", "memory_drain_enabled",
      "memory_recall_relax_enabled", "memory_recall_window_days",
    ]) {
      byId(id).disabled = !memoryOn;
    }
    for (const id of ["rolling_summary_trigger_messages", "rolling_summary_keep_recent", "rolling_summary_ttl_hours"]) {
      byId(id).disabled = !rollingOn;
    }
    byId("autonomous_interest_help_scope").disabled = !interestOn;

    const m4On = byId("m4_enabled").checked;
    byId("group-options").hidden = !m4On;
    byId("m4-observation-options").hidden = !m4On;
    const batchOn = m4On && byId("m4_batch_enabled").checked;
    byId("m4-wait-params").hidden = !batchOn || !byId("m4_wait_enabled").checked;
    setBannerState("m4_enabled", m4On);
    for (const id of ["m4_batch_window_ms", "m4_batch_max_messages", "m4_background_pending_limit", "m4_wait_enabled", "m4_wait_max_ms"]) {
      byId(id).disabled = !batchOn;
    }
    byId("proactive_circuit_breaker_enabled").disabled = !m4On;

    const m5On = byId("m5_enabled").checked;
    const reminderCardOn = m5On && byId("reminder_confirm_card_enabled").checked;
    byId("m5-options").hidden = !m5On;
    setBannerState("reminder_card", reminderCardOn);
    byId("reminder_draft_ttl_ms").disabled = !reminderCardOn;

    const mediaOn = byId("media_full_review_enabled").checked;
    byId("media-full-review-options").hidden = !mediaOn;
    setBannerState("media_full_review_enabled", mediaOn);
    byId("media_chapter_entities_enabled").disabled = !mediaOn;
    byId("media_segment_parallel_tracks_enabled").disabled = !mediaOn;

    const multiSegOn = byId("multi_segment_delivery_enabled").checked;
    byId("casual-bubble-options").hidden = !multiSegOn;
    byId("casual-bubble-params").hidden = !multiSegOn || !byId("casual_bubble_split_enabled").checked;
    byId("typing-delay-options").hidden = !byId("typing_simulation_enabled").checked;
    byId("qq-quote-options").hidden = !byId("qq_quote_enabled").checked;
    byId("qq-emoji-options").hidden = !byId("qq_emoji_enabled").checked;

    byId("link-preread-options").hidden = !byId("link_preread_enabled").checked;
    byId("autonomous-share-gated-options").hidden = byId("autonomous_share_mode").value !== "gated";
    byId("group-expression-options").hidden = !byId("group_expression_enabled").checked;
  }

  function changes() {
    const patch = { revision: current.revision };
    const models = {};
    for (const [role, { source, input }] of modelRows) {
      const saved = current.models[role];
      const model = input.value.trim();
      if (source.value !== (saved?.source || "") || (source.value && model !== saved?.model)) {
        models[role] = source.value || role === "text" ? { source: source.value, model } : null;
      }
    }
    if (Object.keys(models).length) patch.models = models;

    const settings = {};
    for (const key of Object.keys(switches)) settings[key] = byId(key).checked;
    const rawLimit = String(byId("memory_maintenance_limit").value ?? "").trim();
    settings.memory_maintenance_limit = settings.memory_enabled ? (rawLimit === "" ? null : Number(rawLimit)) : 0;
    if (settings.m4_enabled) {
      const accounts = qqGroupAccounts(current);
      const selections = [];
      for (const row of byId("m4_groups").querySelectorAll("[data-account-index]")) {
        const account = accounts[Number(row.dataset.accountIndex)];
        const groups = [...row.querySelectorAll(":checked")].map((input) => input.value);
        if (groups.length !== account.m4_groups.length || groups.some((group) => !account.m4_groups.includes(group))) {
          selections.push({ platform_instance: account.platform, self_account: account.account, m4_groups: groups });
        }
      }
      if (selections.length) patch.qq_m4_groups = selections;
    }
    for (const key of Object.keys(tools)) settings[key] = String(byId(key).value ?? "").trim() || null;

    for (const key of BOOLEAN_EXTRA_FIELDS) settings[key] = byId(key).checked;
    for (const key of INTEGER_FIELDS) {
      const raw = String(byId(key).value ?? "").trim();
      settings[key] = raw === "" ? null : Number(raw);
    }
    for (const key of SELECT_FIELDS) settings[key] = byId(key).value;
    for (const key of OPTIONAL_STRING_FIELDS) settings[key] = String(byId(key).value ?? "").trim() || null;
    for (const key of SCOPE_LIST_FIELDS) settings[key] = parseScopeList(byId(key).value);

    for (const [key, value] of Object.entries(settings)) {
      const previous = current.settings[key];
      let same;
      if (SCOPE_LIST_FIELDS.includes(key)) {
        same = sameStringList(value, previous);
      } else {
        same = value === previous;
      }
      if (!same) patch[key] = value;
    }

    const savedScenes = current.settings.scene_prompts || {};
    const scenePatch = {};
    for (const scene of SCENE_KEYS) {
      const prev = Object.hasOwn(savedScenes, scene) ? savedScenes[scene] : null;
      const raw = byId(`scene_prompts.${scene}`).value;
      if (raw === "") {
        if (prev !== null && prev !== undefined) scenePatch[scene] = null;
      } else if (raw !== (prev ?? "")) {
        scenePatch[scene] = raw;
      }
    }
    if (Object.keys(scenePatch).length) patch.scene_prompts = scenePatch;
    const accounts = readChannelAccounts();
    if (JSON.stringify(accounts) !== JSON.stringify(current.settings.channel_accounts || [])) {
      patch.channel_accounts = accounts;
    }

    return patch;
  }

  function controls() {
    const editable = Boolean(current?.editable && !busy);
    byId("edit-fields").disabled = !editable;
    byId("channel-editor").disabled = !editable;
    byId("refresh").disabled = busy;
    for (const btn of document.querySelectorAll("[data-preset]")) {
      btn.disabled = !editable;
    }
    const patchKeys = current?.revision ? Object.keys(changes()).filter((k) => k !== "revision") : [];
    const dirty = editable && patchKeys.length > 0;
    byId("save").disabled = !dirty;
    byId("discard").hidden = !dirty;
    window.YingyingPanel?.setSettingsDirty?.(dirty);

    const hotSet = new Set(Array.isArray(current?.config_hot_fields) ? current.config_hot_fields : []);
    const summaryEl = byId("dirty-summary");
    if (summaryEl) {
      summaryEl.hidden = !dirty;
      if (dirty) {
        const allHot = patchKeys.every((key) => hotSet.has(key));
        summaryEl.textContent = allHot
          ? `${patchKeys.length} 项待保存 · 保存即热生效`
          : `${patchKeys.length} 项待保存 · 含冷配置（保存后需重载）`;
      }
    }

    for (const btn of document.querySelectorAll("[data-tab]")) {
      const tabFields = TAB_FIELDS[btn.dataset.tab] || [];
      const dot = btn.querySelector(".nav-dot");
      if (dot) dot.hidden = !(dirty && patchKeys.some((key) => tabFields.includes(key)));
    }
  }

  async function refresh() {
    if (current?.editable && Object.keys(changes()).length > 1) {
      notice("feedback", "有尚未保存的编辑。保存或撤回编辑后可刷新状态。", "warn");
      return;
    }
    busy = true;
    controls();
    try {
      bridge = window.AstrBotPluginView;
      if (!bridge || window.parent === window) {
        notice("state", "未连接宿主", "muted");
        text("state-summary", "未连接宿主");
        notice("issue", "请从 AstrBot 插件管理打开盈盈面板。", "warn");
        return;
      }
      await bridge.ready();
      render(await bridge.apiGet("settings"));
      notice("feedback", "", "muted");
    } catch {
      notice("issue", "读取插件配置失败。请确认插件已启用后刷新。", "error");
      if (!current) {
        notice("state", "读取失败", "error");
        text("state-summary", "读取失败");
      }
    } finally {
      busy = false;
      controls();
    }
  }

  async function loadDiagnostics() {
    const out = byId("diagnostics-output");
    const btn = byId("load-diagnostics");
    if (!bridge || !out) return;
    if (btn) btn.disabled = true;
    out.replaceChildren(node("p", "description", "正在生成只读诊断报告…"));
    try {
      const res = await bridge.apiGet("diagnostics");
      const report = res?.report;
      if (!report) {
        out.replaceChildren(node("p", "description", res?.issue ? `暂无法生成：${res.issue}` : "当前运行态尚不可读取诊断报告。"));
        return;
      }
      const nodes = [];
      for (const item of report.findings || []) {
        const box = node("div", "diag-item", "");
        const head = node("div", "diag-item-head", "");
        head.append(node("strong", "", item.phenomenon || "诊断项"));
        const b = node("span", "badge", item.severity === "error" ? "告警" : item.severity === "warn" ? "注意" : "正常");
        b.dataset.tone = item.severity === "error" ? "error" : item.severity === "warn" ? "warn" : "good";
        head.append(b);
        box.append(head);
        if (item.evidence) box.append(node("p", "description", `账本证据：${item.evidence}`));
        if (item.suggestion) box.append(node("p", "description", `建议调整：${item.suggestion}`));
        nodes.push(box);
      }
      if (report.text) {
        nodes.push(node("pre", "diag-text-pre", report.text));
      }
      out.replaceChildren(...nodes);
    } catch (error) {
      out.replaceChildren(node("p", "description", `诊断拉取失败：${message(error?.message)}`));
    } finally {
      if (btn) btn.disabled = false;
    }
  }

  async function loadLogs() {
    const out = byId("logs-output");
    const btn = byId("load-logs");
    if (!bridge || !out) return;
    if (btn) btn.disabled = true;
    out.replaceChildren(node("p", "description", "正在读取内存日志…"));
    try {
      const params = { limit: "80" };
      const level = byId("log-level")?.value;
      const keyword = byId("log-keyword")?.value.trim();
      if (level) params.level = level;
      if (keyword) params.keyword = keyword;
      const res = await bridge.apiGet("logs", params);
      const items = Array.isArray(res?.items) ? res.items : [];
      if (!items.length) {
        out.replaceChildren(node("p", "description", `当前筛选下暂无日志（缓冲总计 ${res?.total ?? 0} / ${res?.capacity ?? 0}）。`));
        return;
      }
      const rows = items.map((entry) => {
        const box = node("div", "log-entry", "");
        const head = node("div", "log-entry-head", "");
        const timeStr = Number.isFinite(entry.timestamp_ms) ? new Date(entry.timestamp_ms).toLocaleTimeString("zh-CN", { hour12: false }) : "—";
        head.append(node("strong", "", `${timeStr} · ${entry.source || "core"}${entry.code ? ` · ${entry.code}` : ""}`));
        const b = node("span", "badge", entry.level || "INFO");
        b.dataset.tone = entry.level === "ERROR" ? "error" : entry.level === "WARN" ? "warn" : "muted";
        head.append(b);
        box.append(head, node("p", "", entry.message || ""));
        if (entry.scope) box.append(node("p", "description", `Scope: ${entry.scope}`));
        return box;
      });
      out.replaceChildren(...rows);
    } catch (error) {
      out.replaceChildren(node("p", "description", `日志读取失败：${message(error?.message)}`));
    } finally {
      if (btn) btn.disabled = false;
    }
  }

  byId("clear-search")?.addEventListener("click", () => {
    clearSearch();
    byId("settings-search")?.focus();
  });

  byId("discard").addEventListener("click", () => {
    render(current);
    notice("feedback", "已撤回本页编辑。", "muted");
    controls();
  });

  const onFieldEdit = (event) => {
    syncCascade(event.target?.id);
    syncVisibility();
    controls();
  };
  byId("settings").addEventListener("input", onFieldEdit);
  byId("settings").addEventListener("change", onFieldEdit);
  byId("settings").addEventListener("click", (event) => {
    const jumpBtn = event.target.closest("[data-jump-tab]");
    if (jumpBtn) {
      clearSearch();
      window.YingyingPanel?.setActiveTab?.(jumpBtn.dataset.jumpTab);
      return;
    }
    const presetBtn = event.target.closest("[data-preset]");
    if (presetBtn) {
      applyPresetValues(presetBtn.dataset.preset);
      return;
    }
    const btn = event.target.closest("[data-reset-scene]");
    if (!btn) return;
    const scene = btn.dataset.resetScene;
    if (!SCENE_KEYS.includes(scene)) return;
    const textarea = byId(`scene_prompts.${scene}`);
    if (textarea) {
      textarea.value = "";
      syncVisibility();
      controls();
    }
  });
  byId("settings-search")?.addEventListener("input", (event) => {
    filterSettingsByQuery(event.target.value);
  });

  byId("add-channel-account").addEventListener("click", () => { addChannelAccount(); controls(); });
  byId("load-diagnostics")?.addEventListener("click", loadDiagnostics);
  byId("load-logs")?.addEventListener("click", loadLogs);
  byId("check-db-health")?.addEventListener("click", async () => {
    const btn = byId("check-db-health");
    if (btn) btn.disabled = true;
    notice("feedback", "正在只读线程检查数据库完整性…", "muted");
    try {
      const res = await bridge.apiPost("db_health/check", {});
      renderDbHealth({ ...current, ...res });
      const h = res?.db_health;
      notice(
        "feedback",
        h?.status === "corrupt"
          ? `数据库检查失败：${h.reason || "DB_CORRUPT_READ_ONLY"}`
          : h?.status === "unchecked"
          ? `数据库检查暂未完成（${h.reason || "延后"}），已保持运行。`
          : `数据库完整性检查完成（${h?.elapsed_ms ?? 0} ms）。`,
        h?.status === "corrupt" ? "error" : h?.status === "unchecked" ? "warn" : "good",
      );
    } catch (error) {
      notice("feedback", message(error.message), "error");
    } finally {
      controls();
      if (btn) btn.disabled = busy || !["ready", "corrupt"].includes(current?.state);
    }
  });
  byId("settings").addEventListener("submit", async (event) => {
    event.preventDefault();
    if (byId("save").disabled) return;
    const patch = changes();
    busy = true;
    controls();
    notice("feedback", "正在保存…", "muted");
    try {
      render(await bridge.apiPost("settings", patch));
      const outcome = current.hot_reload?.applied
        ? "已保存并原子热生效（无需重载插件）。"
        : current.pending
        ? (current.loaded_settings ? "已保存，请重载插件使配置生效。" : "已保存，将在核心启动时加载。")
        : "已保存。";
      notice("feedback", outcome, "good");
    } catch (error) {
      notice("feedback", message(error.message), "error");
    } finally {
      busy = false;
      controls();
    }
  });

  if (window.YingyingPanel?.registerModule) {
    window.YingyingPanel.registerModule("settings", { refresh, clearSearch });
  } else {
    byId("refresh")?.addEventListener("click", refresh);
    window.addEventListener("DOMContentLoaded", refresh);
  }
})();
