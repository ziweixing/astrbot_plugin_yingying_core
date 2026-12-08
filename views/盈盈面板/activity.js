"use strict";

const byId = (id) => document.getElementById(id);
const dateFormat = new Intl.DateTimeFormat("zh-CN", {
  year: "numeric", month: "2-digit", day: "2-digit",
  hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23",
});
const refreshInterval = 15000;
const ledgerIssues = {
  ACTIVITY_LEDGER_BUSY: ["行动账本正忙，请稍后刷新。", "warn"],
  ACTIVITY_LEDGER_TIMEOUT: ["行动账本读取超时，请稍后刷新。", "warn"],
  ACTIVITY_LEDGER_INVALIDATED: ["读取期间盈盈的运行状态或账本访问条件已变更，请重新刷新。", "warn"],
  ACTIVITY_LEDGER_UNAVAILABLE: ["行动账本暂时无法读取，请稍后刷新。", "error"],
};
const origins = {
  desire: "自行发起", configured: "配置触发", user_request: "用户请求", commitment: "承诺",
};
const capabilities = { native_kb_explore: "知识库探索", web_explore: "网页探索", story_write: "自主创作", bilibili_visit: "B 站访问", media_review: "媒体深看" };
const interests = {
  spark: "初起", later: "待复查", ready: "准备探索", active: "探索中",
  satisfied: "已满足", avoid: "决定回避", faded: "已淡去",
};
const tasks = {
  proposed: "已提出", ready: "待执行", running: "执行中", verifying: "核实中",
  succeeded: "已完成", blocked_policy: "权限受限", blocked_budget: "预算受限",
  awaiting_approval: "待批准", blocked_external: "等待外部条件", uncertain: "结果待确认",
  failed: "失败", cancelling: "正在取消", cancelled: "已取消", expired: "已过期",
};
const opportunityStates = { pending: "待检查", claimed: "检查中", completed: "已检查", cancelled: "已取消", failed: "检查失败", expired: "已过期" };
const outcomes = { keep: "已保留观察", keep_read_only: "已保留观察（只读）", keep_frames_unavailable: "画面不可用，已保留可读材料", comment: "选择发表评论" };
const candidateStates = { pending: "待决定是否分享", queued: "已安排分享", later: "稍后决定", retained: "已保留", offered: "已提出分享" };
const deliveryStates = {
  proposed: "已提出发送", generated: "消息已生成", queued: "待发送", submitted: "已提交发送",
  confirmed: "发送已确认", uncertain: "发送结果待确认", failed: "发送失败",
  suppressed: "发送已抑制", stale: "发送已失效",
};
const turnOutcomes = {
  queued: "待发送", pending: "待处理", submitted: "已提交发送", confirmed: "投递已确认",
  uncertain: "投递结果未知", stale: "投递已失效", send_failed: "发送失败",
  rate_limited: "触发限流", model_failed: "模型调用失败", source_revoked: "来源已撤销",
  not_applied: "平台明确未发", no_content: "未生成可发送内容",
  proactive_silent: "本轮未发言", direct_silent: "本轮未发言", waiting: "等待后续消息",
  cancelled: "已取消", superseded: "已被其他回合取代", batch_merged: "已合入消息批次",
  wait_merged: "已合入等待作业", expired: "回合已过期", skipped: "本轮已跳过",
};
const turnJobStates = {
  pending: "作业待处理", claimed: "作业处理中", completed: "作业已结束，结果未记录",
  cancelled: "作业已取消", failed: "作业失败", expired: "作业已过期",
};
const legacyMergedOutcomes = { BATCH_COALESCED: "batch_merged", WAIT_TRIGGER_MERGED: "wait_merged" };
const turnEntryKinds = {
  direct_at: "直接 @", direct_reply: "引用盈盈发言", direct_name: "直接呼名",
  direct: "定向消息", continuation: "接续对话", ordinary: "普通群消息", wait_recheck: "等待复判",
};
const turnDecisions = { speak: "选择发言", silent: "看后沉默", wait: "选择等待" };
const turnReceiptKinds = {
  submitted: "已提交发送", confirmed: "投递已确认", unknown: "投递结果未知",
  not_applied: "平台明确未发", read: "已读",
};
const sourceKinds = {
  message: "聊天消息", service_notification: "服务通知", tool_result: "任务结果", story_revision: "作品版本",
  knowledge_exploration: "知识库探索记录", web_exploration: "网页探索记录",
};
const helpRequestKinds = {
  question: "提问求助", material_request: "索要材料", capability_suggestion: "能力建议",
};
const helpRequestStates = {
  pending_send: "待主动发送", deferred_for_next_chat: "待下次私聊提出", submitted: "已提交发送",
  delivered: "已送达等待回复", answered: "已收到答复", resolved: "已接回兴趣",
  cancelled: "已取消", source_invalidated: "来源已失效",
};
const resultEffects = {
  satisfied: "兴趣已满足", paused: "暂放一边", continued: "继续跟进",
  question_changed: "问题已更新", faded: "已淡去", no_change: "暂无变化",
};
const preferenceStatuses = {
  forming: "酝酿中", active: "已形成", paused: "已暂停",
  retired: "已退场", source_invalidated: "来源已失效",
};
const mediaReviewStates = {
  queued: "排队中", running: "正在看", paused: "已暂停", complete: "完整看完",
  partial: "部分完成", failed: "失败", cancelled: "已取消", source_invalidated: "来源已失效",
};
const runtimeStates = {
  disabled: ["核心已禁用", "muted", "启用核心后，这里会显示运行中的行动记录。"],
  idle: ["核心尚未就绪", "warn", "核心就绪后可读取行动账本。"],
  starting: ["核心启动中", "warn", "正在等待核心加载行动账本。"],
  failed: ["核心启动失败", "error", "可以在「总览与预设」或「系统与排障」查看核心的启动状态。"],
  corrupt: ["数据库只读保护", "error", "检测到 SQLite 完整性异常，已拦截写入以保护账本。"],
  read_only: ["只读诊断模式", "warn", "账本当前被其他进程占用，仅支持只读观察。"],
  superseded: ["已由新实例接管", "warn", "当前页面连接的是已被重载接管的旧实例。"],
  ready: ["核心已就绪", "good", ""],
};
let snapshot = null;
let refreshing = false;
let timer;

function label(mapping, key, fallback = "状态待识别") {
  return Object.hasOwn(mapping, key) ? mapping[key] : fallback;
}

function text(tag, value, className) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  node.textContent = value;
  return node;
}

function formattedTime(value) {
  return Number.isFinite(value) ? dateFormat.format(value) : "—";
}

function tone(state) {
  if (state === "failed") return "error";
  if (
    state === "uncertain"
    || state?.startsWith("blocked_")
    || ["pending_send", "deferred_for_next_chat", "delivered", "forming", "paused", "queued", "partial"].includes(state)
  ) return "warn";
  if (["ready", "active", "running", "claimed", "satisfied", "completed", "complete", "succeeded", "answered", "resolved", "continued", "question_changed"].includes(state)) return "good";
  return "muted";
}

function badge(value, state) {
  const node = text("span", value, "badge");
  node.dataset.tone = tone(state);
  return node;
}

function notice(value, kind = "muted") {
  const node = byId("notice");
  if (!node) return;
  node.textContent = value;
  node.dataset.tone = kind;
  node.hidden = !value;
}

function setBadgeCount(id, count) {
  const el = byId(id);
  if (!el) return;
  el.textContent = String(count);
  el.hidden = !count;
}

function details(rows, key) {
  const element = document.createElement("details");
  element.className = "detail";
  element.dataset.key = key;
  element.append(text("summary", "查看记录线索"));
  for (const [name, value] of rows) {
    if (value) element.append(text("p", `${name} ${value}`));
  }
  return element;
}

function taskRow(task) {
  const row = document.createElement("li");
  const entry = document.createElement("article");
  entry.className = "task";
  const kind = label(capabilities, task.capability, "任务");
  const header = document.createElement("div");
  header.className = "row-head";
  header.append(text("h3", task.title || kind), badge(label(tasks, task.state), task.state));
  entry.append(header, text("p", [label(origins, task.origin, "其他来源"), task.title && kind, formattedTime(task.updated_at)].filter(Boolean).join(" · "), "task-meta"));
  const result = [outcomes[task.outcome] || (task.result_id && "已保存结果"),
    task.share_state && candidateStates[task.share_state], task.delivery_state && deliveryStates[task.delivery_state]].filter(Boolean);
  if (result.length) entry.append(text("p", result.join(" · "), "task-result"));
  entry.append(details([["任务 ID", task.id], ["兴趣 ID", task.interest_id], ["结果材料 ID", task.result_id], ["状态代码", task.reason_code]], `task:${task.id}`));
  row.append(entry);
  return row;
}

function interestRow(interest) {
  const row = document.createElement("li");
  const header = document.createElement("div");
  header.className = "row-head";
  const hasReviewTime = Number.isFinite(interest.next_review_at);
  const status = interest.state === "later" && !hasReviewTime ? "等待新线索" : label(interests, interest.state);
  header.append(text("h3", interest.title || "未命名兴趣"), badge(status, interest.state));
  const source = interest.source;
  const provenance = source ? label(sourceKinds, source.kind, "关联材料") : interest.origin === "exploratory" ? "探索形成" : "材料形成";
  const review = interest.state === "later" && hasReviewTime ? `计划复查 ${formattedTime(interest.next_review_at)}` : "";
  row.append(header, text("p", [`${provenance} · ${formattedTime(interest.updated_at)}`, review].filter(Boolean).join(" · "), "row-meta"));
  row.append(details([["兴趣 ID", interest.id], ["材料 ID", source?.id], ["材料时间", source && formattedTime(source.at)], ["状态代码", interest.reason_code]], `interest:${interest.id}`));
  return row;
}

function handoffRow(item) {
  const row = document.createElement("li");
  const kinds = {private: "备用私聊", group_reply: "群聊续答", group_reminder: "群内提醒"};
  row.append(text("h3", item.scope), text("p", `原答复 ${label(deliveryStates, item.origin_state)} · ${formattedTime(item.created_at)}`, "row-meta"));
  for (const path of item.paths) {
    const receipt = path.receipt ? ` · 回执 ${path.receipt}` : "";
    row.append(text("p", `${label(kinds, path.kind)} · ${path.target_scope} · ${label(deliveryStates, path.state)}${receipt}`, "row-meta"));
  }
  row.append(details([["状态", item.state], ["原因码", item.reason_code], ["接续条件", item.paths[0]?.origin_condition]], `handoff:${item.id}`));
  return row;
}

function opportunityRow(item) {
  const row = document.createElement("li");
  const header = document.createElement("div");
  header.className = "row-head";
  header.append(text("h3", label(sourceKinds, item.source_kind, "新材料")), badge(label(opportunityStates, item.state), item.state));
  const waiting = item.state === "pending" || item.state === "claimed";
  row.append(header, text("p", waiting ? `计划检查 ${formattedTime(item.due_at)}` : `更新于 ${formattedTime(item.updated_at)}`, "row-meta"));
  row.append(details([["机会 ID", item.id], ["材料 ID", item.source_id], ["材料时间", formattedTime(item.source_at)], ["状态代码", item.reason_code]], `opportunity:${item.id}`));
  return row;
}

function workRow(work) {
  const row = document.createElement("li");
  const header = document.createElement("div");
  header.className = "row-head";
  header.append(text("h3", work.title || "未命名作品"), badge(`第 ${work.version} 版`, "succeeded"));
  row.append(header, text("p", `写于 ${formattedTime(work.created_at)} · 正文 ${work.body_chars} 字${work.progress ? " · " + work.progress : ""}`, "row-meta"));
  const body = document.createElement("details");
  body.className = "detail";
  body.dataset.key = `work:${work.work_id}`;
  body.append(text("summary", "展开正文"));
  const content = document.createElement("p");
  content.style.whiteSpace = "pre-wrap";
  content.textContent = work.body || "";
  body.append(content);
  if (work.body_chars > (work.body || "").length) {
    body.append(text("p", `正文较长，仅显示前 ${(work.body || "").length} 字，完整内容共 ${work.body_chars} 字。`, "hint"));
  }
  row.append(body);
  return row;
}

function helpRequestRow(item) {
  const row = document.createElement("li");
  const header = document.createElement("div");
  header.className = "row-head";
  const questionTitle = item.question_text || (item.state === "source_invalidated" ? "（来源已失效）" : "未记录求助内容");
  header.append(text("h3", questionTitle), badge(label(helpRequestStates, item.state), item.state));
  const metaParts = [
    label(helpRequestKinds, item.request_kind, "求助"),
    item.capability_hint && `需要能力 ${item.capability_hint}`,
    formattedTime(item.updated_at),
  ].filter(Boolean);
  row.append(header, text("p", metaParts.join(" · "), "row-meta"));
  if (item.reply_summary) {
    row.append(text("p", `收到答复：${item.reply_summary}`, "task-result"));
  }
  row.append(details([
    ["求助 ID", item.id],
    ["兴趣 ID", item.desire_id],
    ["目标私聊", item.target_scope],
    ["发言 ID", item.speech_id],
    ["答复材料 ID", item.reply_evidence_id],
  ], `help:${item.id}`));
  return row;
}

function resultReturnRow(item) {
  const row = document.createElement("li");
  const header = document.createElement("div");
  header.className = "row-head";
  header.append(
    text("h3", item.experience_summary || "探索结果回流"),
    badge(label(resultEffects, item.interest_effect, item.interest_effect || "已回流"), item.interest_effect || "active"),
  );
  const metaParts = [
    item.updated_question && `新问题：${item.updated_question}`,
    formattedTime(item.created_at),
  ].filter(Boolean);
  row.append(header, text("p", metaParts.join(" · "), "row-meta"));
  if (item.revisable_view) {
    row.append(text("p", `可修正看法：${item.revisable_view}`, "task-result"));
  }
  row.append(details([
    ["回流 ID", item.id],
    ["兴趣 ID", item.desire_id],
    ["任务 ID", item.task_id],
    ["求助 ID", item.help_request_id],
    ["材料 ID", item.evidence_id],
    ["投影 ID", item.projection_id],
  ], `result:${item.id}`));
  return row;
}

function preferenceRow(item) {
  const row = document.createElement("li");
  const header = document.createElement("div");
  header.className = "row-head";
  header.append(text("h3", item.topic_key || "长期偏好"), badge(label(preferenceStatuses, item.status), item.status));
  const statementText = item.statement || (item.status === "source_invalidated" ? "（来源已失效）" : "");
  if (statementText) {
    row.append(header, text("p", statementText, "task-result"));
  } else {
    row.append(header);
  }
  const supportNotes = (item.support_revisits || [])
    .map((rev) => rev.note || rev.question || rev.id)
    .filter(Boolean)
    .slice(0, 3);
  row.append(
    text(
      "p",
      [
        `选择 ${item.distinct_choices ?? 0} 次`,
        `独立来源 ${item.distinct_sources ?? 0} 个`,
        `跨 ${item.distinct_days ?? 0} 天`,
        supportNotes.length && `来自回访：${supportNotes.join(" / ")}`,
        formattedTime(item.updated_at),
      ].filter(Boolean).join(" · "),
      "row-meta",
    ),
  );
  row.append(details([
    ["偏好 ID", item.id],
    ["版本", Number.isFinite(item.revision) ? `v${item.revision}` : ""],
    ["作用域", item.scope],
    ["关联兴趣 ID", item.desire_id],
    ["支持回访 ID", (item.support_revisit_ids || []).join("、")],
    ["状态代码", item.reason_code],
  ], `pref:${item.id}`));
  return row;
}

function preferenceHistoryRow(item) {
  const row = document.createElement("li");
  const header = document.createElement("div");
  header.className = "row-head";
  const fromLabel = item.from_status ? label(preferenceStatuses, item.from_status, item.from_status) : "新建";
  const toLabel = label(preferenceStatuses, item.to_status, item.to_status);
  const versionText = Number.isFinite(item.revision) ? ` · v${item.revision}` : "";
  header.append(
    text("h3", `${item.topic_key || item.preference_id}${versionText}`),
    badge(`${fromLabel} -> ${toLabel}`, item.to_status),
  );
  row.append(header);
  if (item.statement) {
    row.append(text("p", item.statement, "task-result"));
  }
  const metaParts = [
    item.trigger_revisit_summary && `改变自回访：${item.trigger_revisit_summary}`,
    item.reason_code && `原因 ${item.reason_code}`,
    formattedTime(item.created_at),
  ].filter(Boolean);
  row.append(text("p", metaParts.join(" · "), "row-meta"));
  row.append(details([
    ["变更 ID", item.id],
    ["偏好 ID", item.preference_id],
    ["版本", Number.isFinite(item.revision) ? `v${item.revision}` : ""],
    ["触发回访 ID", item.trigger_revisit_id],
    ["原因代码", item.reason_code],
  ], `pref-hist:${item.id}`));
  return row;
}

function mediaTrackSummary(coverage) {
  const tracks = coverage?.tracks;
  if (!tracks) return "";
  const names = { video: "画面", audio: "声音", dialogue: "台词" };
  const parts = [];
  for (const key of ["video", "audio", "dialogue"]) {
    const info = tracks[key];
    if (!info) continue;
    const lbl = names[key];
    if (info.status === "not_applicable") {
      parts.push(`${lbl}不适用`);
    } else if (info.status === "unknown") {
      parts.push(`${lbl}未知`);
    } else if ((info.gaps_ms || []).length) {
      parts.push(`${lbl}有缺口`);
    } else {
      parts.push(`${lbl}已覆盖`);
    }
  }
  return parts.join(" / ");
}

function mediaReviewRow(item) {
  const row = document.createElement("li");
  const header = document.createElement("div");
  header.className = "row-head";
  const titleText = item.request_text ? `${item.media_key || "长媒体"} · ${item.request_text}` : (item.media_key || "长媒体审阅");
  header.append(text("h3", titleText), badge(label(mediaReviewStates, item.status), item.status));
  const platformName = item.media_platform === "bilibili" ? "B 站" : "QQ 媒体";
  const trackInfo = mediaTrackSummary(item.coverage);
  const routeNames = { frames: "多原帧", contact_sheet: "编号拼图", video_clip: "原生短片" };
  const routeList = (item.attempted_routes || []).map((r) => routeNames[r] || r).filter(Boolean);
  const routeText = routeList.length ? `路线 ${routeList.join("/")}` : "";
  const suppText = item.supplemental_count > 0 ? `补看 ${item.supplemental_count} 次` : "";
  const metaParts = [
    platformName,
    `分段 ${item.completed_segments ?? 0}/${item.total_segments ?? 0}`,
    Number.isFinite(item.duration_ms) && item.duration_ms > 0 ? `时长 ${(item.duration_ms / 1000).toFixed(1)}s` : "",
    trackInfo,
    routeText,
    suppText,
    formattedTime(item.updated_at),
  ].filter(Boolean);
  row.append(header, text("p", metaParts.join(" · "), "row-meta"));
  const resultParts = [item.status_text, item.synthesis_summary, item.next_step && `下一步：${item.next_step}`].filter(Boolean);
  if (resultParts.length) {
    row.append(text("p", resultParts.join(" — "), "task-result"));
  }
  row.append(details([
    ["审阅 ID", item.id],
    ["作用域", item.scope],
    ["来源材料 ID", item.source_evidence_id],
    ["关联兴趣 ID", item.desire_id],
    ["已试路线", routeList.join(" / ")],
    ["阻塞原因", item.blocking_reason],
    ["状态代码", item.reason_code],
    ["通知发言 ID", item.notified_speech_id],
  ], `media-review:${item.id}`));
  return row;
}

function turnWaterfallRow(wf) {
  const { ingress, batch_sampling: batch, decision_and_model: model, delivery } = wf.stages || {};
  const calls = model?.model_calls || [];
  const receipts = delivery?.receipts || [];
  const segments = delivery?.segments || [];
  const hasOtherDelivery = segments.some(({ state }) => ["submitted", "confirmed", "uncertain"].includes(state))
    || (delivery?.segment_count > 1 && receipts.some(({ kind }) => ["submitted", "confirmed", "unknown", "read"].includes(kind)));
  const rejection = receipts.some(({ kind }) => kind === "not_applied")
    ? (hasOtherDelivery ? "部分分段明确未发" : turnReceiptKinds.not_applied)
    : "";
  const deliveryStatus = rejection || label(deliveryStates, delivery?.state, "未记录");
  const legacyOutcome = batch?.member_role === "merged" ? "batch_merged" : label(legacyMergedOutcomes, wf.reason_code, "");
  const jobStatus = label(turnJobStates, wf.job_state, "结果未记录");
  const outcome = rejection || label(turnOutcomes, wf.outcome ?? legacyOutcome, label(deliveryStates, delivery?.state, jobStatus));

  const row = document.createElement("li");
  const article = document.createElement("article");
  article.className = "task";
  const kind = wf.job_kind === "proactive" ? "主动" : wf.scope?.split("/")[2] === "group" ? "群聊" : "直聊";
  const entryKind = label(turnEntryKinds, ingress?.entry_kind, ingress?.directed === true ? "定向消息" : "未记录");
  const memberRole = label({ anchor: "批次锚点", merged: "合入成员" }, batch?.member_role, "");
  const decision = label(turnDecisions, model?.decision, "未记录");
  const meta = [
    Number.isFinite(ingress?.occurred_at) && formattedTime(ingress.occurred_at),
    `入口 ${entryKind}`,
    batch?.batch_id != null && `批次号 ${batch.batch_id}`,
    memberRole,
    batch?.batch_job_id != null && `批次作业号 ${batch.batch_job_id}`,
    batch?.wait_job_id != null && `等待作业号 ${batch.wait_job_id}`,
    batch?.gate_reason && `门控 ${batch.gate_reason}`,
    `决策 ${decision}`,
    `模型调用 ${calls.length} 次`,
    `投递 ${deliveryStatus}`,
  ].filter(Boolean).join(" · ");
  article.append(text("strong", [kind, wf.scope, outcome].filter(Boolean).join(" · ")));
  article.append(text("p", meta, "description task-meta"));

  const duration = (ms) => Number.isFinite(ms) ? `${ms} ms` : "";
  const cacheHitRatio = snapshot.prompt_cache_stats?.cache_hit_ratio;
  const members = batch?.member_role === "anchor" ? batch.members || [] : [];
  article.append(details([
    ["作业", wf.job_id],
    ["作业状态", wf.job_state],
    ["原因码", wf.reason_code || "无"],
    ["入站证据号", ingress?.evidence_id],
    ["入站消息号", ingress?.external_id],
    ["入站序号", ingress?.ingest_seq?.toString()],
    ["批次状态", batch?.batch_state],
    ["消息数", batch?.message_count?.toString()],
    ...members.map(({ evidence_id, external_id, ingest_seq }) => ["已记录成员", [
      Number.isFinite(ingest_seq) && `序号 ${ingest_seq}`,
      evidence_id != null && `证据号 ${evidence_id}`,
      external_id != null && `消息号 ${external_id}`,
    ].filter(Boolean).join(" · ")]),
    ["入站至首次模型调用", duration(model?.queue_ms)],
    ...calls.map((call, index) => [`第 ${index + 1} 次模型调用耗时`, duration(call.duration_ms)]),
    ["审计路由", (model?.routing_audits || []).join(", ") || "常规"],
    ["全局缓存命中率", Number.isFinite(cacheHitRatio) ? `${(cacheHitRatio * 100).toFixed(1)}%` : "—"],
    ["分段模式", delivery?.split_mode],
    ["分段数", delivery?.segment_count?.toString()],
    ["入站至首次发送", duration(delivery?.first_send_latency_ms)],
    ...segments.map(({ segment_no, state }) => [`分段 ${segment_no}`, label(deliveryStates, state)]),
    ...receipts.map(({ kind, at, segment_no, platform_message_id }) => [
      Number.isFinite(segment_no) ? `分段 ${segment_no} 回执` : "回执",
      [label(turnReceiptKinds, kind), formattedTime(at), platform_message_id && `平台消息号 ${platform_message_id}`].filter(Boolean).join(" · "),
    ]),
  ], `wf:${wf.job_id}`));
  row.append(article);
  return row;
}

function replaceRows(id, items, build) {
  const list = byId(id);
  if (!list) return;
  const expanded = new Set(Array.from(list.querySelectorAll("details[open]"), (node) => node.dataset.key));
  const focused = list.contains(document.activeElement) ? document.activeElement.closest("details")?.dataset.key : null;
  const rows = items.map(build);
  let nextFocus;
  for (const row of rows) {
    const node = row.querySelector("details");
    if (!node) continue;
    node.open = expanded.has(node.dataset.key);
    if (node.dataset.key === focused) nextFocus = node.querySelector("summary");
  }
  list.replaceChildren(...rows);
  nextFocus?.focus({ preventScroll: true });
}

function renderTasks() {
  if (!snapshot) return;
  const origin = byId("origin").value;
  const selected = snapshot.tasks.filter((item) => origin === "all" || item.origin === origin);
  replaceRows("tasks", selected, taskRow);
  byId("task-caption").textContent = `最近 ${snapshot.tasks.length} 条任务 · 当前显示 ${selected.length} 条 · 最多 ${snapshot.limit} 条`;
  const empty = byId("tasks-empty");
  empty.textContent = snapshot.tasks.length ? "最近记录中没有这种来源的任务。" : "暂时没有任务记录。盈盈开始探索后，任务会显示在这里。";
  empty.hidden = selected.length > 0;
}

function render(data) {
  const [title, status, description] = label(runtimeStates, data.state, ["核心尚未就绪", "warn", "请稍后刷新。"]);
  byId("core-state").textContent = title;
  byId("core-state").dataset.tone = status;
  snapshot = data.activity;
  byId("snapshot").hidden = !snapshot;
  byId("exploration").hidden = !snapshot;
  byId("observed").textContent = snapshot ? `读取于 ${formattedTime(snapshot.observed_at)}` : "";
  if (!snapshot) {
    if (data.issue) {
      notice(...label(ledgerIssues, data.issue, ledgerIssues.ACTIVITY_LEDGER_UNAVAILABLE));
    } else {
      notice([description, data.error].filter(Boolean).join(" "), status);
    }
    return;
  }
  if (snapshot.turn_diagnostics_issue) {
    notice("回合和通知统计暂时无法读取，请稍后刷新。", "warn");
  } else {
    notice("");
  }
  byId("exploration").textContent = `${snapshot.exploration_enabled ? "兴趣探索已启用" : "兴趣探索已停用"} · ${snapshot.web_available ? "网页阅读可用" : "网页阅读未加载"}`;
  byId("waiting-reviews").textContent = snapshot.waiting_reviews;
  byId("running-tasks").textContent = snapshot.running_tasks;
  const next = snapshot.next_review_at;
  byId("next-review").textContent = next == null ? "暂无安排" : formattedTime(next);
  byId("review-detail").textContent = !snapshot.exploration_enabled ? "兴趣探索已停用" : next != null && next <= snapshot.observed_at ? "已到计划时间，等待处理" : "";
  renderTasks();
  replaceRows("interests", snapshot.interests, interestRow);
  replaceRows("opportunities", snapshot.opportunities, opportunityRow);
  const handoffs = snapshot.channel_handoffs || [];
  replaceRows("handoffs", handoffs, handoffRow);
  byId("handoffs-empty").hidden = handoffs.length > 0;
  replaceRows("works", snapshot.works || [], workRow);
  byId("interests-empty").hidden = snapshot.interests.length > 0;
  byId("opportunities-empty").hidden = snapshot.opportunities.length > 0;
  byId("works-empty").hidden = (snapshot.works || []).length > 0;
  const ai = snapshot.autonomous_interest || null;
  const aiBadge = byId("ai-badge");
  if (aiBadge) {
    aiBadge.textContent = ai?.enabled ? "自主兴趣已开启" : "自主兴趣未开启";
    aiBadge.dataset.tone = ai?.enabled ? "active" : "muted";
  }
  const aiCaption = byId("ai-caption");
  if (aiCaption) {
    aiCaption.textContent = ai?.help_scope
      ? `求助私聊：${ai.help_scope} · 可查看她问过什么、得到什么及偏好变更历程`
      : "未配置主动求助私聊 · 可查看探索回流与长期偏好变更历程";
  }
  const helpRows = ai?.recent_help_requests || [];
  const resultRows = ai?.recent_result_returns || [];
  const prefRows = ai?.preferences || [];
  const prefHistRows = ai?.preference_history || [];
  replaceRows("help-requests", helpRows, helpRequestRow);
  replaceRows("result-returns", resultRows, resultReturnRow);
  replaceRows("preferences", prefRows, preferenceRow);
  replaceRows("preference-history", prefHistRows, preferenceHistoryRow);
  byId("help-requests-empty").hidden = helpRows.length > 0;
  byId("result-returns-empty").hidden = resultRows.length > 0;
  byId("preferences-empty").hidden = prefRows.length > 0;
  byId("preference-history-empty").hidden = prefHistRows.length > 0;
  const mfr = snapshot.media_full_review || null;
  const mfrBadge = byId("media-review-badge");
  if (mfrBadge) {
    mfrBadge.textContent = mfr?.enabled ? (mfr.on_share ? "已开启（含分享触发）" : "已开启") : "未开启";
    mfrBadge.dataset.tone = mfr?.enabled ? "active" : "muted";
  }
  const mfrCaption = byId("media-review-caption");
  if (mfrCaption && mfr) {
    const counts = mfr.status_counts || {};
    mfrCaption.textContent = `完整看完 ${counts.complete ?? 0} · 部分完成 ${counts.partial ?? 0} · 进行中 ${(counts.running ?? 0) + (counts.queued ?? 0)} · 已暂停 ${counts.paused ?? 0}`;
  }
  const mediaRows = mfr?.recent_reviews || [];
  replaceRows("media-reviews", mediaRows, mediaReviewRow);
  const mfrEmpty = byId("media-reviews-empty");
  if (mfrEmpty) mfrEmpty.hidden = mediaRows.length > 0;
  const breakerAlert = byId("proactive-breaker-alert");
  if (breakerAlert) {
    const breakers = snapshot.w5_optimization?.proactive_circuit_breakers || [];
    const openBreakers = breakers.filter((item) => item.is_open);
    if (openBreakers.length > 0) {
      const detail = openBreakers
        .map((item) => `${item.scope}（连续拒收 ${item.consecutive_rejections} 次，至 ${formattedTime(item.suspended_until)}）`)
        .join("；");
      breakerAlert.textContent = `主动通道熔断告警：${detail}`;
      breakerAlert.dataset.tone = "error";
      breakerAlert.hidden = false;
    } else {
      breakerAlert.textContent = "";
      breakerAlert.hidden = true;
    }
  }
  const dbHealthAlert = byId("db-health-alert");
  if (dbHealthAlert) {
    const health = snapshot.db_health || null;
    if (health && !health.ok) {
      if (health.status === "corrupt") {
        dbHealthAlert.textContent = `数据库只读保护已启用：${health.reason || "PRAGMA quick_check 失败"}`;
        dbHealthAlert.dataset.tone = "error";
      } else if (health.status === "unchecked") {
        const ms = Number.isFinite(health.elapsed_ms) ? ` · 耗时 ${health.elapsed_ms} ms` : "";
        dbHealthAlert.textContent = `数据库完整性暂未检查（${health.reason || "稍后自动重试"}${ms}），正常收发不受影响`;
        dbHealthAlert.dataset.tone = "warn";
      } else {
        dbHealthAlert.textContent = `磁盘空间不足警告（剩余 ${health.free_bytes ?? 0} 字节），后台整理已暂停`;
        dbHealthAlert.dataset.tone = "warn";
      }
      dbHealthAlert.hidden = false;
    } else {
      dbHealthAlert.textContent = "";
      dbHealthAlert.hidden = true;
    }
  }
  const wfList = byId("turn-waterfalls");
  const workflows = snapshot.turn_waterfalls || [];
  if (wfList) {
    replaceRows("turn-waterfalls", workflows, turnWaterfallRow);
    const wfEmpty = byId("turn-waterfalls-empty");
    if (wfEmpty) wfEmpty.hidden = workflows.length > 0;
  }

  setBadgeCount("sub-badge-actions", snapshot.tasks.length);
  setBadgeCount("sub-badge-autonomous", helpRows.length + resultRows.length + prefRows.length);
  setBadgeCount("sub-badge-media", mediaRows.length);
  setBadgeCount("nav-badge-activity", snapshot.tasks.length + mediaRows.length);
  setBadgeCount("nav-badge-diagnostics", handoffs.length + workflows.length);
}

function schedule() {
  clearTimeout(timer);
  const isTabActive = !window.YingyingPanel || window.YingyingPanel.getActiveTab?.() === "activity";
  if (isTabActive && byId("auto")?.checked && !document.hidden) {
    timer = setTimeout(refresh, refreshInterval);
  }
}

async function refresh() {
  if (refreshing) return;
  clearTimeout(timer);
  refreshing = true;
  const button = byId("refresh");
  if (button) button.disabled = true;
  try {
    const bridge = window.AstrBotPluginView;
    if (!bridge || window.parent === window) {
      byId("core-state").textContent = "未连接宿主";
      notice("请从 AstrBot 的扩展功能打开盈盈面板。", "warn");
      return;
    }
    await bridge.ready();
    render(await bridge.apiGet("activity"));
    const autoEl = byId("auto");
    if (autoEl) autoEl.disabled = false;
  } catch {
    snapshot = null;
    byId("snapshot").hidden = true;
    byId("exploration").hidden = true;
    byId("observed").textContent = "";
    byId("core-state").textContent = "读取失败";
    byId("core-state").dataset.tone = "error";
    notice("无法读取盈盈行动。请确认插件已启用，然后刷新。", "error");
  } finally {
    refreshing = false;
    if (button) button.disabled = false;
    schedule();
  }
}

byId("origin")?.addEventListener("change", renderTasks);
if (window.YingyingPanel?.registerModule) {
  window.YingyingPanel.registerModule("activity", { refresh, schedule });
} else {
  byId("refresh")?.addEventListener("click", refresh);
  byId("auto")?.addEventListener("change", schedule);
  document.addEventListener("visibilitychange", schedule);
  refresh();
}
