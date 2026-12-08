(() => {
  "use strict";

  const byId = (id) => document.getElementById(id);
  const dateFormat = new Intl.DateTimeFormat("zh-CN", {
    year: "numeric", month: "2-digit", day: "2-digit",
    hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23",
  });
  const refreshInterval = 15000;
  const runtimeStates = {
    disabled: ["核心已禁用", "muted", "启用核心后，这里会显示她认识的人与记忆。"],
    idle: ["核心尚未就绪", "warn", "核心就绪后可读取人物与记忆账本。"],
    starting: ["核心启动中", "warn", "正在等待核心加载人物与记忆账本。"],
    failed: ["核心启动失败", "error", "可以在「总览与预设」查看核心的启动状态。"],
    ready: ["核心已就绪", "good", ""],
  };
  const KIND_LABELS = {
    self: "自我认识", relationship: "与人关系", role: "角色身份",
    summary: "概览", diary: "日记",
  };
  const EPISTEMIC_LABELS = {
    observed: "亲历", reported: "听来", inferred: "推测",
    canon: "设定", fiction: "扮演", derived: "整理",
  };
  const MEMORY_STATUS_LABELS = {
    active: ["当前有效", "good"],
    disputed: ["待确认", "warn"],
    superseded: ["已更正", "muted"],
    redacted: ["已撤销", "error"],
    archived: ["已归档", "muted"],
  };
  const VISIBILITY_LABELS = {
    internal: "内部私有", scope: "本会话可见", public: "公开可用",
  };
  const AUDIENCE_LABELS = {
    same_scope: "同会话受众", person: "指定人物", cross_scope: "跨会话授权",
  };
  const MEMORY_KIND_LABELS = {
    ordinary: "普通记忆", preference: "偏好习惯", fact: "人物事实", mood: "情绪状态",
  };
  const MEMORY_OP_LABELS = {
    correct: "纠正记忆", revoke: "撤销记忆",
  };
  const GROUP_EXPR_KIND_LABELS = {
    glossary: "群词义理解", phrase: "精选短句",
  };
  const GROUP_EXPR_STATUS_LABELS = {
    active: ["启用中", "good"],
    revoked: ["已撤销", "muted"],
    source_invalidated: ["来源已失效", "warn"],
  };
  const PLATFORM_LABELS = {
    qq: "QQ（NapCat）",
    qq_official: "QQ（官方）",
    weixin_oc: "微信（Native）",
    lark: "飞书",
  };
  const INTERACTION_MODE_LABELS = {
    direct: ["直接往返", "good"],
    overheard_only: ["仅群内旁听", "warn"],
    none: ["暂无互动", "muted"],
  };
  const OUTREACH_STATUS_LABELS = {
    queued: "已排队发起私聊核实",
    submitted: "已私聊发出核实提示",
    confirmed: "对方已收到核实提示",
    uncertain: "私聊送达状态未知（不再重复）",
    failed: "私聊核实发送失败",
    declined: "已婉拒核实",
    expired: "核实提示已过期",
  };
  const SUBJECT_LABELS = { group_member: "群成员", group_member_openid: "群成员", user: "私聊", user_openid: "私聊" };
  const LINK_STATUS_LABELS = {
    pending: ["待验证", "warn"], rejected: ["已拒绝", "muted"],
    expired: ["已过期", "muted"], confirmed: ["已确认", "good"], revoked: ["已解除", "muted"],
  };
  const LINK_SOURCE_LABELS = {
    "yingying-memory-people-view": "人物页管理员", administrator_private: "管理员私聊",
    dual_account_proof: "本人双账号证明",
  };
  const LINK_AUDIT_LABELS = { confirmed: "确认", rejected: "拒绝", revoked: "解除", merged: "合并人物" };
  const PEOPLE_ERRORS = {
    CORE_NOT_READY: "核心尚未就绪，请稍后刷新重试。",
    ADMIN_CAPABILITY_REQUIRED: "当前处于只读模式，需要管理权限（QQ 模式就绪）。",
    VERIFICATION_REQUIRED: "请填写操作依据，方便审计留痕。",
    INVALID_INPUT: "提交的参数有误或超出限制。",
    SCHEMA_NOT_READY: "记忆管理审计表尚未就绪，请先完成数据库迁移并重启核心。",
    CLAIM_NOT_FOUND: "未找到对应的记忆声明。",
    CLAIM_REVISION_CONFLICT: "该记忆声明已被修改或不再有效，请刷新后重试。",
    REVISION_CONFLICT: "账号绑定版本已变化，请刷新后重试。",
    BINDING_CONFLICT: "账号当前归属已变化，请刷新后重试。",
    PERSON_NOT_FOUND: "未找到对应的人物。",
    PERSON_SAME: "不能将同一个人合并给自己。",
    PERSON_BINDING_CONFLICT: "两个账号已归属不同人物，请先在人物列表核实并处理冲突。",
    LINK_CANDIDATE_NOT_FOUND: "未找到这条关联候选。",
    LINK_CANDIDATE_CLOSED: "这条关联候选的状态已变化，请刷新。",
    LINK_CANDIDATE_EXPIRED: "观察证据已失效或候选已过期，请刷新。",
    IMPRESSION_NOT_FOUND: "未找到对应的人物印象记录。",
    DIRECT_INTERACTION_REQUIRED: "仅群内旁听阶段只能记录群内观察，暂不能形成个人印象。",
    SCOPE_DENIED: "当前会话作用域未获授权。",
    GROUP_EXPRESSION_PROFANITY_DENIED: "同群表达包含粗口或不文明词汇，已被拦截。",
    GROUP_EXPRESSION_NICKNAME_DENIED: "不允许录入私人绰号、外号或 @ 指向个人的称呼。",
  };

  let snapshot = null;
  let refreshing = false;
  let timer;
  let toastTimer;
  let dialogResolve = null;
  let dialogRequiresValue = false;
  const checked = new Set();
  let bindTargetValue = "";
  const mergeValues = new Map();
  let selectedPersonId = null;
  let rightMode = "candidates";

  function label(mapping, key, fallback) {
    return Object.hasOwn(mapping, key) ? mapping[key] : (fallback ?? key ?? "—");
  }

  function text(tag, value, className) {
    const node = document.createElement(tag);
    if (className) node.className = className;
    node.textContent = value;
    return node;
  }

  function toneBadge(content, tone) {
    const badge = text("span", content, "badge");
    badge.dataset.tone = tone || "muted";
    return badge;
  }

  function formattedTime(value) {
    return Number.isFinite(value) ? dateFormat.format(value) : "—";
  }

  function shortId(value) {
    return typeof value === "string" && value.length > 12 ? `${value.slice(0, 8)}…` : (value || "—");
  }

  function parseClaimValue(valueJson) {
    if (valueJson === null || valueJson === undefined) return "—";
    if (typeof valueJson !== "string") return JSON.stringify(valueJson);
    try {
      const parsed = JSON.parse(valueJson);
      if (parsed && typeof parsed === "object" && typeof parsed.value === "string") return parsed.value;
      if (parsed === null) return "（已清空）";
      if (typeof parsed === "string") return parsed;
      return JSON.stringify(parsed);
    } catch {
      return valueJson;
    }
  }

  function formatError(error) {
    const raw = (error?.message || "").trim();
    const [code] = raw.split(": ");
    return PEOPLE_ERRORS[code] || raw || "操作失败，请稍后重试。";
  }

  function notice(value, kind = "muted") {
    const node = byId("people-notice");
    if (!node) return;
    node.textContent = value;
    node.dataset.tone = kind;
    node.hidden = !value;
  }

  function toast(message, tone = "good") {
    const node = byId("toast");
    node.textContent = message;
    node.dataset.tone = tone;
    node.hidden = false;
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => { node.hidden = true; }, 6000);
  }

  function setBadgeCount(id, count) {
    const el = byId(id);
    if (!el) return;
    el.textContent = String(count);
    el.hidden = !count;
  }

  function applySearchFilter() {
    const q = String(byId("people-search")?.value || "").trim().toLowerCase();
    for (const listId of ["persons", "projections", "claims", "memory-mgmt-list", "unbound", "group-expr-list"]) {
      const list = byId(listId);
      if (!list) continue;
      for (const li of list.children) {
        li.hidden = Boolean(q) && !li.textContent.toLowerCase().includes(q);
      }
    }
  }

  function accountLabel(account) {
    const platform = label(PLATFORM_LABELS, account.platform_type);
    const subject = label(SUBJECT_LABELS, account.subject_type);
    return `${platform} · ${subject} · ${account.external_id}`;
  }

  function accountMeta(account) {
    const name = account.display_name ? `「${account.display_name}」` : "暂无昵称";
    return [name, account.last_seen_at ? `最近出现 ${formattedTime(account.last_seen_at)}` : null]
      .filter(Boolean).join(" · ");
  }

  function scopeNicknamesNode(account) {
    const entries = Array.isArray(account?.scope_nicknames) ? account.scope_nicknames : [];
    if (!entries.length) return null;
    const wrap = document.createElement("div");
    wrap.className = "group-nickname-list";
    for (const entry of entries) {
      wrap.append(
        text(
          "span",
          `群/会话 ${entry.scope}：${entry.display_name}`,
          "account-tag",
        ),
      );
    }
    return wrap;
  }

  function accountSearchText(account) {
    const nickText = (account?.scope_nicknames || [])
      .map((item) => `${item.scope} ${item.display_name}`)
      .join(" ");
    return [
      account.platform_type,
      account.platform_instance,
      account.application_id,
      account.external_id,
      account.display_name || "",
      nickText,
    ]
      .join(" ")
      .toLowerCase();
  }

  function accountDetail(account) {
    const detail = document.createElement("details");
    detail.className = "detail";
    detail.dataset.key = `account:${account.id}`;
    detail.append(text("summary", "账号信息"));
    detail.append(text("p", `账号 ID ${shortId(account.id)}`));
    detail.append(text("p", `平台 ${account.platform_type} · 实例 ${account.platform_instance}`));
    detail.append(text("p", `应用 ${account.application_id} · 类型 ${account.subject_type}`));
    if (account.subject_scope) detail.append(text("p", `所在范围 ${account.subject_scope}`));
    detail.append(text("p", `绑定版本 ${account.revision}`));
    for (const item of account.scope_nicknames || []) {
      detail.append(text("p", `会话昵称 ${item.scope}：「${item.display_name}」· ${formattedTime(item.observed_at)}`));
    }
    return detail;
  }

  function personName(person) {
    const withName = person.accounts.find((account) => account.display_name);
    return withName ? withName.display_name : (person.accounts[0] ? accountLabel(person.accounts[0]) : "未命名的人");
  }

  function openConfirmDialog({ title, description, initialValue = "", requireValue = false, reasonPlaceholder }) {
    const dialog = byId("confirm-dialog");
    return new Promise((resolve) => {
      let settled = false;
      const settle = (value) => {
        if (settled) return;
        settled = true;
        dialogResolve = null;
        dialogRequiresValue = false;
        resolve(value);
      };
      dialogResolve = settle;
      dialogRequiresValue = requireValue;
      byId("confirm-title").textContent = title || "确认操作";
      byId("confirm-description").textContent = description;
      const valueGroup = byId("confirm-value-group");
      const valueInput = byId("confirm-value");
      valueGroup.hidden = !requireValue;
      valueInput.value = requireValue ? (initialValue || "") : "";
      const reasonInput = byId("confirm-reason");
      reasonInput.value = "";
      reasonInput.placeholder = reasonPlaceholder || "例如：这两个号是同一个人（线下确认）";
      byId("confirm-error").hidden = true;
      dialog.showModal();
      if (requireValue) valueInput.focus();
      else reasonInput.focus();
    });
  }

  function confirmOperation(description, options = {}) {
    return openConfirmDialog({
      title: options.title || "确认操作",
      description,
      requireValue: false,
      reasonPlaceholder: options.reasonPlaceholder,
    });
  }

  function confirmCorrection(description, initialValue) {
    return openConfirmDialog({
      title: "纠正记忆内容",
      description,
      initialValue,
      requireValue: true,
      reasonPlaceholder: "例如：阿木在群里亲自说明改喝低因拿铁",
    });
  }

  async function post(body) {
    const bridge = window.AstrBotPluginView;
    try {
      return await bridge.apiPost("memory_people", body);
    } catch (error) {
      throw new Error(error.message || "操作失败");
    }
  }

  function working(on) {
    for (const node of document.querySelectorAll("#people-snapshot button, #refresh")) {
      node.disabled = on;
    }
  }

  async function runBindChain(accounts, personId, reason) {
    let done = 0;
    try {
      for (const account of accounts) {
        await post({
          op: "bind",
          account_id: account.id,
          person_id: personId,
          expected_revision: account.revision,
          expected_person_id: account.person_id,
          verification_ref: reason,
        });
        done += 1;
      }
      toast(personId ? `已关联 ${done} 个账号。` : `已移出 ${done} 个账号。`);
    } catch (error) {
      toast(
        `${done ? `已处理 ${done} 个，之后` : ""}操作未完成：${formatError(error)}。请刷新后重试。`,
        "error",
      );
    } finally {
      checked.clear();
      working(false);
      await refresh(true);
    }
  }

  function selectedUnbound() {
    if (!snapshot) return [];
    return snapshot.unbound.filter((account) => checked.has(account.id));
  }

  async function bindToNew() {
    const accounts = selectedUnbound();
    if (!accounts.length) return;
    const reason = await confirmOperation(`把 ${accounts.length} 个账号关联成一个新的人。`);
    if (!reason) return;
    working(true);
    try {
      const data = await post({ op: "create_person", verification_ref: reason });
      await runBindChain(accounts, data.person_id, reason);
    } catch (error) {
      toast(`未能新建人：${formatError(error)}`, "error");
      checked.clear();
      working(false);
      await refresh(true);
    }
  }

  async function bindToExisting() {
    const accounts = selectedUnbound();
    const target = byId("bind-target").value;
    if (!accounts.length || !target) return;
    const person = snapshot?.persons.find((item) => item.id === target);
    const reason = await confirmOperation(`把 ${accounts.length} 个账号关联到「${person ? personName(person) : "所选的人"}」。`);
    if (!reason) return;
    working(true);
    await runBindChain(accounts, target, reason);
  }

  async function unbind(account, person) {
    const reason = await confirmOperation(`把「${account.display_name || accountLabel(account)}」移出「${personName(person)}」。`);
    if (!reason) return;
    working(true);
    await runBindChain([account], null, reason);
  }

  async function mergePerson(source, targetId) {
    const target = snapshot?.persons.find((item) => item.id === targetId);
    if (!target || target.id === source.id) return;
    const reason = await confirmOperation(
      `把「${personName(source)}」的全部账号并入「${personName(target)}」。之后「${personName(source)}」不再拥有账号。`,
    );
    if (!reason) return;
    working(true);
    try {
      const data = await post({
        op: "merge_persons",
        source_person_id: source.id,
        target_person_id: target.id,
        verification_ref: reason,
      });
      toast(`已把 ${data.moved.length} 个账号并入「${personName(target)}」。`);
    } catch (error) {
      toast(`合并未完成：${formatError(error)}`, "error");
    } finally {
      mergeValues.delete(source.id);
      working(false);
      await refresh(true);
    }
  }

  async function correctMemoryClaim(target) {
    const payload = await confirmCorrection(
      `纠正「${target.subjectLabel} · ${target.aspect || "记忆"}」（原值：${target.value}，版本 r${target.revision}）。提交后会置旧立新并清理旧索引与过期摘要。`,
      target.value,
    );
    if (!payload) return;
    working(true);
    try {
      await post({
        op: "correct_claim",
        claim_id: target.claimId,
        expected_revision: target.revision,
        new_value: payload.value,
        verification_ref: payload.reason,
      });
      toast("已纠正该条记忆并写入审计记录。");
    } catch (error) {
      toast(`纠正未完成：${formatError(error)}`, "error");
    } finally {
      working(false);
      await refresh(true);
    }
  }

  async function revokeMemoryClaim(target) {
    const reason = await confirmOperation(
      `撤销并屏蔽「${target.subjectLabel} · ${target.aspect || "记忆"}」（当前内容：${target.value}，版本 r${target.revision}）。撤销后会清理向量与全文索引并失效关联投影与滚动摘要。`,
      { title: "撤销记忆", reasonPlaceholder: "例如：该记录属于误记或不再适用" },
    );
    if (!reason) return;
    working(true);
    try {
      await post({
        op: "revoke_claim",
        claim_id: target.claimId,
        expected_revision: target.revision,
        verification_ref: reason,
      });
      toast("已撤销该条记忆并同步失效相关索引与摘要。");
    } catch (error) {
      toast(`撤销未完成：${formatError(error)}`, "error");
    } finally {
      working(false);
      await refresh(true);
    }
  }

  async function revokeGroupExpr(expr) {
    const reason = await confirmOperation(
      `撤销群「${expr.scope}」的表达「${expr.term}」（版本 r${expr.revision}）。撤销后不再向该群提示词注入该条内容。`,
      { title: "撤销同群表达", reasonPlaceholder: "例如：不再使用该梗或容易引起歧义" },
    );
    if (!reason) return;
    working(true);
    try {
      await post({
        op: "revoke_group_expression",
        scope: expr.scope,
        expression_id: expr.id,
        expected_revision: expr.revision,
        verification_ref: reason,
      });
      toast(`已撤销同群表达「${expr.term}」。`);
    } catch (error) {
      toast(`撤销未完成：${formatError(error)}`, "error");
    } finally {
      working(false);
      await refresh(true);
    }
  }

  function claimActionButtons(target) {
    if (!snapshot?.admin_available || (target.status !== "active" && target.status !== "disputed")) {
      return null;
    }
    const bar = document.createElement("div");
    bar.className = "item-actions";
    const editBtn = document.createElement("button");
    editBtn.type = "button";
    editBtn.className = "link-button";
    editBtn.textContent = "纠正";
    editBtn.addEventListener("click", () => correctMemoryClaim(target));
    const revokeBtn = document.createElement("button");
    revokeBtn.type = "button";
    revokeBtn.className = "link-button danger";
    revokeBtn.textContent = "撤销";
    revokeBtn.addEventListener("click", () => revokeMemoryClaim(target));
    bar.append(editBtn, revokeBtn);
    return bar;
  }

  function unboundRow(account) {
    const row = document.createElement("li");
    row.className = "unbound-row";
    const box = document.createElement("input");
    box.type = "checkbox";
    box.checked = checked.has(account.id);
    box.disabled = !snapshot.admin_available;
    box.addEventListener("change", () => {
      if (box.checked) checked.add(account.id);
      else checked.delete(account.id);
      updateBindBar();
    });
    const head = document.createElement("div");
    head.className = "row-head";
    head.append(
      text("h3", account.display_name || accountLabel(account)),
      text("span", "待关联", "account-tag"),
    );
    const body = document.createElement("div");
    body.style.flex = "1";
    body.style.minWidth = "0";
    body.append(head, text("p", accountMeta(account), "account-meta"));
    const nickNode = scopeNicknamesNode(account);
    if (nickNode) body.append(nickNode);
    body.append(accountDetail(account));
    row.append(box, body);
    return row;
  }

  function accountLine(account, person) {
    const line = document.createElement("div");
    line.className = "unbound-row";
    const head = document.createElement("div");
    head.className = "row-head";
    head.append(text("h3", account.display_name || accountLabel(account)));
    const remove = document.createElement("button");
    remove.type = "button";
    remove.className = "link-button danger";
    remove.textContent = "移出";
    remove.disabled = !snapshot.admin_available;
    remove.addEventListener("click", () => unbind(account, person));
    head.append(remove);
    const body = document.createElement("div");
    body.style.flex = "1";
    body.style.minWidth = "0";
    body.append(head, text("p", accountMeta(account), "account-meta"));
    const nickNode = scopeNicknamesNode(account);
    if (nickNode) body.append(nickNode);
    body.append(accountDetail(account));
    line.append(body);
    return line;
  }

  function privateHandoffControls(person) {
    const holder = document.createElement("details");
    holder.append(text("summary", "备用私聊与优先级"));
    const options = new Map((person.handoff_options || []).map((option) => [option.scope, option]));
    const saved = new Map((person.handoff_routes || []).map((route) => [route.scope, route]));
    for (const scope of new Set([...options.keys(), ...saved.keys()])) {
      const route = saved.get(scope);
      const option = options.get(scope);
      const block = document.createElement("div");
      const account = person.accounts.find((entry) => entry.id === (option || route).account_id);
      block.append(text("p", `${account ? accountLabel(account) : scope} · ${option?.available ? "可主动发送" : "当前不可主动发送"}`, "account-meta"));
      const priority = document.createElement("input");
      priority.type = "number";
      priority.min = "0";
      priority.step = "1";
      priority.value = String(route?.priority ?? 0);
      const label = text("label", "优先级（越小越优先）");
      label.append(priority);
      const save = text("button", route?.enabled ? "更新备用私聊" : "启用备用私聊", "link-button");
      const revoke = text("button", "关闭备用私聊", "link-button danger");
      save.type = revoke.type = "button";
      save.disabled = !option;
      const apply = async (enabled) => {
        if (!priority.reportValidity() || priority.value === "") return;
        const reason = await confirmOperation(enabled ? "将这个已核实的私聊设为备用回复目标。" : "关闭此备用私聊。", { title: "设置备用私聊" });
        if (!reason) return;
        working(true);
        try {
          await post({op: "set_private_handoff_route", person_id: person.id, scope, priority: Number(priority.value), expected_revision: route?.revision ?? 0, enabled, verification_ref: reason});
          toast("备用私聊已更新。");
        } catch (error) {
          toast(formatError(error), "error");
        } finally {
          working(false);
          await refresh(true);
        }
      };
      save.addEventListener("click", () => apply(true));
      revoke.addEventListener("click", () => apply(false));
      block.append(label, save);
      if (route?.enabled) block.append(revoke);
      holder.append(block);
    }
    return holder;
  }

  async function revokePersonImpressionOp(view) {
    const reason = await confirmOperation(
      `撤销人物印象「${view.summary}」（版本 r${view.revision}）。撤销后不再注入对话上下文。`,
      { title: "撤销暂定印象", reasonPlaceholder: "例如：该印象已过时或当事人已有新情况" },
    );
    if (!reason) return;
    working(true);
    try {
      await post({
        op: "revoke_person_impression",
        impression_id: view.id,
        expected_revision: view.revision,
        verification_ref: reason,
      });
      toast("已撤销该条暂定印象。");
    } catch (error) {
      toast(`撤销未完成：${formatError(error)}`, "error");
    } finally {
      working(false);
      await refresh(true);
    }
  }

  function renderSelectedPersonDetail() {
    const emptyEl = byId("person-detail-empty");
    const bodyEl = byId("person-detail-body");
    if (!emptyEl || !bodyEl) return;
    const person = snapshot?.persons?.find((item) => item.id === selectedPersonId) || null;
    if (!person) {
      emptyEl.hidden = false;
      bodyEl.hidden = true;
      bodyEl.replaceChildren();
      return;
    }
    emptyEl.hidden = true;
    bodyEl.hidden = false;
    const nodes = [];
    const profile = person.profile || {};
    const fam = profile.familiarity || {};
    const [modeText, modeTone] = label(INTERACTION_MODE_LABELS, fam.interaction_mode || "none");

    const famSec = document.createElement("div");
    famSec.className = "person-detail-section";
    const famHead = document.createElement("div");
    famHead.className = "row-head";
    famHead.append(
      text("h3", `${personName(person)} · ${fam.band_label || "初次接触"}`),
      toneBadge(modeText, modeTone),
    );
    famSec.append(famHead);
    famSec.append(
      text(
        "p",
        `直接往返 ${fam.direct_messages || 0} 条（${fam.direct_days || 0} 天） · 群内旁听 ${fam.overheard_messages || 0} 条（${fam.overheard_days || 0} 天）`,
        "row-meta",
      ),
    );
    nodes.push(famSec);

    const facts = profile.facts || [];
    const factSec = document.createElement("div");
    factSec.className = "person-detail-section";
    factSec.append(text("h3", `已知事实（${facts.length}）`));
    if (!facts.length) {
      factSec.append(text("p", "暂无已确认事实。", "hint"));
    } else {
      for (const f of facts) {
        const src = (f.source_evidence_ids || []).map(shortId).join(", ") || "无根证据";
        factSec.append(
          text("p", `• ${f.aspect}：${f.value}（${f.scope} · 更新 ${formattedTime(f.updated_at)} · 来源 ${src}）`, "row-meta"),
        );
      }
    }
    nodes.push(factSec);

    const obsList = profile.group_observations || [];
    const obsSec = document.createElement("div");
    obsSec.className = "person-detail-section";
    obsSec.append(text("h3", `群内观察（${obsList.length}）`));
    if (!obsList.length) {
      obsSec.append(text("p", "暂无群内旁听观察。", "hint"));
    } else {
      for (const o of obsList) {
        const src = (o.source_evidence_ids || []).map(shortId).join(", ");
        obsSec.append(
          text("p", `• [${o.scope}] ${o.summary}（更新 ${formattedTime(o.updated_at)}${src ? ` · 来源 ${src}` : ""}）`, "row-meta"),
        );
      }
    }
    nodes.push(obsSec);

    const views = profile.views || [];
    const viewSec = document.createElement("div");
    viewSec.className = "person-detail-section";
    viewSec.append(text("h3", `盈盈看法 · 暂定（${views.length}）`));
    if (!views.length) {
      viewSec.append(
        text(
          "p",
          fam.interaction_mode === "overheard_only"
            ? "当前仅有群内旁听，尚不生成个人印象。"
            : "暂无暂定印象。",
          "hint",
        ),
      );
    } else {
      for (const v of views) {
        const line = document.createElement("div");
        line.className = "row-head";
        const src = (v.source_evidence_ids || []).map(shortId).join(", ");
        line.append(
          text("p", `• ${v.summary}（${v.scope} · 更新 ${formattedTime(v.updated_at)}${src ? ` · 来源 ${src}` : ""}）`, "row-meta"),
        );
        if (v.revocable && snapshot.admin_available) {
          const btn = text("button", "撤销印象", "link-button danger");
          btn.type = "button";
          btn.addEventListener("click", () => revokePersonImpressionOp(v));
          line.append(btn);
        }
        viewSec.append(line);
      }
    }
    nodes.push(viewSec);

    const exps = profile.experiences || [];
    const expSec = document.createElement("div");
    expSec.className = "person-detail-section";
    expSec.append(text("h3", `最近交往经历与来源（${exps.length}）`));
    if (!exps.length) {
      expSec.append(text("p", "暂无可展示的活跃交互证据。", "hint"));
    } else {
      for (const ex of exps) {
        const kindLabel = ex.interaction_kind === "direct" ? "直接对话" : "同群旁听";
        const who = ex.display_name ? `「${ex.display_name}」` : "";
        expSec.append(
          text(
            "p",
            `• ${formattedTime(ex.occurred_at)} · ${kindLabel} · ${ex.scope}${who} · 证据 ${shortId(ex.evidence_id)}${ex.snippet ? `：${ex.snippet}` : ""}`,
            "row-meta",
          ),
        );
      }
    }
    nodes.push(expSec);
    bodyEl.replaceChildren(...nodes);
  }

  function personRow(person) {
    const row = document.createElement("li");
    row.className = `person-card${selectedPersonId === person.id ? " is-selected" : ""}`;
    const fam = person.profile?.familiarity || {};
    const [modeLabel, modeTone] = label(INTERACTION_MODE_LABELS, fam.interaction_mode || "none");
    const head = document.createElement("div");
    head.className = "person-head";
    const selectBtn = text(
      "button",
      selectedPersonId === person.id ? "已选中" : "查看详情",
      "link-button person-select-btn",
    );
    selectBtn.type = "button";
    selectBtn.addEventListener("click", () => {
      selectedPersonId = person.id;
      replaceRows("persons", snapshot.persons, personRow);
      renderSelectedPersonDetail();
    });
    head.append(
      text("h3", `${personName(person)} · ${person.accounts.length} 个账号`),
      toneBadge(`${fam.band_label || "初次接触"} · ${modeLabel}`, modeTone),
      selectBtn,
    );
    row.append(head, text("p", `关联于 ${formattedTime(person.created_at)} · ${shortId(person.id)}`, "account-meta"));
    const accounts = document.createElement("div");
    accounts.className = "accounts";
    for (const account of person.accounts) accounts.append(accountLine(account, person));
    row.append(accounts);
    if (snapshot.admin_available && (person.handoff_options?.length || person.handoff_routes?.length)) {
      row.append(privateHandoffControls(person));
    }
    if (snapshot.admin_available && snapshot.persons.length > 1) {
      const mergeLine = document.createElement("div");
      mergeLine.className = "merge-line";
      const select = document.createElement("select");
      select.dataset.mergeFor = person.id;
      const others = snapshot.persons.filter((item) => item.id !== person.id);
      for (const other of others) {
        const option = document.createElement("option");
        option.value = other.id;
        option.textContent = `并入「${personName(other)}」`;
        select.append(option);
      }
      const saved = mergeValues.get(person.id);
      if (saved && others.some((item) => item.id === saved)) select.value = saved;
      select.addEventListener("change", () => mergeValues.set(person.id, select.value));
      const button = document.createElement("button");
      button.type = "button";
      button.className = "link-button";
      button.textContent = "与另一人合并";
      button.addEventListener("click", () => mergePerson(person, select.value));
      mergeLine.append(select, button);
      row.append(mergeLine);
    }
    return row;
  }

  async function changeAccountLink(item, operation, account) {
    const action = {
      approve_link_candidate: ["确认关联", "将两个账号归到同一人物。"],
      reject_link_candidate: ["拒绝候选", "关闭这条候选并保留两个账号现有的归属。"],
      revoke_link_candidate: ["解除关联", account && `将 ${accountLabel(account)} 从当前人物移出，并解除该账号的关联。`],
    }[operation];
    const reason = await confirmOperation(action[1], { title: action[0] });
    if (!reason) return;
    working(true);
    try {
      await post({
        op: operation,
        candidate_id: item.id,
        expected_revision: item.revision,
        ...(account ? { account_id: account.id } : {}),
        verification_ref: reason,
      });
      toast("关联记录已更新。");
    } catch (error) {
      toast(formatError(error), "error");
    } finally {
      working(false);
      await refresh(true);
    }
  }

  function linkButton(item, operation, title, account) {
    const button = text("button", title, `link-button${operation === "approve_link_candidate" ? "" : " danger"}`);
    button.type = "button";
    button.addEventListener("click", () => changeAccountLink(item, operation, account));
    return button;
  }

  function accountLinkRow(item) {
    const row = document.createElement("li");
    const head = document.createElement("div");
    head.className = "row-head";
    const [statusLabel, tone] = label(LINK_STATUS_LABELS, item.status);
    const reason = item.reason_label || (item.reason === "same_nickname" ? "疑似同一人 · 昵称相同" : "本人双账号证明");
    head.append(text("h3", reason), toneBadge(statusLabel, tone));
    row.append(head, text("p", `关联版本 ${item.revision} · 观察于 ${formattedTime(item.observed_at)}`, "row-meta"));
    if (item.status === "pending") {
      row.append(text("p", `有效至 ${formattedTime(item.expires_at)}`, "row-meta"));
    }
    if (item.outreach) {
      const outText = label(OUTREACH_STATUS_LABELS, item.outreach.status, item.outreach.status);
      row.append(
        text(
          "p",
          `私聊核实：${outText}（${item.outreach.recipient_kind === "self" ? "本人双端自证" : "管理员私聊"} · ${formattedTime(item.outreach.updated_at)}）`,
          "row-meta",
        ),
      );
    }
    const actions = document.createElement("div");
    actions.className = "item-actions";
    for (const [index, account] of item.accounts.entries()) {
      const side = index === 0 ? "left" : "right";
      const body = accountDetail(account);
      body.dataset.key = `link:${item.id}:${account.id}`;
      body.firstChild.textContent = account.display_name
        ? `${account.display_name} · ${accountLabel(account)}`
        : accountLabel(account);
      body.append(text("p", `会话 ${item[`${side}_scope`]}`));
      const evidence = item[`${side}_evidence_id`];
      if (evidence) body.append(text("p", `证据 ${evidence} · ${formattedTime(account.last_seen_at)}`));
      if (account.person_id) body.append(text("p", `当前归属 ${account.person_id}`));
      if (item.status === "confirmed" && snapshot.admin_available) {
        body.append(linkButton(item, "revoke_link_candidate", "解除并移出此账号", account));
      }
      row.append(body);
    }
    if (item.confirmation_source) {
      row.append(text("p", `确认方式 ${label(LINK_SOURCE_LABELS, item.confirmation_source)}`, "row-meta"));
    }
    if (item.review) {
      const action = label(LINK_AUDIT_LABELS, item.review.action);
      const source = label(LINK_SOURCE_LABELS, item.review.source);
      row.append(text("p", `${action} · ${source} · ${formattedTime(item.review.at)} · 依据 ${item.review.verification_ref}`, "row-meta"));
    }
    if (item.status === "pending" && snapshot.admin_available) {
      if (item.binding_conflict) {
        row.append(text("p", "两个账号已归属不同人物，请先在人物列表处理冲突。", "hint"));
      } else {
        actions.append(linkButton(item, "approve_link_candidate", "确认关联"));
      }
      actions.append(linkButton(item, "reject_link_candidate", "拒绝候选"));
      row.append(actions);
    }
    return row;
  }

  function managedMemoryRow(item) {
    const row = document.createElement("li");
    const { subject, fact, evidence_sources: sources, applicable_scope: scopeInfo, timeliness, history } = item;
    const [statusText, statusTone] = label(MEMORY_STATUS_LABELS, timeliness.status, [timeliness.status, "muted"]);
    const subjectTitle = subject.label && subject.label !== subject.id
      ? `${subject.label}（${shortId(subject.id)}）`
      : subject.id;

    const head = document.createElement("div");
    head.className = "row-head";
    head.append(
      text("h3", `${subject.label || subject.id} · ${fact.aspect || "记忆"}`),
      toneBadge(statusText, statusTone),
    );
    row.append(head);

    row.append(text("p", fact.value || "—", "claim-value"));
    row.append(text(
      "p",
      `对象 ${subjectTitle} · ${label(EPISTEMIC_LABELS, fact.epistemic)} · 显著度 ${fact.salience} · 版本 r${fact.revision}${fact.condition_key ? ` · 条件 ${fact.condition_key}` : ""}`,
      "row-meta",
    ));
    row.append(text(
      "p",
      `适用范围 ${scopeInfo.scope} · ${label(VISIBILITY_LABELS, scopeInfo.visibility)} · ${label(AUDIENCE_LABELS, scopeInfo.audience_kind)}（${scopeInfo.audience_active ? "受众有效" : "受众停用"}${scopeInfo.audience_isolated ? "，受众隔离已开启" : ""}）`,
      "row-meta",
    ));
    const timeParts = [
      `时效 ${statusText}`,
      `类别 ${label(MEMORY_KIND_LABELS, timeliness.memory_kind)}`,
      `更新 ${formattedTime(timeliness.updated_at)}`,
    ];
    if (timeliness.valid_from) timeParts.push(`生效 ${formattedTime(timeliness.valid_from)}`);
    if (timeliness.valid_to) timeParts.push(`结束 ${formattedTime(timeliness.valid_to)}`);
    if (timeliness.supersedes_id) timeParts.push(`替代旧声明 ${shortId(timeliness.supersedes_id)}`);
    row.append(text("p", timeParts.join(" · "), "row-meta"));

    const evDetail = document.createElement("details");
    evDetail.className = "detail";
    evDetail.dataset.key = `managed-evidence:${fact.claim_id}`;
    evDetail.append(text("summary", `证据来源（${sources.length}）`));
    if (!sources.length) {
      evDetail.append(text("p", "暂无关联根证据。"));
    } else {
      for (const ev of sources) {
        const spanNote = Array.isArray(ev.spans) && ev.spans.length ? ` · 片段：${ev.spans.join(" / ")}` : "";
        evDetail.append(text(
          "p",
          `${shortId(ev.evidence_id)} · ${ev.kind}（${ev.status}）· ${ev.scope} · ${formattedTime(ev.occurred_at)}${spanNote}`,
        ));
      }
    }
    row.append(evDetail);

    const histDetail = document.createElement("details");
    histDetail.className = "detail";
    histDetail.dataset.key = `managed-history:${fact.claim_id}`;
    histDetail.append(text("summary", `处理历史（${history.length}）`));
    if (!history.length) {
      histDetail.append(text("p", "暂无纠正或撤销记录。"));
    } else {
      for (const h of history) {
        histDetail.append(text(
          "p",
          `${formattedTime(h.at)} · ${label(MEMORY_OP_LABELS, h.operation)}（${h.old_status} → ${h.new_status}）：${h.old_value} → ${h.new_value} · ${h.operator} · 依据「${h.verification_ref}」`,
        ));
      }
    }
    row.append(histDetail);

    const actions = claimActionButtons({
      claimId: fact.claim_id,
      revision: fact.revision,
      status: timeliness.status,
      aspect: fact.aspect,
      value: fact.value,
      subjectLabel: subject.label || subject.id,
    });
    if (actions) row.append(actions);
    return row;
  }

  function duplicatePreviewRow(group) {
    const row = document.createElement("li");
    const head = document.createElement("div");
    head.className = "row-head";
    head.append(
      text("h3", `${group.subject_id} · ${group.aspect || "记忆"}`),
      toneBadge(`${group.claims.length} 条候选`, "warn"),
    );
    row.append(head);
    row.append(text(
      "p",
      `作用域 ${group.scope} · 仅同作用域只读预览${group.requires_manual_decision ? "（需人工核对后决定纠正或撤销）" : ""}`,
      "row-meta",
    ));
    const sub = document.createElement("div");
    sub.className = "dup-claims";
    for (const item of group.claims) {
      const card = document.createElement("div");
      card.className = "dup-item";
      const [statusText, statusTone] = label(MEMORY_STATUS_LABELS, item.status, [item.status, "muted"]);
      const top = document.createElement("div");
      top.className = "row-head";
      top.append(text("p", item.value || "—", "claim-value"), toneBadge(statusText, statusTone));
      card.append(top);
      card.append(text(
        "p",
        `声明 ${shortId(item.claim_id)} · 版本 r${item.revision} · ${formattedTime(item.updated_at)}`,
        "row-meta",
      ));
      const actions = claimActionButtons({
        claimId: item.claim_id,
        revision: item.revision,
        status: item.status,
        aspect: item.aspect,
        value: item.value,
        subjectLabel: item.subject_id,
      });
      if (actions) card.append(actions);
      sub.append(card);
    }
    row.append(sub);
    return row;
  }

  function memoryAuditRow(item) {
    const row = document.createElement("li");
    const head = document.createElement("div");
    head.className = "row-head";
    head.append(
      text("h3", `${label(MEMORY_OP_LABELS, item.operation)} · 声明 ${shortId(item.claim_id)}`),
      toneBadge(`${item.old_status} → ${item.new_status}`, item.operation === "revoke" ? "error" : "good"),
    );
    row.append(head);
    row.append(text(
      "p",
      `${parseClaimValue(item.old_value_json)} → ${parseClaimValue(item.new_value_json)}`,
      "claim-value",
    ));
    row.append(text(
      "p",
      `${formattedTime(item.at)} · ${item.operator} · ${item.source} · 依据「${item.verification_ref}」`,
      "account-meta",
    ));
    return row;
  }

  function groupExpressionRow(item) {
    const row = document.createElement("li");
    const [statusText, statusTone] = label(GROUP_EXPR_STATUS_LABELS, item.status, [item.status, "muted"]);
    const head = document.createElement("div");
    head.className = "row-head";
    head.append(
      text("h3", `${label(GROUP_EXPR_KIND_LABELS, item.kind)} · 「${item.term}」`),
      toneBadge(statusText, statusTone),
    );
    row.append(head);
    row.append(text("p", item.meaning || "—", "claim-value"));
    row.append(text(
      "p",
      `群作用域 ${item.scope} · 场景 ${item.scene} · 版本 r${item.revision} · ${formattedTime(item.updated_at)}`,
      "row-meta",
    ));
    if (snapshot?.admin_available && item.status === "active") {
      const actions = document.createElement("div");
      actions.className = "item-actions";
      const revokeBtn = document.createElement("button");
      revokeBtn.type = "button";
      revokeBtn.className = "link-button danger";
      revokeBtn.textContent = "撤销";
      revokeBtn.addEventListener("click", () => revokeGroupExpr(item));
      actions.append(revokeBtn);
      row.append(actions);
    }
    return row;
  }

  function projectionRow(item) {
    const row = document.createElement("li");
    const head = document.createElement("div");
    head.className = "row-head";
    head.append(text("h3", label(KIND_LABELS, item.kind)), text("span", item.status === "active" ? "当前" : "待更新", "account-tag"));
    row.append(head, text("p", `${item.scope} · ${formattedTime(item.updated_at)}`, "row-meta"));
    row.append(text("p", item.text, "projection-text"));
    const detail = document.createElement("details");
    detail.className = "detail";
    detail.dataset.key = `projection:${item.id}`;
    detail.append(text("summary", "投影信息"));
    detail.append(text("p", `对象 ${item.subject_id}`));
    detail.append(text("p", `投影 ID ${shortId(item.id)}`));
    row.append(detail);
    return row;
  }

  function claimRow(item) {
    const row = document.createElement("li");
    const head = document.createElement("div");
    head.className = "row-head";
    head.append(text("h3", item.aspect || "记忆"));
    row.append(head);
    row.append(text("p", `${label(EPISTEMIC_LABELS, item.epistemic)} · 显著度 ${item.salience} · ${formattedTime(item.updated_at)}`, "row-meta"));
    row.append(text("p", parseClaimValue(item.value_json), "claim-value"));
    const detail = document.createElement("details");
    detail.className = "detail";
    detail.dataset.key = `claim:${item.id}`;
    detail.append(text("summary", "声明信息"));
    detail.append(text("p", `${item.scope} · 对象 ${item.subject_id}`));
    if (item.condition_key) detail.append(text("p", `条件 ${item.condition_key}`));
    detail.append(text("p", `声明 ID ${shortId(item.id)}`));
    row.append(detail);
    return row;
  }

  function auditRow(item) {
    const row = document.createElement("li");
    row.append(text("p", `${formattedTime(item.at)} · ${shortId(item.account_id)} 第 ${item.revision} 次`, "row-meta"));
    row.append(text("p", `${shortId(item.old_person_id)} → ${shortId(item.new_person_id)}`, "account-meta"));
    row.append(text("p", `${item.operator} · ${item.source} · 依据「${item.verification_ref}」`, "account-meta"));
    return row;
  }

  function replaceRows(id, items, build) {
    const list = byId(id);
    if (!list) return;
    const expanded = new Set(Array.from(list.querySelectorAll("details[open]"), (node) => node.dataset.key));
    const rows = items.map(build);
    for (const row of rows) {
      for (const node of row.querySelectorAll("details")) {
        node.open = expanded.has(node.dataset.key);
      }
    }
    list.replaceChildren(...rows);
  }

  function renderManagedMemories() {
    const mgmt = snapshot?.memory_management;
    if (!mgmt?.enabled) return;
    const all = Array.isArray(mgmt.memories) ? mgmt.memories : [];
    const filter = byId("memory-status-filter").value;
    const filtered = filter === "all"
      ? all
      : all.filter((item) => item.timeliness?.status === filter);
    replaceRows("memory-mgmt-list", filtered, managedMemoryRow);
    byId("memory-mgmt-empty").hidden = filtered.length > 0;
    byId("memory-mgmt-caption").textContent = `共 ${all.length} 条记录，当前展示 ${filtered.length} 条`;
    applySearchFilter();
  }

  function updateBindBar() {
    const bar = byId("bind-bar");
    const select = byId("bind-target");
    if (!snapshot || !snapshot.admin_available) {
      bar.hidden = true;
      return;
    }
    bar.hidden = false;
    const previous = bindTargetValue;
    replaceChildrenOf(select, snapshot.persons.map((person) => {
      const option = document.createElement("option");
      option.value = person.id;
      option.textContent = personName(person);
      return option;
    }));
    if (previous && snapshot.persons.some((person) => person.id === previous)) select.value = previous;
    bindTargetValue = select.value;
    const hasChecked = checked.size > 0;
    byId("bind-existing").disabled = !hasChecked || !select.value;
    byId("bind-new").disabled = !hasChecked;
  }

  function replaceChildrenOf(node, children) {
    node.replaceChildren(...children);
  }

  function renderRightColumn() {
    if (!snapshot) return;
    const isCandidates = rightMode === "candidates";
    const tabCand = byId("right-tab-candidates");
    const tabUnbound = byId("right-tab-unbound");
    if (tabCand) {
      tabCand.classList.toggle("is-active", isCandidates);
      tabCand.setAttribute("aria-selected", String(isCandidates));
    }
    if (tabUnbound) {
      tabUnbound.classList.toggle("is-active", !isCandidates);
      tabUnbound.setAttribute("aria-selected", String(!isCandidates));
    }

    const plat = byId("right-filter-platform")?.value || "all";
    const q = String(byId("right-filter-query")?.value || "").trim().toLowerCase();

    const filteredUnbound = (snapshot.unbound || []).filter((account) => {
      if (plat !== "all" && account.platform_type !== plat) return false;
      if (q && !accountSearchText(account).includes(q)) return false;
      return true;
    });
    const links = snapshot.link_candidates || [];
    const filteredLinks = links.filter((item) => {
      const accs = item.accounts || [];
      if (plat !== "all" && !accs.some((acc) => acc.platform_type === plat)) return false;
      if (q) {
        const combined = [
          item.reason_label || "",
          item.id || "",
          ...accs.map(accountSearchText),
        ]
          .join(" ")
          .toLowerCase();
        if (!combined.includes(q)) return false;
      }
      return true;
    });

    const linksPanel = byId("account-links-panel");
    const unboundPanel = byId("unbound-panel");
    const disabledHint = byId("account-links-disabled");
    if (linksPanel) linksPanel.hidden = !isCandidates || !snapshot.links_available;
    if (unboundPanel) unboundPanel.hidden = isCandidates;
    if (disabledHint) disabledHint.hidden = !isCandidates || Boolean(snapshot.links_available);

    replaceRows("account-links", filteredLinks, accountLinkRow);
    byId("account-links-empty").hidden = filteredLinks.length > 0;

    byId("unbound-note").hidden = !snapshot.accounts_truncated;
    replaceRows("unbound", filteredUnbound, unboundRow);
    byId("unbound-empty").hidden = filteredUnbound.length > 0;
    byId("unbound-caption").textContent = snapshot.unbound.length
      ? `共 ${snapshot.unbound.length} 个未关联账号（当前筛选显示 ${filteredUnbound.length} 个）`
      : "勾选同一人的不同账号，把它们关联起来。";
    updateBindBar();
  }

  function render(data) {
    const [title, status, description] = label(runtimeStates, data.state, ["核心尚未就绪", "warn", "请稍后刷新。"]);
    byId("people-core-state").textContent = title;
    byId("people-core-state").dataset.tone = status;
    snapshot = data.people;
    byId("people-snapshot").hidden = !snapshot;
    if (!snapshot) {
      byId("people-observed").textContent = "";
      byId("admin-state").hidden = true;
      notice(data.issue ? "人物与记忆账本暂时无法读取，请稍后刷新。" : [description, data.error].filter(Boolean).join(" "), data.issue ? "error" : status);
      return;
    }
    notice("");
    byId("people-observed").textContent = `读取于 ${formattedTime(snapshot.observed_at)}`;
    const admin = byId("admin-state");
    admin.textContent = snapshot.admin_available ? "可手动关联与管理" : "只读（核心需以 QQ 模式就绪）";
    admin.dataset.tone = snapshot.admin_available ? "good" : "warn";
    admin.hidden = false;

    const counts = snapshot.counts;
    byId("count-persons").textContent = counts.persons;
    byId("count-persons-note").textContent = counts.persons ? `已把 ${counts.accounts - counts.unbound} 个账号归到具体的人` : "还没有手动归并过";
    byId("count-unbound").textContent = counts.unbound;
    byId("count-unbound-note").textContent = snapshot.accounts_truncated ? "账号较多，仅显示前 200 条" : "还没有绑定到具体的人";
    byId("count-claims").textContent = counts.active_claims;
    byId("count-messages").textContent = counts.messages;

    if (!snapshot.persons.some((p) => p.id === selectedPersonId)) {
      selectedPersonId = snapshot.persons.length ? snapshot.persons[0].id : null;
    }
    replaceRows("persons", snapshot.persons, personRow);
    byId("persons-empty").hidden = snapshot.persons.length > 0;
    byId("persons-caption").textContent = snapshot.persons.length
      ? `共 ${snapshot.persons.length} 人 · ${counts.accounts - counts.unbound} 个账号已关联`
      : "从右侧「待关联」确认候选或切换到「所有未关联」进行绑定。";
    renderSelectedPersonDetail();

    renderRightColumn();
    const links = snapshot.link_candidates || [];

    const mgmt = snapshot.memory_management;
    const mgmtEnabled = Boolean(mgmt?.enabled);
    byId("memory-mgmt-hint").hidden = mgmtEnabled;
    byId("memory-mgmt-panel").hidden = !mgmtEnabled;
    byId("duplicate-preview-panel").hidden = !mgmtEnabled;
    byId("memory-audit-panel").hidden = !mgmtEnabled;
    let previewCount = 0;
    let mgmtAuditCount = 0;
    if (mgmtEnabled) {
      renderManagedMemories();
      const previews = Array.isArray(mgmt.duplicate_previews) ? mgmt.duplicate_previews : [];
      previewCount = previews.length;
      replaceRows("duplicate-preview-list", previews, duplicatePreviewRow);
      byId("duplicate-preview-empty").hidden = previews.length > 0;
      const mgmtAudit = Array.isArray(mgmt.management_audit) ? mgmt.management_audit : [];
      mgmtAuditCount = mgmtAudit.length;
      replaceRows("memory-audit-list", mgmtAudit, memoryAuditRow);
      byId("memory-audit-empty").hidden = mgmtAudit.length > 0;
    }

    const groupExprs = Array.isArray(snapshot.group_expressions) ? snapshot.group_expressions : [];
    byId("group-expr-panel").hidden = groupExprs.length === 0;
    if (groupExprs.length > 0) {
      replaceRows("group-expr-list", groupExprs, groupExpressionRow);
      byId("group-expr-empty").hidden = true;
      byId("group-expr-caption").textContent = `共 ${groupExprs.length} 条群表达（按群隔离）`;
    }

    const kind = byId("projection-kind").value;
    const projections = snapshot.projections.filter((item) => kind === "all" || item.kind === kind);
    replaceRows("projections", projections, projectionRow);
    byId("projections-empty").hidden = projections.length > 0;
    byId("projection-caption").textContent = `最近 ${snapshot.projections.length} 段记忆`;

    replaceRows("claims", snapshot.claims, claimRow);
    byId("claims-empty").hidden = snapshot.claims.length > 0;
    byId("claim-caption").textContent = `最近 ${snapshot.claims.length} 条声明`;

    replaceRows("audit", snapshot.audit, auditRow);
    byId("audit-empty").hidden = snapshot.audit.length > 0;

    const pendingLinks = links.filter((item) => item.status === "pending").length;
    setBadgeCount("sub-badge-people", snapshot.persons.length);
    setBadgeCount("sub-badge-links", snapshot.unbound.length + pendingLinks);
    setBadgeCount("sub-badge-management", (mgmtEnabled ? (mgmt.memories || []).length : 0) + groupExprs.length);
    setBadgeCount("sub-badge-audit", previewCount + mgmtAuditCount + snapshot.audit.length);
    setBadgeCount("nav-badge-people", snapshot.persons.length);

    applySearchFilter();
  }

  function schedule() {
    clearTimeout(timer);
    const isTabActive = !window.YingyingPanel || window.YingyingPanel.getActiveTab?.() === "people";
    if (isTabActive && byId("auto")?.checked && !document.hidden) {
      timer = setTimeout(refresh, refreshInterval);
    }
  }

  async function refresh(force) {
    if (refreshing) return;
    clearTimeout(timer);
    refreshing = true;
    const button = byId("refresh");
    if (button) button.disabled = true;
    try {
      const bridge = window.AstrBotPluginView;
      if (!bridge || window.parent === window) {
        byId("people-core-state").textContent = "未连接宿主";
        notice("请从 AstrBot 的扩展功能打开盈盈面板。", "warn");
        return;
      }
      await bridge.ready();
      if (!force && byId("confirm-dialog").open) return;
      render(await bridge.apiGet("memory_people"));
      const autoEl = byId("auto");
      if (autoEl) autoEl.disabled = false;
    } catch {
      snapshot = null;
      byId("people-snapshot").hidden = true;
      byId("people-observed").textContent = "";
      byId("admin-state").hidden = true;
      byId("people-core-state").textContent = "读取失败";
      byId("people-core-state").dataset.tone = "error";
      notice("无法读取人物与记忆。请确认插件已启用，然后刷新。", "error");
    } finally {
      refreshing = false;
      if (button) button.disabled = false;
      schedule();
    }
  }

  byId("people-search")?.addEventListener("input", applySearchFilter);
  byId("right-tab-candidates")?.addEventListener("click", () => {
    rightMode = "candidates";
    renderRightColumn();
  });
  byId("right-tab-unbound")?.addEventListener("click", () => {
    rightMode = "unbound";
    renderRightColumn();
  });
  byId("right-filter-platform")?.addEventListener("change", renderRightColumn);
  byId("right-filter-query")?.addEventListener("input", renderRightColumn);
  byId("memory-status-filter").addEventListener("change", renderManagedMemories);
  byId("projection-kind").addEventListener("change", () => {
    if (!snapshot) return;
    const kind = byId("projection-kind").value;
    const projections = snapshot.projections.filter((item) => kind === "all" || item.kind === kind);
    replaceRows("projections", projections, projectionRow);
    byId("projections-empty").hidden = projections.length > 0;
    applySearchFilter();
  });
  byId("bind-new").addEventListener("click", bindToNew);
  byId("bind-existing").addEventListener("click", bindToExisting);
  byId("confirm-form").addEventListener("submit", (event) => {
    event.preventDefault();
    const errorNode = byId("confirm-error");
    if (dialogRequiresValue) {
      const nextValue = byId("confirm-value").value.trim();
      if (!nextValue) {
        errorNode.textContent = "请填写更正后的记忆内容。";
        errorNode.hidden = false;
        return;
      }
    }
    const reason = byId("confirm-reason").value.trim();
    if (!reason) {
      errorNode.textContent = "请填写依据，例如线下确认或当事人说明。";
      errorNode.hidden = false;
      return;
    }
    const result = dialogRequiresValue
      ? JSON.stringify({ value: byId("confirm-value").value.trim(), reason })
      : reason;
    byId("confirm-dialog").close(result);
  });
  byId("confirm-cancel").addEventListener("click", () => byId("confirm-dialog").close("cancel"));
  byId("confirm-dialog").addEventListener("close", () => {
    const raw = byId("confirm-dialog").returnValue;
    if (!dialogResolve) return;
    if (!raw || raw === "cancel") {
      dialogResolve(null);
      return;
    }
    if (dialogRequiresValue) {
      try {
        dialogResolve(JSON.parse(raw));
      } catch {
        dialogResolve(null);
      }
    } else {
      dialogResolve(raw);
    }
  });

  if (window.YingyingPanel?.registerModule) {
    window.YingyingPanel.registerModule("people", { refresh, schedule });
  } else {
    byId("refresh")?.addEventListener("click", () => refresh(true));
    byId("auto")?.addEventListener("change", schedule);
    document.addEventListener("visibilitychange", schedule);
    refresh();
  }
})();
