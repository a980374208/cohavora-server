(() => {
  const locale = window.AdminLocale;
  const { t } = locale;
  const TOKEN_KEY = "cohavora_org_admin_token";
  const state = {
    token: sessionStorage.getItem(TOKEN_KEY) || "",
    founder: null,
    orgCode: "",
    serverVersion: 0,
    base: { departments: [], members: [], memberVisibility: "all", crossDepartmentProfileDetails: true, orgTreeMemberCounts: false },
    draft: { departments: [], members: [], userUpdates: {}, removalReasons: {}, memberVisibility: "all", crossDepartmentProfileDetails: true, orgTreeMemberCounts: false },
    expanded: new Set(),
    viewMode: "users", // "dept" | "users" | "history"
    selectedDeptID: "",
    userFilter: "all",
    historyFilter: "all",
    deptSearch: "",
    memberSearch: "",
    allUsersSearch: "",
    historySearch: "",
    tmpSeq: 1,
    allUsersPage: 1,
    historyPage: 1,
    deptPage: 1,
    usersById: new Map(),
    baseMemberIDs: new Set(),
    departmentCounts: new Map(),
    treeMemberGroups: [],
    userCount: 0,
    orgUserCount: 0,
    recordCount: 0,
    membershipsLoaded: false,
    membershipRequest: null,
    panelRequest: null,
    panelSearchTimer: null,
    syncing: false,
    saving: false,
    needsRefresh: false,
  };

  const $ = (id) => document.getElementById(id);
  const toastMessages = new WeakMap();
  let loginError;
  let syncBarDepth = 0;
  let modalCloseTimer = null;
  let activeViewTransition = null;
  let lastRenderedViewKey = "";

  function prefersReducedMotion() {
    return typeof window.matchMedia === "function"
      && window.matchMedia("(prefers-reduced-motion: reduce)").matches;
  }

  function withViewTransition(fn) {
    if (prefersReducedMotion() || typeof document.startViewTransition !== "function") {
      fn();
      return;
    }
    if (activeViewTransition && typeof activeViewTransition.skipTransition === "function") {
      try { activeViewTransition.skipTransition(); } catch { /* ignore */ }
    }
    try {
      const vt = document.startViewTransition(fn);
      activeViewTransition = vt;
      vt.finished.finally(() => {
        if (activeViewTransition === vt) activeViewTransition = null;
      });
    } catch {
      fn();
    }
  }

  function setSyncBarActive(active) {
    syncBarDepth = Math.max(0, syncBarDepth + (active ? 1 : -1));
    const bar = $("topSyncBar");
    if (bar) bar.classList.toggle("is-active", syncBarDepth > 0);
  }

  class ConsoleError extends Error {
    constructor(source, values) {
      super();
      this.source = source;
      this.values = values;
    }

    get message() {
      return t(this.source, this.values);
    }
  }

  function clone(v) {
    return JSON.parse(JSON.stringify(v));
  }

  function escapeHtml(str) {
    return String(str ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function ht(source, values) {
    return escapeHtml(t(source, values));
  }

  function formatTime(ms) {
    if (!ms) return "—";
    const d = new Date(ms);
    if (Number.isNaN(d.getTime())) return "—";
    return d.toLocaleString(locale.active(), { dateStyle: "medium", timeStyle: "short" });
  }

  function toast(source, type = "info") {
    const message = typeof source === "function" ? source : () => t(source);
    const el = document.createElement("div");
    el.className = `toast toast-${type}`;
    el.textContent = message();
    toastMessages.set(el, message);
    $("toastContainer").appendChild(el);
    if (prefersReducedMotion()) {
      setTimeout(() => el.remove(), 4200);
      return;
    }
    setTimeout(() => el.classList.add("is-leaving"), 4000);
    setTimeout(() => el.remove(), 4200);
  }

  function genOpId() {
    return "web-" + Date.now().toString(36) + "-" + Math.random().toString(36).slice(2, 8);
  }

  const validationMessages = [
    [/department name must be 1\.\.64 characters/i, "部门名称须为 1 至 64 个字符。"],
    [/duplicate sibling department name/i, "同一上级下的部门名称不能重复。"],
    [/cannot be its own parent/i, "部门不能设为自身的上级。"],
    [/references missing parent/i, "找不到上级部门，请刷新后重试。"],
    [/department hierarchy contains a cycle/i, "部门层级不能形成循环。"],
    [/member references unknown department/i, "部分成员所属的部门已不存在，请刷新后重试。"],
    [/does not exist or is disabled/i, "部分用户已不存在或已停用，请刷新后重试。"],
  ];

  function requestError(path, status, payload) {
    const detail = `${payload?.errMsg || ""} ${payload?.errDlt || ""}`;
    if (status === 409) return new ConsoleError("组织架构已被其他操作更新，请刷新后重试。");
    if (status === 403 || /founders can log in|no organization founders configured/i.test(detail)) {
      return new ConsoleError("仅服务端指定的创始人可以执行此操作。");
    }
    if (path === "/admin/login" && status === 200 && payload) return new ConsoleError("登录失败，请检查账号和密码。");
    if (path.startsWith("/admin/user/import/")) {
      if (/get form file failed|no such file/i.test(detail)) return new ConsoleError("请先选择 JSON 或 XLSX 文件。");
      if (/decode json failed/i.test(detail)) return new ConsoleError("无法读取 JSON 文件，请检查文件格式。");
      if (/open failed|get rows failed|please check xlsx structure/i.test(detail)) {
        return new ConsoleError("无法读取 XLSX 文件，请检查工作簿和工作表格式。");
      }
      return new ConsoleError("导入失败，请检查文件后重试。");
    }
    if (path === "/admin/org/commit") {
      const validation = validationMessages.find(([pattern]) => pattern.test(detail));
      if (validation) return new ConsoleError(validation[1]);
    }
    return new ConsoleError("请求失败 ({status})", { status: payload?.errCode || status });
  }

  async function api(method, path, body = null, isFormData = false, signal) {
    const headers = { operationID: genOpId() };
    const token = state.token;
    if (token) headers.token = token;
    if (!isFormData && body !== null) headers["Content-Type"] = "application/json";
    let res;
    try {
      res = await fetch(path, {
        method,
        headers,
        signal,
        body: body === null ? undefined : isFormData ? body : JSON.stringify(body),
      });
    } catch (err) {
      if (signal?.aborted) throw err;
      throw new ConsoleError("网络请求失败，请重试。");
    }
    let payload = null;
    try {
      payload = await res.json();
    } catch {
      // A proxy or server can return an error page rather than JSON.
    }
    if (res.status === 401) {
      const error = new ConsoleError("登录已过期，请重新登录。");
      if (token === state.token) logoutLocal(error);
      throw error;
    }
    if (!res.ok || !payload || payload.errCode || (path === "/admin/login" && !payload.data?.adminToken)) {
      throw requestError(path, res.status, payload);
    }
    return payload.data;
  }

  function applyLanguage() {
    if (!$("modalBackdrop").classList.contains("hidden")) return;
    if (locale.refresh()) {
      locale.localize(document);
      setLoginError(loginError);
      for (const element of $("toastContainer").children) {
        const message = toastMessages.get(element);
        if (message) element.textContent = message();
      }
      if ($("loginSubmitBtn").disabled) $("loginSubmitBtn").textContent = t("登录中...");
      if (state.token && !$("appView").classList.contains("hidden")) renderAll();
    }
    document.querySelectorAll("[data-language-picker]").forEach((picker) => { picker.value = locale.preference(); });
  }

  function setLoginError(error) {
    loginError = error;
    const alert = $("loginError");
    alert.textContent = error?.message || "";
    alert.classList.toggle("hidden", !error);
  }

  function showLogin(error) {
    withViewTransition(() => {
      $("appView").classList.add("hidden");
      $("loginView").classList.remove("hidden");
    });
    setLoginError(error);
  }

  function showApp() {
    withViewTransition(() => {
      $("loginView").classList.add("hidden");
      $("appView").classList.remove("hidden");
    });
  }

  function logoutLocal(error) {
    state.token = "";
    state.founder = null;
    state.panelRequest?.abort();
    clearTimeout(state.panelSearchTimer);
    state.membershipsLoaded = false;
    state.membershipRequest = null;
    state.usersById.clear();
    state.syncing = false;
    state.saving = false;
    state.needsRefresh = false;
    syncBarDepth = 0;
    $("topSyncBar")?.classList.remove("is-active");
    $("appView").inert = false;
    sessionStorage.removeItem(TOKEN_KEY);
    closeModal(true);
    showLogin(error);
  }

  // ---- Draft & Diff helpers ----

  function resetDraftFromBase() {
    state.draft.departments = clone(state.base.departments);
    state.draft.members = clone(state.base.members);
    state.draft.userUpdates = {};
    state.draft.removalReasons = {};
    state.draft.memberVisibility = state.base.memberVisibility || "all";
    state.draft.crossDepartmentProfileDetails = state.base.crossDepartmentProfileDetails !== false;
    state.draft.orgTreeMemberCounts = state.base.orgTreeMemberCounts;
  }

  function formatVisLabel(v) {
    return v === "own_dept" ? t("仅可查看本部门成员") : t("可查看全部成员");
  }

  function formatDeptVisShort(v) {
    if (v === "own_dept") return t("仅本部门");
    if (v === "all") return t("可查全部");
    return t("继承默认");
  }

  function effectiveUser(user) {
    const orig = typeof user === "string" ? state.usersById.get(user) : user;
    if (!orig) return null;
    const upd = state.draft.userUpdates[orig.userID];
    return upd ? { ...orig, ...upd } : orig;
  }

  function wasInBaseOrg(user) {
    return state.membershipsLoaded ? state.baseMemberIDs.has(user.userID) : user.inOrgDirectory;
  }

  function deptById(deptID, list = state.draft.departments) {
    return list.find((d) => d.deptID === deptID) || null;
  }

  function getDescendantIds(deptID) {
    const out = new Set();
    const queue = [deptID];
    while (queue.length) {
      const cur = queue.shift();
      for (const d of state.draft.departments) {
        if (d.parentID === cur && !out.has(d.deptID)) {
          out.add(d.deptID);
          queue.push(d.deptID);
        }
      }
    }
    return out;
  }

  function getDeptBreadcrumb(deptID) {
    const names = [];
    const seen = new Set();
    let cur = deptById(deptID);
    while (cur && !seen.has(cur.deptID)) {
      seen.add(cur.deptID);
      names.unshift(cur.name);
      cur = cur.parentID ? deptById(cur.parentID) : null;
    }
    return names.join(" / ");
  }

  function computeDiff() {
    const baseDeptMap = new Map(state.base.departments.map((d) => [d.deptID, d]));
    const draftDeptMap = new Map(state.draft.departments.map((d) => [d.deptID, d]));

    const addedDepts = [];
    const modifiedDepts = [];
    const deletedDepts = [];

    for (const d of state.draft.departments) {
      const prev = baseDeptMap.get(d.deptID);
      if (!prev) {
        addedDepts.push(d);
      } else if (
        prev.name !== d.name ||
        (prev.parentID || "") !== (d.parentID || "") ||
        Number(prev.sortOrder || 0) !== Number(d.sortOrder || 0) ||
        (prev.memberVisibility || "") !== (d.memberVisibility || "")
      ) {
        modifiedDepts.push({ prev, next: d });
      }
    }
    for (const d of state.base.departments) {
      if (!draftDeptMap.has(d.deptID)) deletedDepts.push(d);
    }

    const memKey = (m) => `${m.deptID}\0${m.userID}`;
    const baseMemMap = new Map(state.base.members.map((m) => [memKey(m), m]));
    const draftMemMap = new Map(state.draft.members.map((m) => [memKey(m), m]));

    let addedMembers = 0;
    let removedMembers = 0;
    let roleChangedMembers = 0;
    for (const [k, m] of draftMemMap) {
      const prev = baseMemMap.get(k);
      if (!prev) addedMembers++;
      else if (Boolean(prev.isLeader) !== Boolean(m.isLeader)) roleChangedMembers++;
    }
    for (const k of baseMemMap.keys()) {
      if (!draftMemMap.has(k)) removedMembers++;
    }

    const baseOrgUsers = new Set(state.base.members.map((m) => m.userID));
    const draftOrgUsers = new Set(state.draft.members.map((m) => m.userID));
    const newlyJoinedOrg = [];
    const newlyLeftOrg = [];
    for (const uid of draftOrgUsers) {
      if (!baseOrgUsers.has(uid)) newlyJoinedOrg.push(uid);
    }
    for (const uid of baseOrgUsers) {
      if (!draftOrgUsers.has(uid)) newlyLeftOrg.push(uid);
    }

    const editedUsers = Object.keys(state.draft.userUpdates);
    const visibilityChanged = (state.base.memberVisibility || "all") !== (state.draft.memberVisibility || "all");
    const profileDetailsChanged = state.base.crossDepartmentProfileDetails !== state.draft.crossDepartmentProfileDetails;
    const orgCountModeChanged = state.base.orgTreeMemberCounts !== state.draft.orgTreeMemberCounts;
    const totalChanges =
      addedDepts.length +
      modifiedDepts.length +
      deletedDepts.length +
      addedMembers +
      removedMembers +
      roleChangedMembers +
      editedUsers.length +
      (visibilityChanged ? 1 : 0) +
      (profileDetailsChanged ? 1 : 0) +
      (orgCountModeChanged ? 1 : 0);

    return {
      totalChanges,
      visibilityChanged,
      profileDetailsChanged,
      orgCountModeChanged,
      addedDepts,
      modifiedDepts,
      deletedDepts,
      addedMembers,
      removedMembers,
      roleChangedMembers,
      newlyJoinedOrg,
      newlyLeftOrg,
      editedUsers,
    };
  }

  // ---- Rendering ----

  function renderAll() {
    renderHeaderAndDirtyBar();
    renderDeptTree();
    renderMainPanel();
  }

  function renderHeaderAndDirtyBar() {
    $("versionBadge").textContent = state.serverVersion ? t("版本: v{version}", { version: state.serverVersion }) : t("版本: 未初始化");
    if (state.founder) {
      const label = state.founder.nickname ? `${state.founder.nickname} (${state.founder.account})` : state.founder.account;
      $("founderLabel").textContent = t("创始人 · {name}", { name: label });
    }
    $("allUsersCountBadge").textContent = String(state.userCount);
    $("historyCountBadge").textContent = String(state.recordCount);
    $("btnViewAllUsers").classList.toggle("active", state.viewMode === "users");
    $("btnViewHistory").classList.toggle("active", state.viewMode === "history");

    const curVis = state.draft.memberVisibility || "all";
    const diff = computeDiff();
    if (diff.totalChanges > 0) {
      const parts = [];
      if (diff.visibilityChanged) parts.push(t("默认权限改为「{visibility}」", { visibility: formatVisLabel(curVis) }));
      if (diff.profileDetailsChanged) parts.push(t("跨部门资料展示变更"));
      if (diff.orgCountModeChanged) parts.push(t("组织树计数方式变更"));
      const deptDelta = diff.addedDepts.length + diff.modifiedDepts.length + diff.deletedDepts.length;
      const memDelta = diff.addedMembers + diff.removedMembers + diff.roleChangedMembers;
      if (deptDelta > 0) parts.push(t("{count} 项部门/权限变更", { count: deptDelta }));
      if (memDelta > 0) parts.push(t("{count} 项成员归属/主管变更", { count: memDelta }));
      if (diff.editedUsers.length > 0) parts.push(t("{count} 位成员职位修改", { count: diff.editedUsers.length }));
      $("dirtySummaryText").textContent = t("待应用修改：{changes}", { changes: parts.join(t("，")) });
      $("dirtyBar").classList.remove("hidden");
    } else {
      $("dirtyBar").classList.add("hidden");
    }
  }

  function countTreeMembers(parents) {
    const totals = new Map();
    function addGroup(deptIDs, count) {
      const seen = new Set();
      for (const deptID of deptIDs) {
        // The client counts strict descendants. The empty parent is the tree heading.
        let parent = parents.get(deptID);
        while (parent !== undefined && !seen.has(parent)) {
          seen.add(parent);
          totals.set(parent, (totals.get(parent) || 0) + count);
          parent = parents.get(parent);
        }
      }
    }

    if (state.membershipsLoaded) {
      for (const links of draftMembershipsByUser().values()) addGroup(links.map((m) => m.deptID), 1);
    } else {
      for (const group of state.treeMemberGroups) addGroup(group.deptIDs, group.count);
    }
    return totals;
  }

  function renderDeptTree() {
    const container = $("deptTreeContainer");
    const emptyEl = $("deptTreeEmpty");
    container.innerHTML = "";

    const depts = state.draft.departments;
    emptyEl.classList.toggle("hidden", depts.length > 0);

    const kw = state.deptSearch.trim().toLowerCase();
    const matchSet = new Set();
    if (kw) {
      for (const d of depts) {
        if (d.name.toLowerCase().includes(kw)) {
          matchSet.add(d.deptID);
          let p = d.parentID;
          while (p) {
            matchSet.add(p);
            const pd = deptById(p);
            p = pd ? pd.parentID : "";
          }
        }
      }
    }

    const byParent = new Map();
    const idSet = new Set(depts.map((d) => d.deptID));
    const parents = new Map();
    for (const d of depts) {
      const p = d.parentID && idSet.has(d.parentID) ? d.parentID : "";
      parents.set(d.deptID, p);
      if (!byParent.has(p)) byParent.set(p, []);
      byParent.get(p).push(d);
    }
    for (const list of byParent.values()) {
      list.sort((a, b) => (a.sortOrder || 0) - (b.sortOrder || 0) || a.name.localeCompare(b.name, locale.active()));
    }

    const memberCounts = state.draft.orgTreeMemberCounts ? countTreeMembers(parents) : null;
    function countText(id, depth, childCount) {
      if (depth > 0 && !childCount) return "";
      if (memberCounts) return t("{count} 人", { count: memberCounts.get(id) || 0 });
      return t(depth > 0 ? "{count} 个组" : "{count} 个部门", { count: childCount });
    }
    $("deptCountBadge").textContent = countText("", -1, (byParent.get("") || []).length);

    function renderBranch(parentID, depth) {
      const list = byParent.get(parentID) || [];
      for (const d of list) {
        if (kw && !matchSet.has(d.deptID)) continue;
        const children = byParent.get(d.deptID) || [];
        const isCollapsed = !kw && !state.expanded.has(d.deptID);
        const row = document.createElement("div");
        row.className = "tree-row" + (state.viewMode === "dept" && state.selectedDeptID === d.deptID ? " active" : "");
        row.style.paddingLeft = `${8 + depth * 18}px`;

        const toggleBtn = document.createElement(children.length ? "button" : "span");
        toggleBtn.className = "tree-toggle" + (children.length && !isCollapsed ? " is-expanded" : "");
        toggleBtn.textContent = children.length ? "▸" : "•";
        if (children.length) {
          toggleBtn.setAttribute("aria-expanded", String(!isCollapsed));
          toggleBtn.setAttribute("aria-label", t(isCollapsed ? "展开 {name}" : "折叠 {name}", { name: d.name }));
          toggleBtn.addEventListener("click", (e) => {
            e.stopPropagation();
            if (kw) return;
            if (state.expanded.has(d.deptID)) state.expanded.delete(d.deptID);
            else state.expanded.add(d.deptID);
            renderDeptTree();
          });
        } else toggleBtn.setAttribute("aria-hidden", "true");
        row.appendChild(toggleBtn);

        const nameSpan = document.createElement("span");
        nameSpan.className = "tree-name";
        nameSpan.textContent = d.name;
        nameSpan.title = d.name;
        row.appendChild(nameSpan);

        if (d.memberVisibility === "own_dept" || d.memberVisibility === "all") {
          const visTag = document.createElement("span");
          visTag.className = `tree-vis-tag ${d.memberVisibility === "own_dept" ? "tree-vis-own" : "tree-vis-all"}`;
          visTag.textContent = d.memberVisibility === "own_dept" ? t("仅本部门") : t("可查全部");
          visTag.title = t("单部门独立配置：{visibility}", { visibility: formatVisLabel(d.memberVisibility) });
          row.appendChild(visTag);
        }

        const actions = document.createElement("span");
        actions.className = "tree-row-actions";

        const addSub = document.createElement("button");
        addSub.className = "mini-btn";
        addSub.title = t("新建子部门");
        addSub.setAttribute("aria-label", addSub.title);
        addSub.textContent = "+";
        addSub.addEventListener("click", (e) => {
          e.stopPropagation();
          openDeptModal(null, d.deptID);
        });

        const editBtn = document.createElement("button");
        editBtn.className = "mini-btn";
        editBtn.title = t("编辑部门");
        editBtn.setAttribute("aria-label", editBtn.title);
        editBtn.textContent = "✎";
        editBtn.addEventListener("click", (e) => {
          e.stopPropagation();
          openDeptModal(d, d.parentID);
        });

        const delBtn = document.createElement("button");
        delBtn.className = "mini-btn danger";
        delBtn.title = t("删除部门");
        delBtn.setAttribute("aria-label", delBtn.title);
        delBtn.textContent = "×";
        delBtn.addEventListener("click", (e) => {
          e.stopPropagation();
          openDeleteDeptModal(d);
        });

        actions.append(addSub, editBtn, delBtn);
        row.appendChild(actions);

        const label = countText(d.deptID, depth, children.length);
        if (label) {
          const count = document.createElement("span");
          count.className = "tree-count";
          count.textContent = label;
          row.appendChild(count);
        }

        row.addEventListener("click", () => {
          state.viewMode = "dept";
          state.selectedDeptID = d.deptID;
          state.deptPage = 1;
          renderAll();
        });

        container.appendChild(row);
        if (children.length && !isCollapsed) {
          renderBranch(d.deptID, depth + 1);
        }
      }
    }

    renderBranch("", 0);
  }

  function renderMainPanel() {
    const applyPanelVisibility = () => {
      $("deptPanel").classList.add("hidden");
      $("allUsersPanel").classList.add("hidden");
      $("historyPanel").classList.add("hidden");

      if (state.viewMode === "history") {
        $("historyPanel").classList.remove("hidden");
      } else if (state.viewMode === "dept" && state.selectedDeptID && deptById(state.selectedDeptID)) {
        $("deptPanel").classList.remove("hidden");
        renderDeptHeading();
      } else {
        state.viewMode = "users";
        $("allUsersPanel").classList.remove("hidden");
      }
    };
    const nextViewKey = `${state.viewMode}:${state.viewMode === "dept" ? state.selectedDeptID : ""}`;
    if (lastRenderedViewKey && lastRenderedViewKey !== nextViewKey) {
      lastRenderedViewKey = nextViewKey;
      withViewTransition(applyPanelVisibility);
    } else {
      lastRenderedViewKey = nextViewKey;
      applyPanelVisibility();
    }
    refreshPanel();
  }

  function renderEmpNoDisplay(u, inDraft) {
    const inBase = wasInBaseOrg(u);
    if (!inBase && inDraft) {
      return `<span class="badge badge-neutral">${ht("应用后自动分配新工号")}</span>`;
    }
    if (u.employeeNo) {
      return `<span class="badge badge-emp">${escapeHtml(u.employeeNo)}</span>`;
    }
    return "—";
  }

  function renderDeptHeading() {
    const dept = deptById(state.selectedDeptID);
    if (!dept) return;

    $("deptBreadcrumb").textContent = t("组织架构") + " / " + getDeptBreadcrumb(dept.deptID);
    $("deptTitle").textContent = dept.name;

    const deptMembers = state.membershipsLoaded ? state.draft.members.filter((m) => m.deptID === dept.deptID) : null;
    const members = deptMembers?.length ?? state.departmentCounts.get(dept.deptID)?.members ?? 0;
    const leaders = deptMembers?.filter((m) => m.isLeader).length ?? state.departmentCounts.get(dept.deptID)?.leaders ?? 0;
    const deptVis = dept.memberVisibility || "";
    const effectiveVis = deptVis || state.draft.memberVisibility || "all";
    const visDesc = t(deptVis ? "{visibility}（本部门单独配置）" : "{visibility}（继承组织默认）", { visibility: formatVisLabel(effectiveVis) });
    $("deptMeta").textContent = t("成员 {members} 人 · 主管 {leaders} 人 · 查看权限：{visibility}", { members, leaders, visibility: visDesc });
    const deptVisSel = $("deptVisibilitySelect");
    if (deptVisSel) {
      deptVisSel.options[0].textContent = t("继承组织默认（{visibility}）", { visibility: formatDeptVisShort(state.draft.memberVisibility || "all") });
      deptVisSel.value = deptVis;
    }
  }

  function renderDeptDetailPanel(data) {
    const dept = deptById(state.selectedDeptID);
    const memberships = draftMembershipsByUser();
    const tbody = $("deptMembersBody");
    tbody.innerHTML = "";
    showPanelEmpty("deptMembersEmpty", data.rows.length > 0, t("暂无匹配的部门成员。"));
    renderPager($("deptMembersPager"), data, (page) => { state.deptPage = page; refreshPanel(); });

    for (const raw of data.rows) {
      const u = effectiveUser(raw);
      const m = userMemberships(raw, memberships).find((link) => link.deptID === dept.deptID);
      if (!m) continue;
      const displayName = u.nickname || u.account || u.userID;
      const tr = document.createElement("tr");
      tr.innerHTML = `
        <td>
          <div class="user-cell">
            <span class="avatar">${escapeHtml(displayName.slice(0, 1).toUpperCase())}</span>
            <div>
              <div><strong>${escapeHtml(displayName)}</strong></div>
              <div class="user-sub">${escapeHtml(u.email || u.userID)}</div>
            </div>
          </div>
        </td>
        <td>${escapeHtml(u.account || "—")}</td>
        <td>${renderEmpNoDisplay(u, true)}</td>
        <td>${escapeHtml(u.jobTitle || "—")}</td>
        <td>
          <span class="badge ${m.isLeader ? "badge-leader" : "badge-neutral"}">${ht(m.isLeader ? "部门主管" : "成员")}</span>
        </td>
        <td class="col-actions"></td>
      `;
      const actTd = tr.querySelector(".col-actions");

      const editJobBtn = document.createElement("button");
      editJobBtn.className = "btn btn-ghost btn-sm";
      editJobBtn.textContent = t("职位");
      editJobBtn.addEventListener("click", () => openUserEditModal(raw));

      const toggleLeaderBtn = document.createElement("button");
      toggleLeaderBtn.className = "btn btn-ghost btn-sm";
      toggleLeaderBtn.textContent = m.isLeader ? t("取消主管") : t("设为主管");
      toggleLeaderBtn.addEventListener("click", () => withMemberships(() => {
        const draft = state.draft.members.find((link) => link.deptID === dept.deptID && link.userID === u.userID);
        if (draft) draft.isLeader = !draft.isLeader;
        renderAll();
      }));

      const removeBtn = document.createElement("button");
      removeBtn.className = "btn btn-danger-ghost btn-sm";
      removeBtn.textContent = t("移出");
      removeBtn.addEventListener("click", () => withMemberships(() => {
        state.usersById.set(raw.userID, raw);
        const remainingDepts = state.draft.members.filter(
          (x) => x.userID === u.userID && x.deptID !== dept.deptID
        );
        if (remainingDepts.length === 0 && wasInBaseOrg(u)) {
          openRemoveFromOrgModal(u, dept);
        } else {
          state.draft.members = state.draft.members.filter(
            (x) => !(x.deptID === dept.deptID && x.userID === u.userID)
          );
          renderAll();
        }
      }));

      actTd.append(editJobBtn, " ", toggleLeaderBtn, " ", removeBtn);
      tbody.appendChild(tr);
    }
  }

  function renderPager(pager, { page, pageSize, total }, onPage) {
    const pages = Math.max(1, Math.ceil(total / pageSize));
    pager.classList.toggle("hidden", pages === 1);
    const previous = makeBtn(t("上一页"), "btn-secondary btn-sm", () => {
      onPage(page - 1);
    });
    const next = makeBtn(t("下一页"), "btn-secondary btn-sm", () => {
      onPage(page + 1);
    });
    previous.disabled = page === 1;
    next.disabled = page === pages;
    const status = document.createElement("span");
    status.textContent = t("第 {page} / {pages} 页", { page, pages });
    pager.replaceChildren(previous, status, next);
  }

  function showPanelEmpty(id, hasRows, message) {
    const empty = $(id);
    empty.textContent = message;
    empty.classList.toggle("hidden", hasRows);
  }

  function draftMembershipsByUser() {
    if (!state.membershipsLoaded) return null;
    const result = new Map();
    for (const link of state.draft.members) {
      if (!result.has(link.userID)) result.set(link.userID, []);
      result.get(link.userID).push(link);
    }
    return result;
  }

  function userMemberships(user, draft) {
    return draft ? draft.get(user.userID) || [] : user.memberships || [];
  }

  function membershipChanges(matches) {
    const include = [];
    const exclude = [];
    if (state.membershipsLoaded) {
      const before = new Set(state.base.members.filter(matches).map((m) => m.userID));
      const after = new Set(state.draft.members.filter(matches).map((m) => m.userID));
      for (const id of after) if (!before.has(id)) include.push(id);
      for (const id of before) if (!after.has(id)) exclude.push(id);
    }
    return { include, exclude };
  }

  function queryUserPage({ page, search, scope, department, searchDepartmentNames }, signal) {
    const query = { page, search, scope, department };
    if (department || scope === "in_org" || scope === "external") {
      Object.assign(query, membershipChanges((m) => !department || m.deptID === department));
    }
    if (scope === "department") {
      const leaders = membershipChanges((m) => m.deptID === department && m.isLeader);
      query.leaderInclude = leaders.include;
      query.leaderExclude = leaders.exclude;
    }
    const keyword = search.trim().toLowerCase();
    if (keyword) {
      if (searchDepartmentNames) {
        const matchingDepartments = new Set(state.draft.departments.filter((d) => d.name.toLowerCase().includes(keyword)).map((d) => d.deptID));
        const changes = membershipChanges((m) => matchingDepartments.has(m.deptID));
        query.searchDepartmentIDs = [...matchingDepartments];
        query.searchDeptInclude = changes.include;
        query.searchDeptExclude = changes.exclude;
      }
      if (scope !== "candidates") {
        query.draftTitles = Object.fromEntries(Object.entries(state.draft.userUpdates).map(([id, update]) => [id, update.jobTitle]));
      }
    }
    return api("POST", "/admin/org/users/query", query, false, signal);
  }

  function queryEmployeeRecords(params, signal) {
    return api("GET", "/admin/org/employee_records?" + new URLSearchParams(params), null, false, signal);
  }

  const panels = {
    users: { body: "allUsersBody", empty: "allUsersEmpty", pager: "allUsersPager", page: "allUsersPage", render: renderAllUsersPanel,
      load: (signal) => queryUserPage({ page: state.allUsersPage, search: state.allUsersSearch, scope: state.userFilter, searchDepartmentNames: true }, signal) },
    dept: { body: "deptMembersBody", empty: "deptMembersEmpty", pager: "deptMembersPager", page: "deptPage", render: renderDeptDetailPanel,
      load: (signal) => queryUserPage({ page: state.deptPage, search: state.memberSearch, scope: "department", department: state.selectedDeptID }, signal) },
    history: { body: "historyBody", empty: "historyEmpty", pager: "historyPager", page: "historyPage", render: renderHistoryPanel,
      load: (signal) => queryEmployeeRecords({ page: state.historyPage, search: state.historySearch, status: state.historyFilter }, signal) },
  };

  async function refreshPanel() {
    clearTimeout(state.panelSearchTimer);
    state.panelRequest?.abort();
    const request = new AbortController();
    state.panelRequest = request;
    const panel = panels[state.viewMode];
    $(panel.body).replaceChildren();
    $(panel.pager).classList.add("hidden");
    showPanelEmpty(panel.empty, false, t("正在加载…"));
    setSyncBarActive(true);
    try {
      const data = await panel.load(request.signal);
      if (request.signal.aborted) return;
      state[panel.page] = data.page;
      panel.render(data);
    } catch (err) {
      if (!request.signal.aborted) showPanelEmpty(panel.empty, false, err.message || t("加载失败。请刷新重试。"));
    } finally {
      setSyncBarActive(false);
    }
  }

  function schedulePanelSearch() {
    state.panelRequest?.abort();
    clearTimeout(state.panelSearchTimer);
    state.panelSearchTimer = setTimeout(refreshPanel, 200);
  }

  async function withMemberships(action) {
    if (state.syncing || state.needsRefresh) {
      toast("请先刷新组织数据。", "error");
      return;
    }
    try {
      if (!state.membershipsLoaded) {
        if (!state.membershipRequest) {
          const version = state.serverVersion;
          const token = state.token;
          const request = api("GET", "/admin/org/memberships").then((data) => {
            if (token !== state.token || state.membershipRequest !== request) throw new ConsoleError("组织数据加载已取消。");
            if (version !== state.serverVersion || version !== data.treeVersion) throw new ConsoleError("组织架构已更新，请刷新后重试。");
            state.base.members = data.members;
            state.draft.members = clone(data.members);
            state.baseMemberIDs = new Set(data.members.map((m) => m.userID));
            state.membershipsLoaded = true;
          }).finally(() => {
            if (state.membershipRequest === request) state.membershipRequest = null;
          });
          state.membershipRequest = request;
        }
        await state.membershipRequest;
      }
      if (state.token && !state.syncing) await action();
    } catch (err) {
      if (state.token) toast(() => err.message || t("加载成员关系失败。"), "error");
    }
  }

  function renderAllUsersPanel(data) {
    const memberships = draftMembershipsByUser();
    const changes = membershipChanges(() => true);
    const inOrgCount = state.orgUserCount + changes.include.length - changes.exclude.length;
    const extCount = state.userCount - inOrgCount;
    $("allUsersMeta").textContent = t("共 {total} 位注册用户 · 组织成员 {members} 人（客户端显示组织架构）· 外部用户 {external} 人（客户端不显示组织架构）",
      { total: state.userCount, members: inOrgCount, external: extCount });

    const tbody = $("allUsersBody");
    tbody.innerHTML = "";
    showPanelEmpty("allUsersEmpty", data.rows.length > 0, t("未找到匹配的用户。"));
    renderPager($("allUsersPager"), data, (page) => { state.allUsersPage = page; refreshPanel(); });

    for (const raw of data.rows) {
      const u = effectiveUser(raw);
      const displayName = u.nickname || u.account || u.userID;
      const mems = userMemberships(raw, memberships);

      const tr = document.createElement("tr");
      const tagsHtml = mems.length
        ? mems
            .map((m) => {
              const d = deptById(m.deptID);
              const label = (d ? d.name : m.deptID) + (m.isLeader ? t(" ★主管") : "");
              return `<span class="badge badge-accent">${escapeHtml(label)}</span>`;
            })
            .join("")
        : (u.employeeNo && !wasInBaseOrg(u))
          ? `<span class="badge badge-removed">${ht("已移出组织（工号归档）")}</span>`
          : `<span class="badge badge-external">${ht("无组织架构（外部用户）")}</span>`;

      const empSub =
        !wasInBaseOrg(u) && mems.length > 0
          ? t("应用后自动分配新工号")
          : u.employeeNo
            ? t(mems.length === 0 ? "工号: {number}（已归档）" : "工号: {number}", { number: u.employeeNo })
            : t("尚未加入组织");

      tr.innerHTML = `
        <td>
          <div class="user-cell">
            <span class="avatar">${escapeHtml(displayName.slice(0, 1).toUpperCase())}</span>
            <div>
              <div><strong>${escapeHtml(displayName)}</strong></div>
              <div class="user-sub">${escapeHtml(u.email || u.signature || u.userID)}</div>
            </div>
          </div>
        </td>
        <td>${escapeHtml(u.account || "—")}</td>
        <td>
          <div>${escapeHtml(u.jobTitle || "—")}</div>
          <div class="user-sub">${escapeHtml(empSub)}</div>
        </td>
        <td><div class="tag-list">${tagsHtml}</div></td>
        <td class="col-actions"></td>
      `;
      const editBtn = document.createElement("button");
      editBtn.className = "btn btn-secondary btn-sm";
      editBtn.textContent = t("分配部门 / 职位");
      editBtn.addEventListener("click", () => openUserEditModal(raw));
      tr.querySelector(".col-actions").appendChild(editBtn);
      tbody.appendChild(tr);
    }
  }

  function renderHistoryPanel(data) {
    $("historyMeta").textContent = t("共 {total} 条工号记录 · 当前匹配 {matches} 条（工号永久保留且永不复用）", { total: state.recordCount, matches: data.total });
    const tbody = $("historyBody");
    tbody.innerHTML = "";
    showPanelEmpty("historyEmpty", data.rows.length > 0, t("暂无匹配的工号分配或移出记录。"));
    renderPager($("historyPager"), data, (page) => { state.historyPage = page; refreshPanel(); });

    for (const r of data.rows) {
      const isRemoved = r.status === 2;
      const tr = document.createElement("tr");
      tr.innerHTML = `
        <td><span class="badge badge-emp">${escapeHtml(r.employeeNo)}</span></td>
        <td>
          <div><strong>${escapeHtml(r.nickname || r.account || r.userID)}</strong></div>
          <div class="user-sub">${ht("账号: {account}", { account: r.account || "—" })}</div>
        </td>
        <td>
          <span class="badge ${isRemoved ? "badge-removed" : "badge-accent"}">${ht(isRemoved ? "已移出组织" : "在职")}</span>
        </td>
        <td>
          <div>${escapeHtml((r.deptNames || []).join(" / ") || "—")}</div>
          <div class="user-sub">${escapeHtml(r.jobTitle || t("未设职位"))}</div>
        </td>
        <td>
          <div class="user-sub">${ht("加入：{time}", { time: formatTime(r.joinedAtMs) })}</div>
          ${isRemoved ? `<div class="user-sub">${ht("移出：{time}", { time: formatTime(r.removedAtMs) })}</div>` : ""}
        </td>
        <td>
          ${isRemoved ? `<div>${escapeHtml(r.removedReason || t("（未填写原因）"))}</div>${r.removedByAccount ? `<div class="user-sub">${ht("操作人：{account}", { account: r.removedByAccount })}</div>` : ""}` : `<span class="user-sub">—</span>`}
        </td>
      `;
      tbody.appendChild(tr);
    }
  }

  // ---- Modals ----

  function openModal(title, bodyEl, footerButtons) {
    clearTimeout(modalCloseTimer);
    modalCloseTimer = null;
    $("modalTitle").textContent = title;
    const body = $("modalBody");
    body.innerHTML = "";
    body.appendChild(bodyEl);
    const footer = $("modalFooter");
    footer.innerHTML = "";
    for (const btn of footerButtons) footer.appendChild(btn);
    const backdrop = $("modalBackdrop");
    backdrop.classList.remove("is-closing");
    backdrop.classList.remove("hidden");
  }

  function closeModal(immediate = false) {
    if (state.saving) return;
    const backdrop = $("modalBackdrop");
    if (backdrop.classList.contains("hidden")) return;
    clearTimeout(modalCloseTimer);
    const finishClose = () => {
      modalCloseTimer = null;
      backdrop.classList.add("hidden");
      backdrop.classList.remove("is-closing");
      if ($("modalBody").querySelector(".org-settings")) $("btnOrgSettings").focus();
      applyLanguage();
    };
    if (immediate || prefersReducedMotion()) {
      finishClose();
      return;
    }
    backdrop.classList.add("is-closing");
    modalCloseTimer = setTimeout(finishClose, 140);
  }

  function makeBtn(text, cls, onClick) {
    const b = document.createElement("button");
    b.type = "button";
    b.className = `btn ${cls}`;
    b.textContent = text;
    b.addEventListener("click", onClick);
    return b;
  }

  function openOrgSettings() {
    const content = $("orgSettingsTemplate").content.firstElementChild.cloneNode(true);
    locale.localize(content);
    const visibilityButtons = content.querySelectorAll("[data-vis]");
    const profileDetails = content.querySelector("#crossDepartmentProfileDetails");
    const countMode = content.querySelector("#orgTreeCountMode");
    let memberVisibility = state.draft.memberVisibility || "all";

    function updateVisibilityButtons() {
      for (const button of visibilityButtons) {
        const selected = button.dataset.vis === memberVisibility;
        button.classList.toggle("active", selected);
        button.setAttribute("aria-pressed", String(selected));
      }
    }

    for (const button of visibilityButtons) {
      button.addEventListener("click", () => {
        memberVisibility = button.dataset.vis;
        updateVisibilityButtons();
      });
    }
    updateVisibilityButtons();
    profileDetails.checked = state.draft.crossDepartmentProfileDetails !== false;
    countMode.value = state.draft.orgTreeMemberCounts ? "members" : "children";

    openModal(t("组织设置"), content, [
      makeBtn(t("取消"), "btn-secondary", closeModal),
      makeBtn(t("确认修改"), "btn-primary", () => {
        state.draft.memberVisibility = memberVisibility;
        state.draft.crossDepartmentProfileDetails = profileDetails.checked;
        state.draft.orgTreeMemberCounts = countMode.value === "members";
        closeModal();
        renderAll();
      }),
    ]);
    content.querySelector('[aria-pressed="true"]').focus();
  }

  function openRemoveFromOrgModal(user, dept) {
    const existingReason = state.draft.removalReasons[user.userID] || "";
    const wrap = document.createElement("div");
    wrap.innerHTML = `
      <p style="margin:0 0 10px;">
        ${ht("将 {name}（{identity}）从最后一个部门「{department}」移出后，该用户将离开组织架构。", {
          name: user.nickname || user.account, identity: accountIdentity(user), department: dept.name,
        })}
      </p>
      <div class="diff-box" style="margin-bottom:12px;">
        <div>${ht("• 移出后将保留该用户的原工号与个人信息，但该工号将永久归档不再复用。")}</div>
        <div>${ht("• 若该用户后续再次加入组织，将自动分配全新工号；历史工号与移出原因保留可查。")}</div>
      </div>
      <div class="field" style="margin-bottom:0;">
        <label for="mRemoveReason">${ht("移出原因（可选，创始人与该用户本人可查看）")}</label>
        <textarea id="mRemoveReason" rows="3" maxlength="300" placeholder="${ht("例如：岗位调整、项目结束、离职等（可留空）")}">${escapeHtml(existingReason)}</textarea>
      </div>
    `;

    openModal(t("移出组织架构"), wrap, [
      makeBtn(t("取消"), "btn-secondary", closeModal),
      makeBtn(t("确认移出（暂存）"), "btn-danger", () => {
        const reason = wrap.querySelector("#mRemoveReason").value.trim();
        state.draft.members = state.draft.members.filter(
          (x) => !(x.deptID === dept.deptID && x.userID === user.userID)
        );
        if (reason) state.draft.removalReasons[user.userID] = reason;
        else delete state.draft.removalReasons[user.userID];
        closeModal();
        renderAll();
      }),
    ]);
    setTimeout(() => wrap.querySelector("#mRemoveReason").focus(), 20);
  }

  function accountIdentity(user) {
    const account = t("账号 {account}", { account: user.account });
    return user.employeeNo ? `${account} · ${t("工号 {number}", { number: user.employeeNo })}` : account;
  }

  function openDeptModal(editingDept, defaultParentID = "") {
    const isEdit = Boolean(editingDept);
    const blockedParents = isEdit ? getDescendantIds(editingDept.deptID) : new Set();
    if (isEdit) blockedParents.add(editingDept.deptID);

    const wrap = document.createElement("div");
    wrap.innerHTML = `
      <div class="field">
        <label for="mDeptName">${ht("部门名称 *")}</label>
        <input id="mDeptName" type="text" maxlength="64" placeholder="${ht("例如：研发中心")}" value="${escapeHtml(isEdit ? editingDept.name : "")}" />
      </div>
      <div class="field-row">
        <div class="field">
          <label for="mDeptParent">${ht("上级部门")}</label>
          <select id="mDeptParent">
            <option value="">${ht("（顶级部门）")}</option>
          </select>
        </div>
        <div class="field">
          <label for="mDeptSort">${ht("排序号（数字越小越靠前）")}</label>
          <input id="mDeptSort" type="number" value="${isEdit ? Number(editingDept.sortOrder || 0) : state.draft.departments.length}" />
        </div>
      </div>
      <div class="field">
        <label for="mDeptVis">${ht("本部门成员查看权限（限制模式仅显示本部门及上级路径）")}</label>
        <select id="mDeptVis">
          <option value="">${ht("继承组织默认（当前：{visibility}）", { visibility: formatVisLabel(state.draft.memberVisibility || "all") })}</option>
          <option value="all">${ht("可查看全部部门成员（单独配置）")}</option>
          <option value="own_dept">${ht("仅可查看本部门成员（单独配置）")}</option>
        </select>
      </div>
      <div id="mDeptErr" class="alert alert-error hidden"></div>
    `;

    const sel = wrap.querySelector("#mDeptParent");
    const visSel = wrap.querySelector("#mDeptVis");
    visSel.value = isEdit ? editingDept.memberVisibility || "" : "";
    for (const d of state.draft.departments) {
      if (blockedParents.has(d.deptID)) continue;
      const opt = document.createElement("option");
      opt.value = d.deptID;
      opt.textContent = getDeptBreadcrumb(d.deptID);
      sel.appendChild(opt);
    }
    sel.value = isEdit ? editingDept.parentID || "" : defaultParentID || "";

    const save = () => {
      const name = wrap.querySelector("#mDeptName").value.trim();
      const parentID = sel.value;
      const sortOrder = parseInt(wrap.querySelector("#mDeptSort").value, 10) || 0;
      const memberVisibility = visSel.value || "";
      const errEl = wrap.querySelector("#mDeptErr");

      if (!name) {
        errEl.textContent = t("部门名称不能为空。");
        errEl.classList.remove("hidden");
        return;
      }
      const dup = state.draft.departments.find(
        (d) =>
          (!isEdit || d.deptID !== editingDept.deptID) &&
          (d.parentID || "") === parentID &&
          d.name.trim().toLowerCase() === name.toLowerCase()
      );
      if (dup) {
        errEl.textContent = t("同一上级下已存在名为「{name}」的部门。", { name });
        errEl.classList.remove("hidden");
        return;
      }

      if (isEdit) {
        editingDept.name = name;
        editingDept.parentID = parentID;
        editingDept.sortOrder = sortOrder;
        editingDept.memberVisibility = memberVisibility;
      } else {
        const newDept = {
          deptID: `tmp_dept_${state.tmpSeq++}`,
          parentID,
          name,
          sortOrder,
          memberVisibility,
        };
        state.draft.departments.push(newDept);
        if (parentID) state.expanded.add(parentID);
        state.viewMode = "dept";
        state.selectedDeptID = newDept.deptID;
      }
      closeModal();
      renderAll();
    };

    openModal(isEdit ? t("编辑部门") : defaultParentID ? t("新建子部门") : t("新建顶级部门"), wrap, [
      makeBtn(t("取消"), "btn-secondary", closeModal),
      makeBtn(t("确定"), "btn-primary", save),
    ]);
    setTimeout(() => wrap.querySelector("#mDeptName").focus(), 20);
  }

  function openDeleteDeptModal(dept) {
    withMemberships(() => showDeleteDeptModal(dept));
  }

  function showDeleteDeptModal(dept) {
    const descendants = getDescendantIds(dept.deptID);
    const allRemoved = new Set([dept.deptID, ...descendants]);
    const affectedMembers = state.draft.members.filter((m) => allRemoved.has(m.deptID)).length;

    const wrap = document.createElement("div");
    wrap.innerHTML = `
      <p style="margin:0 0 10px;">${ht("确认删除部门 {department}？", { department: dept.name })}</p>
      <div class="diff-box">
        ${descendants.size ? `<div>${ht("• 将同时删除其下级 {count} 个子部门。", { count: descendants.size })}</div>` : ""}
        <div>${ht("• 将解除 {count} 条部门成员归属（不会删除用户账号与历史工号）。", { count: affectedMembers })}</div>
        <div>${ht("• 若有成员因此退出全部部门，点击「确认应用并通知客户端」时可为其填写移出原因。")}</div>
      </div>
    `;

    openModal(t("删除部门"), wrap, [
      makeBtn(t("取消"), "btn-secondary", closeModal),
      makeBtn(t("确认删除"), "btn-danger", () => {
        state.draft.departments = state.draft.departments.filter((d) => !allRemoved.has(d.deptID));
        state.draft.members = state.draft.members.filter((m) => !allRemoved.has(m.deptID));
        if (allRemoved.has(state.selectedDeptID)) {
          state.selectedDeptID = state.draft.departments[0]?.deptID || "";
          state.viewMode = state.selectedDeptID ? "dept" : "users";
        }
        closeModal();
        renderAll();
      }),
    ]);
  }

  function openAddMembersModal() {
    const dept = deptById(state.selectedDeptID);
    if (!dept) return;
    withMemberships(() => showAddMembersModal(dept));
  }

  function showAddMembersModal(dept) {
    const selected = new Set();

    const wrap = document.createElement("div");
    wrap.innerHTML = `
      <div class="field" style="margin-bottom:8px;">
        <label for="mPickSearch">${ht("向「{department}」添加成员（新进入组织的成员应用后自动分配唯一工号，不可修改）", { department: dept.name })}</label>
        <input id="mPickSearch" type="search" placeholder="${ht("搜索姓名、账号或工号...")}" />
      </div>
      <div id="mPickList" class="check-list"></div>
      <div id="mPickPager" class="table-toolbar hidden" aria-label="${ht("分页")}"></div>
    `;

    const listEl = wrap.querySelector("#mPickList");
    const searchInput = wrap.querySelector("#mPickSearch");

    const draft = draftMembershipsByUser();
    const pager = wrap.querySelector("#mPickPager");
    let request;
    let searchTimer;

    async function renderCandidates(page) {
      clearTimeout(searchTimer);
      request?.abort();
      const current = new AbortController();
      request = current;
      listEl.textContent = t("正在加载…");
      pager.classList.add("hidden");
      let data;
      try {
        data = await queryUserPage({ page, search: searchInput.value, scope: "candidates", department: dept.deptID }, current.signal);
      } catch (err) {
        if (!current.signal.aborted) listEl.textContent = err.message || t("加载候选用户失败。");
        return;
      }
      if (current.signal.aborted || !wrap.isConnected) return;
      listEl.textContent = data.rows.length ? "" : t("没有可添加的候选用户。");
      renderPager(pager, data, renderCandidates);

      for (const u of data.rows) {
        const curDepts = userMemberships(u, draft).map((m) => deptById(m.deptID)?.name || m.deptID);
        const item = document.createElement("label");
        item.className = "check-item";
        const cb = document.createElement("input");
        cb.type = "checkbox";
        cb.checked = selected.has(u.userID);
        cb.addEventListener("change", () => {
          if (cb.checked) {
            selected.add(u.userID);
            state.usersById.set(u.userID, u);
          } else selected.delete(u.userID);
        });
        const info = document.createElement("div");
        const statusDesc = curDepts.length
          ? t("当前部门：{departments}", { departments: curDepts.join(" / ") }) + (u.employeeNo ? ` · ${t("工号 {number}", { number: u.employeeNo })}` : "")
          : u.employeeNo
            ? t("曾移出组织（原工号 {number} 已归档，重新加入将分配新工号）", { number: u.employeeNo })
            : t("当前为外部用户（加入后自动分配工号）");
        info.innerHTML = `
          <div><strong>${escapeHtml(u.nickname || u.account)}</strong> <span class="user-sub">(${escapeHtml(u.account)})</span></div>
          <div class="user-sub">${escapeHtml(statusDesc)}</div>
        `;
        item.append(cb, info);
        listEl.appendChild(item);
      }
    }

    searchInput.addEventListener("input", () => {
      request?.abort();
      clearTimeout(searchTimer);
      searchTimer = setTimeout(() => { if (wrap.isConnected) renderCandidates(1); }, 200);
    });

    openModal(t("添加部门成员"), wrap, [
      makeBtn(t("取消"), "btn-secondary", closeModal),
      makeBtn(t("加入部门"), "btn-primary", () => {
        for (const uid of selected) {
          state.draft.members.push({
            deptID: dept.deptID,
            userID: uid,
            isLeader: false,
            sortOrder: 0,
          });
          delete state.draft.removalReasons[uid];
        }
        closeModal();
        renderAll();
      }),
    ]);
    renderCandidates(1);
  }

  function openUserEditModal(raw) {
    withMemberships(() => {
      state.usersById.set(raw.userID, raw);
      showUserEditModal(effectiveUser(raw));
    });
  }

  function showUserEditModal(user) {
    const curDeptSet = new Set(state.draft.members.filter((m) => m.userID === user.userID).map((m) => m.deptID));
    const currentMemberships = new Map(state.draft.members.filter((m) => m.userID === user.userID).map((m) => [m.deptID, m]));
    const inBase = wasInBaseOrg(user);
    const existingReason = state.draft.removalReasons[user.userID] || "";

    const empDisplay =
      !inBase && curDeptSet.size > 0
        ? t("应用后由系统自动分配新工号（不可修改）")
        : user.employeeNo || t("尚未加入组织（拉入组织时自动分配）");

    const wrap = document.createElement("div");
    wrap.innerHTML = `
      <div class="field-row">
        <div class="field">
          <label>${ht("账号（只读）")}</label>
          <input type="text" value="${escapeHtml(user.account || "")}" disabled />
        </div>
        <div class="field">
          <label>${ht("工号（系统自动分配，不可修改）")}</label>
          <input type="text" value="${escapeHtml(empDisplay)}" disabled />
        </div>
      </div>
      <div class="field">
        <label for="mUJob">${ht("职位（仅创始人可修改）")}</label>
        <input id="mUJob" type="text" maxlength="64" placeholder="${ht("例如：客户端架构师、产品经理...")}" value="${escapeHtml(user.jobTitle || "")}" />
      </div>
      <div class="field-row">
        <div class="field">
          <label>${ht("昵称（用户自行维护）")}</label>
          <input type="text" value="${escapeHtml(user.nickname || "—")}" disabled />
        </div>
        <div class="field">
          <label>${ht("邮箱（用户自行维护）")}</label>
          <input type="text" value="${escapeHtml(user.email || "—")}" disabled />
        </div>
      </div>
      <div class="field-row">
        <div class="field">
          <label>${ht("手机号（用户自行维护）")}</label>
          <input type="text" value="${escapeHtml(user.phone || "—")}" disabled />
        </div>
        <div class="field">
          <label>${ht("个性签名（用户自行维护）")}</label>
          <input type="text" value="${escapeHtml(user.signature || "—")}" disabled />
        </div>
      </div>
      <div class="readonly-hint">${ht("说明：工号在拉入组织时由系统自动分配且永不复用；昵称、邮箱、手机号与个性签名由用户在客户端自行修改。")}</div>
      <div class="field" style="margin-bottom:0;">
        <label>${ht("所属部门（不勾选任何部门即为外部用户，客户端不显示组织架构）")}</label>
        <div id="mUDepts" class="check-list"></div>
      </div>
      <div id="mURemoveReasonWrap" class="reason-box ${inBase && curDeptSet.size === 0 ? "" : "hidden"}">
        <div class="reason-item">
          <label for="mURemoveReason">${ht("移出组织原因（可选，保留原工号并归档记录）")}</label>
          <input id="mURemoveReason" type="text" maxlength="300" placeholder="${ht("可填写移出组织原因（留空亦可）")}" value="${escapeHtml(existingReason)}" />
        </div>
      </div>
      <div class="field" style="margin-top:12px;margin-bottom:0;">
        <label id="mUHistoryTitle">${ht("历史工号与组织变动记录")}</label>
        <div id="mUHistoryRows" class="history-mini-list"></div>
        <div id="mUHistoryPager" class="table-toolbar hidden" aria-label="${ht("分页")}"></div>
      </div>
    `;

    const deptListEl = wrap.querySelector("#mUDepts");
    const reasonWrap = wrap.querySelector("#mURemoveReasonWrap");
    const chosenDepts = new Set(curDeptSet);

    const syncReasonVisibility = () => {
      if (inBase && chosenDepts.size === 0) {
        reasonWrap.classList.remove("hidden");
      } else {
        reasonWrap.classList.add("hidden");
      }
    };

    if (!state.draft.departments.length) {
      deptListEl.innerHTML = `<div class="empty-hint">${ht("暂未创建部门，请先在左侧创建部门。")}</div>`;
    } else {
      for (const d of state.draft.departments) {
        const item = document.createElement("label");
        item.className = "check-item";
        const cb = document.createElement("input");
        cb.type = "checkbox";
        cb.checked = chosenDepts.has(d.deptID);
        cb.addEventListener("change", () => {
          if (cb.checked) chosenDepts.add(d.deptID);
          else chosenDepts.delete(d.deptID);
          syncReasonVisibility();
        });
        const label = document.createElement("span");
        label.textContent = getDeptBreadcrumb(d.deptID);
        item.append(cb, label);
        deptListEl.appendChild(item);
      }
    }

    openModal(t("分配部门与编辑职位"), wrap, [
      makeBtn(t("取消"), "btn-secondary", closeModal),
      makeBtn(t("暂存修改"), "btn-primary", () => {
        const orig = state.usersById.get(user.userID);
        const nextJob = wrap.querySelector("#mUJob").value.trim();

        if (nextJob !== (orig.jobTitle || "")) {
          state.draft.userUpdates[user.userID] = {
            userID: user.userID,
            jobTitle: nextJob,
          };
        } else {
          delete state.draft.userUpdates[user.userID];
        }

        state.draft.members = state.draft.members.filter((m) => m.userID !== user.userID);
        for (const did of chosenDepts) {
          state.draft.members.push({
            deptID: did,
            userID: user.userID,
            isLeader: currentMemberships.get(did)?.isLeader || false,
            sortOrder: currentMemberships.get(did)?.sortOrder || 0,
          });
        }

        if (inBase && chosenDepts.size === 0) {
          const reason = wrap.querySelector("#mURemoveReason").value.trim();
          if (reason) state.draft.removalReasons[user.userID] = reason;
          else delete state.draft.removalReasons[user.userID];
        } else {
          delete state.draft.removalReasons[user.userID];
        }

        closeModal();
        renderAll();
      }),
    ]);
    const historyTitle = wrap.querySelector("#mUHistoryTitle");
    const historyRows = wrap.querySelector("#mUHistoryRows");
    const historyPager = wrap.querySelector("#mUHistoryPager");
    async function loadUserHistory(page) {
      historyRows.textContent = t("正在加载…");
      historyPager.classList.add("hidden");
      try {
        const data = await queryEmployeeRecords({ page, userID: user.userID });
        if (!wrap.isConnected) return;
        historyTitle.textContent = t("历史工号与组织变动记录（{count} 条）", { count: data.total });
        historyRows.innerHTML = data.rows.map((r) => {
          const removed = r.status === 2;
          return `<div class="history-mini-item">
            <span class="badge badge-emp">${escapeHtml(r.employeeNo)}</span>
            <span class="badge ${removed ? "badge-removed" : "badge-accent"}">${ht(removed ? "已移出" : "在职")}</span>
            <span class="user-sub">${ht("加入 {time}", { time: formatTime(r.joinedAtMs) })}${removed ? ` · ${ht("移出 {time}", { time: formatTime(r.removedAtMs) })}` : ""}</span>
            ${removed ? `<div class="user-sub">${ht("移出原因：{reason}", { reason: r.removedReason || t("（未填写）") })}</div>` : ""}
          </div>`;
        }).join("");
        renderPager(historyPager, data, loadUserHistory);
      } catch (err) {
        if (wrap.isConnected) historyRows.textContent = err.message || t("加载工号记录失败。");
      }
    }
    loadUserHistory(1);
  }

  function openApplyConfirmModal() {
    if (state.syncing || state.needsRefresh) {
      toast("请先刷新组织数据。", "error");
      return;
    }
    const diff = computeDiff();
    if (diff.totalChanges === 0) {
      toast("当前没有待应用的修改。");
      return;
    }
    const treeChanged = diff.totalChanges > Number(diff.visibilityChanged) + Number(diff.profileDetailsChanged) + Number(diff.orgCountModeChanged);
    if (treeChanged && !state.membershipsLoaded) {
      withMemberships(openApplyConfirmModal);
      return;
    }
    const wrap = document.createElement("div");
    const items = [];
    if (diff.visibilityChanged) {
      items.push(t("组织默认成员查看权限：{previous} → {next}", {
        previous: formatVisLabel(state.base.memberVisibility || "all"), next: formatVisLabel(state.draft.memberVisibility || "all"),
      }));
    }
    if (diff.profileDetailsChanged) items.push(t(state.draft.crossDepartmentProfileDetails ? "跨部门详情：展示工号、部门、职位" : "跨部门详情：隐藏工号、部门、职位"));
    if (diff.orgCountModeChanged) items.push(t("组织树计数：{mode}", { mode: t(state.draft.orgTreeMemberCounts ? "下级总人数" : "下一级数量") }));
    if (diff.addedDepts.length) items.push(t("新增部门（{count}）：{names}", { count: diff.addedDepts.length, names: diff.addedDepts.map((d) => d.name).join(t("、")) }));
    if (diff.modifiedDepts.length) {
      const names = diff.modifiedDepts.map(({ next }) => t("{name}（{visibility}）", { name: next.name, visibility: formatDeptVisShort(next.memberVisibility || "") }));
      items.push(t("更新部门/权限（{count}）：{names}", { count: names.length, names: names.join(t("、")) }));
    }
    if (diff.deletedDepts.length) items.push(t("删除部门（{count}）：{names}", { count: diff.deletedDepts.length, names: diff.deletedDepts.map((d) => d.name).join(t("、")) }));
    if (diff.addedMembers) items.push(t("新增部门成员归属：{count} 项", { count: diff.addedMembers }));
    if (diff.removedMembers) items.push(t("移出部门成员归属：{count} 项", { count: diff.removedMembers }));
    if (diff.roleChangedMembers) items.push(t("部门主管状态调整：{count} 项", { count: diff.roleChangedMembers }));
    if (diff.editedUsers.length) items.push(t("职位修改：{count} 人", { count: diff.editedUsers.length }));
    if (diff.newlyJoinedOrg.length) items.push(t("加入组织架构：{count} 人（将自动分配唯一递增工号 E00001…，不可修改；其客户端实时显示「组织架构」）", { count: diff.newlyJoinedOrg.length }));
    if (diff.newlyLeftOrg.length) items.push(t("移出组织架构：{count} 人（保留原工号并永久归档不再复用；其客户端实时隐藏「组织架构」）", { count: diff.newlyLeftOrg.length }));

    const leavingHtml = diff.newlyLeftOrg.length
      ? `
        <div class="reason-box">
          <div style="font-size:12.5px;font-weight:600;color:#991b1b;margin-bottom:8px;">${ht("以下成员将移出组织架构，可补充移出原因（可选）：")}</div>
          ${diff.newlyLeftOrg
            .map((uid) => {
              const u = effectiveUser(uid) || { userID: uid, account: uid };
              const prevReason = state.draft.removalReasons[uid] || "";
              return `
                <div class="reason-item">
                  <label>${ht("{name}（{identity}）", { name: u.nickname || u.account, identity: accountIdentity(u) })}</label>
                  <input type="text" class="apply-remove-reason" data-uid="${escapeHtml(uid)}" maxlength="300" placeholder="${ht("移出原因（可选）")}" value="${escapeHtml(prevReason)}" />
                </div>
              `;
            })
            .join("")}
        </div>
      `
      : "";

    wrap.innerHTML = `
      <p style="margin:0;">${ht("确认将以下组织架构变更提交至服务端并实时通知所有在线客户端？")}</p>
      <div class="diff-box">
        <ul class="diff-list">${items.map((x) => `<li>${escapeHtml(x)}</li>`).join("")}</ul>
      </div>
      ${leavingHtml}
    `;

    const applyBtn = makeBtn(t("确认应用并实时推送"), "btn-primary", async () => {
      state.saving = true;
      applyBtn.disabled = true;
      applyBtn.classList.add("is-busy");
      applyBtn.textContent = t("正在应用...");
      try {
        const removalReasons = {};
        for (const input of wrap.querySelectorAll(".apply-remove-reason")) {
          const uid = input.dataset.uid;
          const val = input.value.trim();
          if (!uid) continue;
          if (val) removalReasons[uid] = state.draft.removalReasons[uid] = val;
          else delete state.draft.removalReasons[uid];
        }
        const payload = {
          expectedVersion: state.serverVersion,
          ...(diff.visibilityChanged ? { memberVisibility: state.draft.memberVisibility || "all" } : {}),
          ...(diff.orgCountModeChanged ? { orgTreeMemberCounts: state.draft.orgTreeMemberCounts } : {}),
          ...(diff.profileDetailsChanged ? { crossDepartmentProfileDetails: state.draft.crossDepartmentProfileDetails } : {}),
          ...(treeChanged ? { departments: state.draft.departments.map((d) => ({
            deptID: d.deptID,
            parentID: d.parentID || "",
            name: d.name,
            sortOrder: Number(d.sortOrder || 0),
            memberVisibility: d.memberVisibility || "",
          })),
          members: state.draft.members.map((m) => ({
            deptID: m.deptID,
            userID: m.userID,
            isLeader: Boolean(m.isLeader),
            sortOrder: Number(m.sortOrder || 0),
          })),
          userUpdates: Object.values(state.draft.userUpdates),
          removalReasons } : {}),
        };
        const res = await api("POST", "/admin/org/commit", payload);
        state.saving = false;
        applyBtn.classList.remove("is-busy");
        closeModal();
        toast(
          () => t(res.notified ? "组织架构已保存（版本 v{version}），已发出更新通知。" : "组织架构已保存（版本 v{version}），更新通知发送失败。", { version: res.treeVersion }),
          res.notified ? "success" : "error"
        );
        state.serverVersion = res.treeVersion;
        state.base.memberVisibility = state.draft.memberVisibility;
        state.base.crossDepartmentProfileDetails = state.draft.crossDepartmentProfileDetails;
        state.base.orgTreeMemberCounts = state.draft.orgTreeMemberCounts;
        if (treeChanged) {
          state.selectedDeptID = res.departmentIDs?.[state.selectedDeptID] || state.selectedDeptID;
          state.expanded = new Set([...state.expanded].map((id) => res.departmentIDs?.[id] || id));
          state.base.departments = clone(state.draft.departments);
          state.base.members = clone(state.draft.members);
          state.baseMemberIDs = new Set(state.base.members.map((m) => m.userID));
          resetDraftFromBase();
          renderHeaderAndDirtyBar();
          refreshAfterWrite();
        } else {
          renderHeaderAndDirtyBar();
          if (state.viewMode === "dept") renderDeptHeading();
        }
      } catch (err) {
        state.saving = false;
        applyBtn.disabled = false;
        applyBtn.classList.remove("is-busy");
        applyBtn.textContent = t("确认应用并实时推送");
        toast(() => err.message || t("应用失败"), "error");
      }
    });

    openModal(t("确认应用组织架构变更"), wrap, [makeBtn(t("取消"), "btn-secondary", closeModal), applyBtn]);
  }

  function openImportModal() {
    const wrap = document.createElement("div");
    wrap.innerHTML = `
      <p style="margin:0 0 12px;color:var(--text-sec);font-size:13px;">
        ${ht("上传 JSON 或 XLSX 用户与部门文件（部门路径用 / 分隔，例如 总公司/研发部）。新加入组织的成员将自动分配唯一递增工号，导入完成后实时推送至客户端。")}
      </p>
      <div class="field">
        <div class="import-file-picker">
          <button id="mImportChoose" type="button" class="btn btn-secondary btn-sm">${ht("选择文件（.json 或 .xlsx）")}</button>
          <span id="mImportFileName" aria-live="polite">${ht("未选择文件")}</span>
        </div>
        <input id="mImportFile" type="file" accept=".json,.xlsx" hidden />
      </div>
      <div id="mImportErr" class="alert alert-error hidden" role="alert"></div>
    `;

    const fileInput = wrap.querySelector("#mImportFile");
    wrap.querySelector("#mImportChoose").addEventListener("click", () => fileInput.click());
    fileInput.addEventListener("change", () => {
      wrap.querySelector("#mImportFileName").textContent = fileInput.files?.[0]?.name || t("未选择文件");
    });

    const importBtn = makeBtn(t("开始导入并推送"), "btn-primary", async () => {
      const file = fileInput.files?.[0];
      const errEl = wrap.querySelector("#mImportErr");
      if (!file) {
        errEl.textContent = t("请先选择 JSON 或 XLSX 文件。");
        errEl.classList.remove("hidden");
        return;
      }
      const isXlsx = file.name.toLowerCase().endsWith(".xlsx");
      const endpoint = isXlsx ? "/admin/user/import/xlsx" : "/admin/user/import/json";
      const fd = new FormData();
      fd.append("data", file);
      importBtn.disabled = true;
      state.saving = true;
      importBtn.classList.add("is-busy");
      importBtn.textContent = t("导入中...");
      try {
        await api("POST", endpoint, fd, true);
        state.saving = false;
        importBtn.classList.remove("is-busy");
        closeModal();
        toast("批量导入成功，并已向客户端推送组织架构更新。", "success");
        refreshAfterWrite();
      } catch (err) {
        state.saving = false;
        importBtn.disabled = false;
        importBtn.classList.remove("is-busy");
        importBtn.textContent = t("开始导入并推送");
        errEl.textContent = err.message || t("导入失败");
        errEl.classList.remove("hidden");
      }
    });

    openModal(t("批量导入用户与组织架构"), wrap, [makeBtn(t("取消"), "btn-secondary", closeModal), importBtn]);
  }

  // ---- Data loading & auth ----

  function hydrateOverview(data) {
    state.base.crossDepartmentProfileDetails = data.crossDepartmentProfileDetails !== false;
    state.base.orgTreeMemberCounts = data.orgTreeMemberCounts === true;
    state.orgCode = data.orgCode || "";
    state.serverVersion = data.treeVersion || 0;
    state.base.memberVisibility = data.memberVisibility === "own_dept" ? "own_dept" : "all";
    state.base.departments = data.departments || [];
    state.base.members = [];
    state.membershipRequest = null;
    state.membershipsLoaded = false;
    state.usersById.clear();
    state.baseMemberIDs.clear();
    state.departmentCounts = new Map((data.departmentCounts || []).map((row) => [row.deptID, row]));
    state.treeMemberGroups = data.treeMemberGroups || [];
    state.userCount = data.userCount;
    state.orgUserCount = data.orgUserCount;
    state.recordCount = data.recordCount;
    state.needsRefresh = false;
    resetDraftFromBase();
    if (state.selectedDeptID && !deptById(state.selectedDeptID)) {
      state.selectedDeptID = state.base.departments[0]?.deptID || "";
    }
    if (!state.selectedDeptID && state.base.departments.length && state.viewMode === "dept") {
      state.selectedDeptID = state.base.departments[0].deptID;
    }
    renderAll();
  }

  async function loadOverview() {
    const token = state.token;
    setSyncBarActive(true);
    try {
      const data = await api("GET", "/admin/org/overview");
      if (token === state.token) hydrateOverview(data);
    } finally {
      setSyncBarActive(false);
    }
  }

  async function reloadOverview() {
    state.syncing = true;
    $("appView").inert = true;
    try {
      await loadOverview();
    } finally {
      state.syncing = false;
      $("appView").inert = false;
    }
  }

  async function refreshAfterWrite() {
    state.needsRefresh = true;
    try {
      await reloadOverview();
    } catch (err) {
      if (state.token) toast(() => t("已保存。管理台刷新失败，请点击「刷新」。{detail}", { detail: err.message }), "error");
    }
  }

  // ---- Event Wiring ----

  $("loginForm").addEventListener("submit", async (e) => {
    e.preventDefault();
    const account = $("loginAccount").value.trim();
    const password = $("loginPassword").value;
    const btn = $("loginSubmitBtn");
    if (!account || !password) {
      setLoginError(new ConsoleError(!account ? "请输入创始人账号。" : "请输入登录密码。"));
      $(!account ? "loginAccount" : "loginPassword").focus();
      return;
    }
    setLoginError();
    btn.disabled = true;
    btn.classList.add("is-busy");
    btn.textContent = t("登录中...");
    try {
      const data = await api("POST", "/admin/login", { account, password });
      state.token = data.adminToken;
      state.founder = { account: data.adminAccount, nickname: data.nickname };
      sessionStorage.setItem(TOKEN_KEY, state.token);
      state.viewMode = "users";
      state.allUsersPage = 1;
      await loadOverview();
      showApp();
      $("loginPassword").value = "";
      toast("欢迎回来，已进入组织架构管理台。", "success");
    } catch (err) {
      setLoginError(err.message ? err : new ConsoleError("登录失败"));
    } finally {
      btn.disabled = false;
      btn.classList.remove("is-busy");
      btn.textContent = t("登录管理台");
    }
  });

  $("btnLogout").addEventListener("click", async () => {
    try {
      await api("POST", "/admin/logout", {});
    } catch {
      // ignore
    }
    logoutLocal();
  });

  $("btnReload").addEventListener("click", async () => {
    const diff = computeDiff();
    if (diff.totalChanges > 0 && !confirm(t("存在未应用的本地修改，刷新将丢弃这些改动，确认继续？"))) return;
    const btn = $("btnReload");
    btn.disabled = true;
    btn.classList.add("is-busy");
    try {
      await reloadOverview();
      toast("已同步最新服务端数据。");
    } catch (err) {
      toast(() => err.message, "error");
    } finally {
      btn.disabled = false;
      btn.classList.remove("is-busy");
    }
  });

  $("btnImport").addEventListener("click", openImportModal);
  $("btnDiscard").addEventListener("click", () => {
    resetDraftFromBase();
    renderAll();
    toast("已放弃未应用的修改。");
  });
  $("btnApply").addEventListener("click", openApplyConfirmModal);
  $("btnAddRootDept").addEventListener("click", () => openDeptModal(null, ""));
  $("btnAddSubDept").addEventListener("click", () => openDeptModal(null, state.selectedDeptID));
  $("btnEditDept").addEventListener("click", () => {
    const d = deptById(state.selectedDeptID);
    if (d) openDeptModal(d, d.parentID);
  });
  $("btnDeleteDept").addEventListener("click", () => {
    const d = deptById(state.selectedDeptID);
    if (d) openDeleteDeptModal(d);
  });
  $("btnAddMembers").addEventListener("click", openAddMembersModal);
  $("btnViewAllUsers").addEventListener("click", () => {
    state.viewMode = "users";
    renderAll();
  });
  $("btnViewHistory").addEventListener("click", () => {
    state.viewMode = "history";
    renderAll();
  });

  $("deptSearchInput").addEventListener("input", (e) => {
    state.deptSearch = e.target.value;
    renderDeptTree();
  });
  $("deptMemberSearch").addEventListener("input", (e) => {
    state.memberSearch = e.target.value;
    state.deptPage = 1;
    schedulePanelSearch();
  });
  $("allUsersSearch").addEventListener("input", (e) => {
    state.allUsersSearch = e.target.value;
    state.allUsersPage = 1;
    schedulePanelSearch();
  });
  $("historySearch").addEventListener("input", (e) => {
    state.historySearch = e.target.value;
    state.historyPage = 1;
    schedulePanelSearch();
  });

  $("userFilterGroup").addEventListener("click", (e) => {
    const btn = e.target.closest(".seg-btn");
    if (!btn) return;
    state.userFilter = btn.dataset.filter;
    state.allUsersPage = 1;
    for (const b of $("userFilterGroup").querySelectorAll(".seg-btn")) {
      b.classList.toggle("active", b === btn);
    }
    refreshPanel();
  });

  $("historyFilterGroup").addEventListener("click", (e) => {
    const btn = e.target.closest(".seg-btn");
    if (!btn) return;
    state.historyFilter = btn.dataset.filter;
    state.historyPage = 1;
    for (const b of $("historyFilterGroup").querySelectorAll(".seg-btn")) {
      b.classList.toggle("active", b === btn);
    }
    refreshPanel();
  });

  $("btnOrgSettings").addEventListener("click", openOrgSettings);

  $("deptVisibilitySelect").addEventListener("change", (e) => {
    const dept = deptById(state.selectedDeptID);
    if (!dept) return;
    dept.memberVisibility = e.target.value || "";
    renderAll();
  });

  $("modalCloseBtn").addEventListener("click", closeModal);
  $("modalBackdrop").addEventListener("click", (e) => {
    if (e.target === $("modalBackdrop")) closeModal();
  });
  document.addEventListener("keydown", (e) => {
    if (e.key === "Escape") closeModal();
  });

  // Boot
  document.querySelectorAll("[data-language-picker]").forEach((picker) => {
    picker.addEventListener("change", () => {
      locale.choose(picker.value);
      applyLanguage();
    });
  });
  window.addEventListener("languagechange", applyLanguage);
  applyLanguage();
  (async function boot() {
    if (!state.token) {
      showLogin();
      return;
    }
    try {
      state.founder = await api("GET", "/admin/me");
      await loadOverview();
      showApp();
    } catch (err) {
      if (state.token) logoutLocal(err);
    }
  })();
})();
