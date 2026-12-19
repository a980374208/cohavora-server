(() => {
  const preferenceKey = "cohavora_org_admin_language";
  const supported = new Set(["system", "zh-CN", "en"]);
  const english = {
    "语言": "Language",
    "跟随系统": "Follow system",
    "Cohavora 组织架构管理台": "Cohavora Organization Console",
    "仅限服务端主机指定的架构创始人账号登录": "Only founders designated on the server can sign in.",
    "创始人账号": "Founder account",
    "请输入服务端指定的创始人账号": "Enter your founder account",
    "登录密码": "Password",
    "请输入登录密码": "Enter your password",
    "请输入创始人账号。": "Enter your founder account.",
    "请输入登录密码。": "Enter your password.",
    "登录管理台": "Sign in",
    "架构创始人仅能通过服务端主机配置 orgFounders（或环境变量 OPENMEETING_ORG_FOUNDERS）指定，普通用户无法通过网络提权。": "Founders are designated on the server via orgFounders or the OPENMEETING_ORG_FOUNDERS environment variable. Regular users cannot grant themselves founder access.",
    "版本: —": "Version: —",
    "重新从服务端加载": "Reload from the server",
    "刷新": "Refresh",
    "设置": "Settings",
    "批量导入": "Bulk import",
    "创始人": "Founder",
    "退出登录": "Sign out",
    "存在未应用的组织架构修改": "There are unapplied changes to the organization.",
    "点击右侧“确认应用并通知客户端”后才会生效并实时推送给所有在线客户端。": "Select Apply and notify clients to save changes and notify online clients.",
    "放弃修改": "Discard changes",
    "确认应用并通知客户端": "Apply and notify clients",
    "筛选部门...": "Filter departments…",
    "+ 新建顶级部门": "+ Top-level department",
    "全部注册用户": "All registered users",
    "工号与变动记录": "Employee numbers and history",
    "企业组织架构树": "Organization tree",
    "暂未创建任何部门。点击上方「+ 新建顶级部门」开始搭建组织架构；未加入部门的普通用户客户端将不会显示组织架构页签。": "Create a top-level department to start building your organization. The organization tab is visible to users who belong to a department.",
    "组织架构": "Organization",
    "部门名称": "Department name",
    "单独配置该部门成员可查看哪些部门的成员（子部门默认继承本设置）": "Choose which members this department can see. Child departments inherit this setting by default.",
    "查看权限": "Visibility",
    "继承组织默认": "Use organization default",
    "可查看全部成员": "Can view all members",
    "仅可查看本部门成员": "Can view members of this department only",
    "+ 子部门": "+ Child department",
    "编辑部门": "Edit department",
    "删除部门": "Delete department",
    "+ 添加成员": "+ Add members",
    "在当前部门成员中筛选姓名、账号、工号或职位...": "Search this department by name, account, employee number, or job title…",
    "成员": "Member",
    "账号": "Account",
    "工号": "Employee number",
    "职位": "Job title",
    "角色": "Role",
    "操作": "Actions",
    "该部门暂无成员，点击右上角「+ 添加成员」将系统用户加入本部门。": "This department has no members. Select Add members to get started.",
    "分页": "Pagination",
    "用户目录与组织归属": "User directory and department assignments",
    "全部": "All",
    "组织成员": "Organization members",
    "外部用户": "External users",
    "按姓名、账号、工号、职位或部门搜索用户...": "Search by name, account, employee number, job title, or department…",
    "用户": "User",
    "工号 / 职位": "Employee number / Job title",
    "组织架构归属": "Department assignments",
    "未找到匹配的用户。": "No matching users.",
    "工号归档与组织变动": "Employee number archive and organization changes",
    "在职": "Active",
    "已移出": "Removed",
    "按工号、姓名、账号、职位、部门或移出原因搜索...": "Search by employee number, name, account, job title, department, or removal reason…",
    "状态": "Status",
    "部门 / 职位": "Department / Job title",
    "加入与移出时间": "Joined / Removed",
    "移出原因": "Removal reason",
    "暂无工号分配或移出记录。": "No employee number or removal records yet.",
    "成员查看权限（默认）": "Default member visibility",
    "全部成员": "All members",
    "仅本部门": "Own department only",
    "仅本部门模式下，成员只看到本部门和上级路径。子部门默认继承最近上级的设置。": "In this mode, members see their own department and its parent path. Child departments inherit the closest parent setting by default.",
    "跨部门详情展示工号、部门、职位": "Show employee numbers, departments, and job titles across departments",
    "组织树计数": "Organization tree counts",
    "{count} 个部门": "Departments: {count}",
    "{count} 个组": "Groups: {count}",
    "{count} 人": "Members: {count}",
    "下一级数量": "Direct child count",
    "下级总人数": "Total member count",
    "标题": "Title",
    "关闭": "Close",
    "请求失败 ({status})": "Request failed ({status})",
    "网络请求失败，请重试。": "Could not reach the server. Try again.",
    "登录已过期，请重新登录。": "Your session expired. Sign in again.",
    "登录失败，请检查账号和密码。": "Sign-in failed. Check your account and password.",
    "仅服务端指定的创始人可以执行此操作。": "Only founders designated on the server can perform this action.",
    "导入失败，请检查文件后重试。": "Import failed. Check the file and try again.",
    "无法读取 JSON 文件，请检查文件格式。": "Could not read the JSON file. Check that it contains valid JSON.",
    "无法读取 XLSX 文件，请检查工作簿和工作表格式。": "Could not read the XLSX file. Check the workbook and worksheet format.",
    "部门名称须为 1 至 64 个字符。": "Department names must contain 1 to 64 characters.",
    "同一上级下的部门名称不能重复。": "Department names under the same parent must be unique.",
    "部门不能设为自身的上级。": "A department cannot be its own parent.",
    "找不到上级部门，请刷新后重试。": "The parent department was not found. Refresh and try again.",
    "部门层级不能形成循环。": "The department hierarchy cannot contain a cycle.",
    "部分成员所属的部门已不存在，请刷新后重试。": "A department assigned to a member no longer exists. Refresh and try again.",
    "部分用户已不存在或已停用，请刷新后重试。": "A selected user no longer exists or is disabled. Refresh and try again.",
    "可查全部": "All members",
    "继承默认": "Inherit default",
    "版本: v{version}": "Version: v{version}",
    "版本: 未初始化": "Version: Not initialized",
    "创始人 · {name}": "Founder · {name}",
    "默认权限改为「{visibility}」": "Default visibility: {visibility}",
    "跨部门资料展示变更": "Cross-department profile details changed",
    "组织树计数方式变更": "Organization tree count mode changed",
    "{count} 项部门/权限变更": "Department or visibility changes: {count}",
    "{count} 项成员归属/主管变更": "Membership or leader changes: {count}",
    "{count} 位成员职位修改": "Job title changes: {count}",
    "待应用修改：{changes}": "Pending changes: {changes}",
    "，": ", ",
    "、": ", ",
    "单部门独立配置：{visibility}": "Department visibility override: {visibility}",
    "新建子部门": "Create child department",
    "展开 {name}": "Expand {name}",
    "折叠 {name}": "Collapse {name}",
    "应用后自动分配新工号": "A new employee number will be assigned when applied",
    "{visibility}（本部门单独配置）": "{visibility} (department override)",
    "{visibility}（继承组织默认）": "{visibility} (organization default)",
    "成员 {members} 人 · 主管 {leaders} 人 · 查看权限：{visibility}": "Members: {members} · Leaders: {leaders} · Visibility: {visibility}",
    "继承组织默认（{visibility}）": "Use organization default ({visibility})",
    "暂无匹配的部门成员。": "No matching department members.",
    "部门主管": "Department leader",
    "取消主管": "Remove as leader",
    "设为主管": "Make leader",
    "移出": "Remove",
    "上一页": "Previous",
    "下一页": "Next",
    "第 {page} / {pages} 页": "Page {page} of {pages}",
    "正在加载…": "Loading…",
    "加载失败。请刷新重试。": "Could not load data. Refresh to try again.",
    "请先刷新组织数据。": "Refresh the organization data first.",
    "组织数据加载已取消。": "Loading organization data was canceled.",
    "组织架构已更新，请刷新后重试。": "The organization changed. Refresh and try again.",
    "组织架构已被其他操作更新，请刷新后重试。": "The organization changed in another operation. Refresh and try again.",
    "加载成员关系失败。": "Could not load department assignments.",
    "共 {total} 位注册用户 · 组织成员 {members} 人（客户端显示组织架构）· 外部用户 {external} 人（客户端不显示组织架构）": "Registered users: {total} · Organization members: {members} (organization tab visible) · External users: {external} (tab hidden)",
    " ★主管": " ★ Leader",
    "已移出组织（工号归档）": "Removed from organization (number archived)",
    "无组织架构（外部用户）": "No department (external user)",
    "工号: {number}": "Employee number: {number}",
    "工号: {number}（已归档）": "Employee number: {number} (archived)",
    "尚未加入组织": "Not in the organization yet",
    "分配部门 / 职位": "Assign departments / Job title",
    "共 {total} 条工号记录 · 当前匹配 {matches} 条（工号永久保留且永不复用）": "Employee number records: {total} · Matching: {matches}. Numbers are kept permanently and never reused.",
    "暂无匹配的工号分配或移出记录。": "No matching employee number or removal records.",
    "账号: {account}": "Account: {account}",
    "已移出组织": "Removed from organization",
    "未设职位": "No job title",
    "加入：{time}": "Joined: {time}",
    "移出：{time}": "Removed: {time}",
    "（未填写原因）": "(No reason provided)",
    "操作人：{account}": "Changed by: {account}",
    "组织设置": "Organization settings",
    "取消": "Cancel",
    "确认修改": "Confirm changes",
    "将 {name}（{identity}）从最后一个部门「{department}」移出后，该用户将离开组织架构。": "Removing {name} ({identity}) from their last department, {department}, will remove them from the organization.",
    "账号 {account}": "Account {account}",
    "工号 {number}": "Employee number {number}",
    "• 移出后将保留该用户的原工号与个人信息，但该工号将永久归档不再复用。": "• Their profile and employee number will be retained. The number will be archived permanently and never reused.",
    "• 若该用户后续再次加入组织，将自动分配全新工号；历史工号与移出原因保留可查。": "• If they rejoin, they will receive a new employee number. Previous numbers and removal reasons remain available in the archive.",
    "移出原因（可选，创始人与该用户本人可查看）": "Removal reason (optional, visible to founders and this user)",
    "例如：岗位调整、项目结束、离职等（可留空）": "For example, role change, project completion, or departure (optional)",
    "移出组织架构": "Remove from organization",
    "确认移出（暂存）": "Stage removal",
    "部门名称 *": "Department name *",
    "例如：研发中心": "For example, Research and Development",
    "上级部门": "Parent department",
    "（顶级部门）": "(Top-level department)",
    "排序号（数字越小越靠前）": "Sort order (lower numbers come first)",
    "本部门成员查看权限（限制模式仅显示本部门及上级路径）": "Member visibility (restricted mode shows this department and its parent path)",
    "继承组织默认（当前：{visibility}）": "Use organization default (currently: {visibility})",
    "可查看全部部门成员（单独配置）": "Can view all departments (override)",
    "仅可查看本部门成员（单独配置）": "Can view this department only (override)",
    "部门名称不能为空。": "Enter a department name.",
    "同一上级下已存在名为「{name}」的部门。": "A department named “{name}” already exists under this parent.",
    "新建顶级部门": "Create top-level department",
    "确定": "OK",
    "确认删除部门 {department}？": "Delete the department {department}?",
    "• 将同时删除其下级 {count} 个子部门。": "• Child departments to be deleted: {count}.",
    "• 将解除 {count} 条部门成员归属（不会删除用户账号与历史工号）。": "• Department assignments to be removed: {count}. User accounts and employee number history will be preserved.",
    "• 若有成员因此退出全部部门，点击「确认应用并通知客户端」时可为其填写移出原因。": "• If members lose all department assignments, you can add a removal reason when you apply the changes.",
    "确认删除": "Confirm deletion",
    "向「{department}」添加成员（新进入组织的成员应用后自动分配唯一工号，不可修改）": "Add members to {department}. New members receive a unique, permanent employee number when the changes are applied.",
    "搜索姓名、账号或工号...": "Search by name, account, or employee number…",
    "加载候选用户失败。": "Could not load available users.",
    "没有可添加的候选用户。": "No users available to add.",
    "当前部门：{departments}": "Current departments: {departments}",
    "曾移出组织（原工号 {number} 已归档，重新加入将分配新工号）": "Previously removed (number {number} is archived; rejoining assigns a new number)",
    "当前为外部用户（加入后自动分配工号）": "External user (an employee number is assigned on joining)",
    "添加部门成员": "Add department members",
    "加入部门": "Add to department",
    "应用后由系统自动分配新工号（不可修改）": "A permanent employee number will be assigned when applied",
    "尚未加入组织（拉入组织时自动分配）": "Not in the organization yet (a number is assigned on joining)",
    "账号（只读）": "Account (read-only)",
    "工号（系统自动分配，不可修改）": "Employee number (assigned automatically, read-only)",
    "职位（仅创始人可修改）": "Job title (editable by founders)",
    "例如：客户端架构师、产品经理...": "For example, Client Architect or Product Manager…",
    "昵称（用户自行维护）": "Display name (managed by the user)",
    "邮箱（用户自行维护）": "Email (managed by the user)",
    "手机号（用户自行维护）": "Phone number (managed by the user)",
    "个性签名（用户自行维护）": "Profile signature (managed by the user)",
    "说明：工号在拉入组织时由系统自动分配且永不复用；昵称、邮箱、手机号与个性签名由用户在客户端自行修改。": "Employee numbers are assigned on joining and never reused. Users manage their display names, email addresses, phone numbers, and signatures in the client.",
    "所属部门（不勾选任何部门即为外部用户，客户端不显示组织架构）": "Departments (users with no department are external and do not see the organization tab)",
    "移出组织原因（可选，保留原工号并归档记录）": "Removal reason (optional, the original number is archived)",
    "可填写移出组织原因（留空亦可）": "Enter an optional removal reason",
    "历史工号与组织变动记录": "Employee number and organization history",
    "暂未创建部门，请先在左侧创建部门。": "Create a department in the sidebar first.",
    "分配部门与编辑职位": "Assign departments and edit job title",
    "暂存修改": "Stage changes",
    "历史工号与组织变动记录（{count} 条）": "Employee number and organization history ({count})",
    "加入 {time}": "Joined {time}",
    "移出 {time}": "Removed {time}",
    "移出原因：{reason}": "Removal reason: {reason}",
    "（未填写）": "(Not provided)",
    "加载工号记录失败。": "Could not load employee number records.",
    "当前没有待应用的修改。": "There are no changes to apply.",
    "组织默认成员查看权限：{previous} → {next}": "Default member visibility: {previous} → {next}",
    "跨部门详情：展示工号、部门、职位": "Cross-department details: show employee numbers, departments, and job titles",
    "跨部门详情：隐藏工号、部门、职位": "Cross-department details: hide employee numbers, departments, and job titles",
    "组织树计数：{mode}": "Organization tree counts: {mode}",
    "新增部门（{count}）：{names}": "New departments ({count}): {names}",
    "更新部门/权限（{count}）：{names}": "Department or visibility updates ({count}): {names}",
    "{name}（{visibility}）": "{name} ({visibility})",
    "删除部门（{count}）：{names}": "Departments to delete ({count}): {names}",
    "新增部门成员归属：{count} 项": "New department assignments: {count}",
    "移出部门成员归属：{count} 项": "Department assignments to remove: {count}",
    "部门主管状态调整：{count} 项": "Department leader changes: {count}",
    "职位修改：{count} 人": "Job title changes: {count}",
    "加入组织架构：{count} 人（将自动分配唯一递增工号 E00001…，不可修改；其客户端实时显示「组织架构」）": "Users joining the organization: {count}. They will receive unique, permanent employee numbers and gain access to the organization tab.",
    "移出组织架构：{count} 人（保留原工号并永久归档不再复用；其客户端实时隐藏「组织架构」）": "Users leaving the organization: {count}. Their employee numbers will be archived permanently and the organization tab will be hidden.",
    "以下成员将移出组织架构，可补充移出原因（可选）：": "These members will be removed from the organization. You can add a reason for each.",
    "{name}（{identity}）": "{name} ({identity})",
    "移出原因（可选）": "Removal reason (optional)",
    "确认将以下组织架构变更提交至服务端并实时通知所有在线客户端？": "Apply these organization changes and notify all online clients?",
    "确认应用并实时推送": "Apply and send update",
    "正在应用...": "Applying…",
    "组织架构已保存（版本 v{version}），已发出更新通知。": "Organization saved (version v{version}). Update notification sent.",
    "组织架构已保存（版本 v{version}），更新通知发送失败。": "Organization saved (version v{version}). The update notification could not be sent.",
    "应用失败": "Could not apply changes",
    "确认应用组织架构变更": "Apply organization changes",
    "上传 JSON 或 XLSX 用户与部门文件（部门路径用 / 分隔，例如 总公司/研发部）。新加入组织的成员将自动分配唯一递增工号，导入完成后实时推送至客户端。": "Upload a JSON or XLSX file of users and departments. Separate department paths with /, for example Headquarters/Research. New members receive unique employee numbers, and clients receive an update after the import.",
    "选择文件（.json 或 .xlsx）": "Choose file (.json or .xlsx)",
    "未选择文件": "No file selected",
    "开始导入并推送": "Import and send update",
    "请先选择 JSON 或 XLSX 文件。": "Choose a JSON or XLSX file first.",
    "导入中...": "Importing…",
    "批量导入成功，并已向客户端推送组织架构更新。": "Bulk import complete. An organization update was sent to clients.",
    "导入失败": "Import failed",
    "批量导入用户与组织架构": "Bulk import users and organization",
    "已保存。管理台刷新失败，请点击「刷新」。{detail}": "Saved. The console could not refresh. Select Refresh. {detail}",
    "登录中...": "Signing in…",
    "欢迎回来，已进入组织架构管理台。": "Welcome back to the organization console.",
    "登录失败": "Sign-in failed",
    "存在未应用的本地修改，刷新将丢弃这些改动，确认继续？": "Refresh and discard your unapplied changes?",
    "已同步最新服务端数据。": "Loaded the latest data from the server.",
    "已放弃未应用的修改。": "Unapplied changes discarded.",
  };

  function normalize(value) {
    return supported.has(value) ? value : "system";
  }

  function readPreference() {
    try {
      return normalize(localStorage.getItem(preferenceKey));
    } catch {
      return "system";
    }
  }

  let preference = readPreference();
  let active;
  const originals = new WeakMap();
  const attributes = ["placeholder", "title", "aria-label"];

  function refresh() {
    const systemLanguage = navigator.language || "";
    const next = preference === "system" ? (/^zh(?:[-_]|$)/i.test(systemLanguage) ? "zh-CN" : "en") : preference;
    if (next === active) return false;
    active = next;
    document.documentElement.lang = next;
    return true;
  }

  function t(source, values = {}) {
    const message = active === "en" && Object.hasOwn(english, source) ? english[source] : source;
    return message.replace(/\{([a-zA-Z]+)\}/g, (match, key) => Object.hasOwn(values, key) ? String(values[key]) : match);
  }

  function localize(root) {
    const markers = ["[data-i18n]", ...attributes.map((attr) => `[data-i18n-${attr}]`)];
    for (const element of root.querySelectorAll(markers.join(","))) {
      if (!originals.has(element)) {
        const sources = {};
        if (element.hasAttribute("data-i18n")) sources.text = element.textContent.trim();
        for (const attr of attributes) {
          if (element.hasAttribute(`data-i18n-${attr}`)) sources[attr] = element.getAttribute(attr);
        }
        originals.set(element, sources);
      }
      for (const [attr, source] of Object.entries(originals.get(element))) {
        if (attr === "text") element.textContent = t(source);
        else element.setAttribute(attr, t(source));
      }
    }
  }

  function choose(value) {
    preference = normalize(value);
    try {
      localStorage.setItem(preferenceKey, preference);
    } catch {
      // The selection still applies to the current page if storage is blocked.
    }
  }

  window.AdminLocale = { t, localize, choose, refresh, preference: () => preference, active: () => active };
})();
