export function renderExperiments({container, page, series, archive, url, canonicalize = false,
                                  sharedExclusionReason = "检测到演示控制进程活动或进程重启"}) {
  const titles = { shared: "固定总带宽", capacity: "按库独立限速" };
  const filter = Object.hasOwn(titles, series) ? series : "all";
  const groups = filter === "all" ? ["shared", "capacity"] : [filter];
  const records = groups.flatMap(group => archive.records.filter(record => record.series === group));
  const size = 5;
  const pages = Math.max(1, Math.ceil(records.length / size));
  const requested = Number(page);
  const index = Number.isSafeInteger(requested) ? Math.min(pages, Math.max(1, requested)) : 1;
  const canonical = url(filter, index);
  if (canonicalize && location.hash !== canonical) history.replaceState(history.state, "", canonical);
  const view = document.getElementById("experiment-template").content.cloneNode(true);
  const select = view.querySelector("#experiment-series");
  select.value = filter;
  select.addEventListener("change", () => { location.hash = url(select.value, 1); });
  const offset = (index - 1) * size;
  view.querySelector("#experiment-count").textContent =
    `第 ${offset + 1}–${Math.min(offset + size, records.length)} 条，共 ${records.length} 个有效窗口`;
  view.querySelector("#experiment-position").textContent = `${index} / ${pages}`;
  for (const [id, target] of [["prev", index - 1], ["next", index + 1]]) {
    const link = view.querySelector("#experiment-" + id);
    if (target >= 1 && target <= pages) link.href = url(filter, target);
    else { link.setAttribute("aria-disabled", "true"); link.classList.add("is-disabled"); }
  }
  const methods = {
    all: "固定总带宽组让 16 个库争用同一条链路。按库限速组给每条慢流单独分配带宽。",
    shared: "15 个慢库与 1 个轻库共享 8 MiB/s 的非空载荷预算，分别放行 2、4、8、15 份快照。",
    capacity: "副本跟随 2、4、8 或 16 个库。每个慢库独享 512 KiB/s，轻库直接拉取增量。"
  };
  view.querySelector("[data-method]").textContent = methods[filter];
  const notes = view.querySelector("[data-notes]");
  const field = (list, label, text) => {
    const key = document.createElement("dt");
    const value = document.createElement("dd");
    key.textContent = label;
    value.textContent = text;
    list.append(key, value);
  };
  field(notes, "环境", `WSL 2 · ${archive.environment.fs} · 每库快照 ${archive.environment.snapshot_bytes_per_db.toLocaleString("zh-CN")} 字节`);
  for (const group of groups) {
    const info = archive.series[group];
    const skipped = info.excluded_runs.map(run => run.run).join("、");
    const reason = group === "shared" ? sharedExclusionReason : "数据校验完成后，中继关闭时出现 BrokenPipe";
    field(notes, titles[group], `${info.accepted_count} 个有效窗口，排除 ${skipped}（${reason}）。`);
  }
  const body = view.querySelector("tbody");
  for (const record of records.slice(offset, offset + size)) {
    const row = body.insertRow();
    row.dataset.run = record.run;
    row.dataset.series = record.series;
    const cell = row.insertCell();
    const expand = document.createElement("button");
    expand.type = "button";
    expand.className = "archive-run";
    expand.textContent = record.run;
    const label = document.createElement("small");
    label.textContent = `${titles[record.series]} · ${record.dbs} 库`;
    cell.append(expand, label);
    for (const text of [String(record.slow_concurrency), record.recovery_s.toFixed(2) + " s", record.b_peak_rss_mib.toFixed(1) + " MiB"]) {
      row.insertCell().textContent = text;
    }
    const detail = body.insertRow();
    detail.hidden = true;
    detail.id = "detail-" + record.run;
    expand.setAttribute("aria-controls", detail.id);
    expand.setAttribute("aria-expanded", "false");
    expand.setAttribute("aria-label", record.run + " 运行明细");
    const full = detail.insertCell();
    full.colSpan = 4;
    const facts = document.createElement("dl");
    facts.className = "archive-metadata";
    field(facts, "三次 GET 延迟上界", record.b_get_marker_upper_ms.map(ms => ms.toFixed(1) + " ms").join(" / "));
    field(facts, "采集时的结果文件路径", record.source_path);
    field(facts, "文件 SHA-256", record.source_sha256);
    full.append(facts);
    expand.addEventListener("click", () => {
      detail.hidden = !detail.hidden;
      expand.setAttribute("aria-expanded", String(!detail.hidden));
    });
  }
  container.replaceChildren(view);
}
