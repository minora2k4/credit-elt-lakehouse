"use strict";

const COLORS = ["#2f6bff", "#8b7cf6", "#14b8a6", "#f59e0b", "#f43f5e", "#64748b", "#0ea5e9", "#a3a948"];
const CHANNEL_COLORS = { Chip: "#2f6bff", Swipe: "#8b7cf6", Online: "#14b8a6" };
const DAY_NAMES = ["Thứ Hai", "Thứ Ba", "Thứ Tư", "Thứ Năm", "Thứ Sáu", "Thứ Bảy", "Chủ nhật"];
const MONTH_NAMES = ["Th1", "Th2", "Th3", "Th4", "Th5", "Th6", "Th7", "Th8", "Th9", "Th10", "Th11", "Th12"];
const PERIOD_LIMITS = { daily: 400, weekly: 104, monthly: 120 };
const PERIOD_NAMES = { daily: "hôm trước", weekly: "tuần trước", monthly: "tháng trước" };
const PERIOD_UNITS = { daily: "ngày", weekly: "tuần", monthly: "tháng" };
// dates: trang dùng khoảng ngày; period: trang có ô chọn kỳ
const PAGES = {
  overview: { title: "Tổng quan chi tiêu", dates: true, period: true },
  customers: { title: "Khách hàng", dates: true },
  cards: { title: "Thẻ" },
  risk: { title: "Rủi ro & tuân thủ", dates: true },
  reports: { title: "Báo cáo" },
};
const PAGE_ALIASES = { portfolio: "customers" };
const ICONS = {
  home: '<path d="M3 10.5 12 3l9 7.5"/><path d="M5 9.5V21h14V9.5"/><path d="M10 21v-6h4v6"/>',
  users: '<circle cx="9" cy="8" r="3.5"/><path d="M2.5 20c0-3.6 2.9-6 6.5-6s6.5 2.4 6.5 6"/><path d="M16 4.6a3.5 3.5 0 0 1 0 6.8"/><path d="M18 14.2c2.2.6 3.5 2.6 3.5 5.8"/>',
  shield: '<path d="M12 3 4.5 6v5.5c0 4.6 3.2 8.3 7.5 9.5 4.3-1.2 7.5-4.9 7.5-9.5V6z"/><path d="m9 12 2 2 4-4"/>',
  file: '<path d="M14 3H6.5A1.5 1.5 0 0 0 5 4.5v15A1.5 1.5 0 0 0 6.5 21h11a1.5 1.5 0 0 0 1.5-1.5V8z"/><path d="M14 3v5h5"/><path d="M9 13h6M9 17h6"/>',
  database: '<ellipse cx="12" cy="5.5" rx="7.5" ry="2.8"/><path d="M4.5 5.5v13c0 1.5 3.4 2.8 7.5 2.8s7.5-1.3 7.5-2.8v-13"/><path d="M4.5 12c0 1.5 3.4 2.8 7.5 2.8s7.5-1.3 7.5-2.8"/>',
  calendar: '<rect x="3.5" y="5" width="17" height="16" rx="2"/><path d="M3.5 10h17M8 3v4M16 3v4"/>',
  dollar: '<circle cx="12" cy="12" r="9"/><path d="M15 9.2c-.6-1-1.7-1.5-3-1.5-1.8 0-3 .9-3 2.2 0 3.2 6.2 1.6 6.2 4.4 0 1.3-1.3 2.3-3.2 2.3-1.4 0-2.6-.6-3.2-1.6M12 6v1.7M12 16.6V18"/>',
  cart: '<circle cx="9" cy="20" r="1.3"/><circle cx="18" cy="20" r="1.3"/><path d="M2.5 3.5h3l2.4 11.2a1.5 1.5 0 0 0 1.5 1.2h8.3a1.5 1.5 0 0 0 1.5-1.1L21 7.5H6.4"/>',
  tag: '<path d="M20.6 13.4 13.4 20.6a2 2 0 0 1-2.8 0L3 13V3h10l7.6 7.6a2 2 0 0 1 0 2.8z"/><circle cx="7.5" cy="7.5" r="1.3"/>',
  card: '<rect x="2.5" y="5" width="19" height="14" rx="2.5"/><path d="M2.5 10h19M6.5 15h4"/>',
  trend: '<path d="m3 17 6-6 4 4 8-8"/><path d="M15 7h6v6"/>',
  alert: '<path d="M12 3 2 20h20z"/><path d="M12 10v4.5M12 17.5v.1"/>',
  zap: '<path d="M13 2 4 14h7l-1 8 9-12h-7z"/>',
  sun: '<circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2 12h2M20 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4"/>',
  globe: '<circle cx="12" cy="12" r="9"/><path d="M3 12h18M12 3c2.5 2.7 3.8 5.7 3.8 9s-1.3 6.3-3.8 9c-2.5-2.7-3.8-5.7-3.8-9S9.5 5.7 12 3z"/>',
  lock: '<rect x="4.5" y="10.5" width="15" height="10.5" rx="2"/><path d="M8 10.5V7.5a4 4 0 0 1 8 0v3"/>',
  key: '<circle cx="8" cy="15" r="4"/><path d="m10.8 12.2 8.7-8.7M16 7l2.5 2.5M14 9l2 2"/>',
  download: '<path d="M12 4v11M7 10.5l5 5 5-5M4.5 20h15"/>',
  printer: '<path d="M7 9V3.5h10V9"/><rect x="3.5" y="9" width="17" height="8" rx="2"/><path d="M7 14h10v6.5H7z"/>',
  check: '<circle cx="12" cy="12" r="9"/><path d="m8.5 12 2.5 2.5 4.5-5"/>',
  x: '<circle cx="12" cy="12" r="9"/><path d="m9 9 6 6M15 9l-6 6"/>',
  refresh: '<path d="M20 11a8 8 0 1 0-2.3 5.7"/><path d="M20 4v7h-7"/>',
  info: '<circle cx="12" cy="12" r="9"/><path d="M12 11v5.5M12 7.6v.1"/>',
};

// Giải thích khi di chuột vào ô số liệu và tiêu đề cột của bảng
const HELP = {
  tpv: "Doanh số (TPV – Total Payment Volume): tổng số tiền của mọi giao dịch mua (số tiền dương) trong kỳ, chưa trừ hoàn tiền. Hàng dưới: số của kỳ trọn vẹn gần nhất trong khoảng ngày đã chọn (ghi ở nhãn ô); mũi tên so với kỳ trước và cùng kỳ năm trước.",
  txnCnt: "Tổng số giao dịch trong kỳ, gồm giao dịch mua, hoàn tiền và giao dịch bị lỗi.",
  totalTpv: "Doanh số (TPV) cộng qua mọi ngày trong khoảng “Từ – Đến”: tổng tiền của mọi giao dịch mua, chưa trừ hoàn tiền. Giá trị ròng = doanh số − hoàn tiền.",
  totalTxnCnt: "Tổng số giao dịch của mọi ngày trong khoảng “Từ – Đến”, gồm giao dịch mua, hoàn tiền và giao dịch bị lỗi. Bấm “Toàn bộ” để xem tổng toàn thời gian.",
  totalActiveUsers: "Số chủ thẻ khác nhau có ít nhất một giao dịch trong các tháng của khoảng “Từ – Đến”. Không cộng được từ số theo ngày (một khách giao dịch nhiều ngày) nên đếm theo tháng: tháng đầu và tháng cuối của khoảng được tính cả tháng.",
  refund: "Tổng số tiền các giao dịch hoàn tiền (số tiền âm ở nguồn) trong khoảng “Từ – Đến”, ghi thành số dương.",
  aov: "Giá trị trung bình mỗi giao dịch (AOV – Average Order Value) = doanh số ÷ số giao dịch mua (không tính giao dịch hoàn tiền).",
  activeUsers: "Số chủ thẻ khác nhau có ít nhất một giao dịch trong kỳ.",
  creditLimit: "Tổng hạn mức tín dụng của mọi thẻ đang có. Ảnh chụp tại ngày dữ liệu cuối, không đổi theo khoảng ngày.",
  customers: "Tổng số chủ thẻ trong dữ liệu.",
  activeCustomers: "Số chủ thẻ có ít nhất một giao dịch trong 12 tháng dương lịch tính đến hết tháng chứa ngày “Đến”.",
  spendPerActive: "Chi tiêu ròng trung bình một tháng của một khách có giao dịch = tổng chi tiêu ròng 12 tháng ÷ 12 ÷ số khách có giao dịch.",
  dti: "Tỉ lệ nợ trên thu nhập (DTI – Debt-to-Income) = tổng nợ ÷ thu nhập năm của khách. Trung vị: một nửa số khách có tỉ lệ thấp hơn số này. Ảnh chụp tại ngày dữ liệu cuối.",
  utilization: "Mức dùng hạn mức = chi tiêu ròng trung bình một tháng ÷ tổng hạn mức. Trang Khách hàng: 12 tháng tính đến hết tháng chứa ngày “Đến”, trên mọi khách. Trang Thẻ: 12 tháng cuối của dữ liệu, chỉ tính thẻ có hạn mức > 0.",
  cardCnt: "Tổng số thẻ đã phát hành trong dữ liệu.",
  cardsPerCustomer: "Số thẻ trung bình của một chủ thẻ = số thẻ ÷ số khách.",
  avgLimit: "Hạn mức trung bình một thẻ = tổng hạn mức ÷ số thẻ.",
  chipShare: "Tỉ trọng thẻ có chip EMV. Thẻ chỉ có dải từ dễ bị sao chép hơn.",
  errorRate: "Tỉ lệ giao dịch lỗi = số giao dịch có ít nhất một lỗi (sai PIN, không đủ số dư, lỗi kỹ thuật…) ÷ tổng số giao dịch trong khoảng ngày.",
  fraudRate: "Tỉ lệ gian lận = số giao dịch được gắn nhãn gian lận ÷ tổng số giao dịch trong khoảng ngày.",
  noChip: "Số thẻ không có chip, chỉ có dải từ: dễ bị sao chép (skimming). Ảnh chụp tại ngày dữ liệu cuối.",
  expiredActive: "Số thẻ có giao dịch sau tháng hết hạn của thẻ: dấu hiệu thẻ không được khoá khi hết hạn. Ảnh chụp tại ngày dữ liệu cuối.",
  oldPin: "Số thẻ đổi PIN lần cuối cách năm dữ liệu cuối từ 10 năm trở lên.",
  hasChip: "Thẻ có chip EMV hay chỉ có dải từ.",
  cardLimit: "Hạn mức trung bình một thẻ của nhóm (chỉ tính thẻ có hạn mức > 0).",
  cardUtil: "Chi tiêu ròng trung bình tháng (12 tháng cuối) ÷ tổng hạn mức của nhóm.",
  controlTotal: "Tổng kiểm soát: tổng một cột tiền của bước đó (thu nhập với users, hạn mức với cards, số tiền với giao dịch), dùng để so khớp giữa các bước.",
  difference: "Số dòng đọc − số dòng ghi của bước nạp. Bằng 0 nghĩa là không mất dòng nào.",
  reconTxn: "Tổng số giao dịch trong bảng gold agg_txn_daily; phải bằng số dòng của file nguồn.",
  reconNet: "Tổng giá trị ròng (mua − hoàn tiền) trong gold; phải bằng tổng cột Amount của file nguồn.",
  reconFraud: "Tổng số giao dịch gian lận trong gold; phải bằng số dòng Is Fraud? = Yes của file nguồn.",
  reconCustomers: "Số khách hàng trong gold.customer_360; phải bằng số bản ghi của users.json.",
  reconCards: "Số thẻ trong gold.card_portfolio; phải bằng số dòng của cards.csv.",
  flagged: "Khách vượt ít nhất một trong hai ngưỡng rủi ro tín dụng.",
  highDti: "Khách có tổng nợ lớn hơn 2 lần thu nhập năm.",
  highUtil: "Khách có chi tiêu trung bình tháng (12 tháng cuối) lớn hơn 80% tổng hạn mức.",
  both: "Khách vượt cả hai ngưỡng: nợ cao và dùng hạn mức cao.",
  flaggedLimit: "Tổng hạn mức của các khách cần theo dõi: phần dư nợ tối đa có thể chịu rủi ro.",
  streamLastEvent: "Thời điểm phát sinh (event_ts) của sự kiện mới nhất đã nạp vào lakehouse, giờ Việt Nam.",
  streamGold: "Lúc lượt gần nhất ghi xong gold (bước publish_ops cuối lượt cc_elt, cc_stream), giờ Việt Nam. Dashboard tự tải lại theo mốc này.",
  streamLatency: "Độ trễ = lúc gold được ghi lần cuối − thời điểm phát sinh của sự kiện mới nhất: từ lúc sự kiện vào Kafka tới lúc hiện trên dashboard. Mục tiêu ≤ 3 phút (sự kiện đến giữa lượt cc_stream đang chạy phải chờ lượt sau). Trống khi gold chưa dựng lại sau lô nạp cuối.",
  streamLag: "Số message còn trong Kafka chưa nạp, đo ở lượt nạp cuối của từng partition. Lớn hơn 0 nghĩa là lượt sau sẽ nạp tiếp.",
  streamRejected: "Tổng số message bị loại (sai định dạng K1, sai khoá K2) và chuyển sang topic cc.dead_letter kèm lý do. Message lỗi không vào lake vì còn PAN, CVV, PII gốc.",
  streamWritten: "Tổng số sự kiện đã ghi vào các bảng *_changes của bronze (thêm + sửa), qua mọi lô.",
  streamHeld: "Thêm: bản ghi mới (op = c). Sửa: bản ghi đầy đủ sau khi sửa (op = u); silver giữ bản mới nhất của mỗi user, thẻ.",
  streamOffset: "Đoạn offset Kafka của lô trong partition: offset là số thứ tự message, dùng làm khoá để đọc lại không sinh dòng trùng.",
};
const SOURCE_NAMES = { users: "Chủ thẻ", cards: "Thẻ", transactions: "Giao dịch" };
const REFRESH_STORAGE_KEY = "mis.refreshSeconds";
const DEFAULT_REFRESH_SECONDS = 10;
const RETRY_MS = 5000;
const FRESH_HIGHLIGHT_MS = 8000;

const loadedPages = {};
const charts = {};
const pageData = {};
let spendingData = null;
let dataBounds = null;
let range = { start: "", end: "" };

const integer = new Intl.NumberFormat("vi-VN");
const decimal2 = new Intl.NumberFormat("vi-VN", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const compact = new Intl.NumberFormat("en-US", { notation: "compact", maximumFractionDigits: 1 });

function icon(name) {
  return `<svg class="icon" viewBox="0 0 24 24" aria-hidden="true">${ICONS[name] || ""}</svg>`;
}

function escapeHtml(text) {
  return String(text).replace(/&/g, "&amp;").replace(/"/g, "&quot;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
}

function helpAttr(text) {
  return text ? ` data-help="${escapeHtml(text)}" tabindex="0"` : "";
}

function isMissing(value) {
  return value === null || value === undefined;
}

function percent(value, digits = 1) {
  return isMissing(value) ? "–" : (value * 100).toFixed(digits).replace(".", ",") + "%";
}

function money(value) {
  return isMissing(value) ? "–" : "$" + integer.format(Math.round(value));
}

function moneyExact(value) {
  return isMissing(value) ? "–" : "$" + decimal2.format(value);
}

function moneyShort(value) {
  return isMissing(value) ? "–" : "$" + compact.format(value);
}

function count(value) {
  return isMissing(value) ? "–" : integer.format(value);
}

function ratioText(value, digits = 2) {
  return isMissing(value) ? "–" : value.toFixed(digits).replace(".", ",");
}

function durationText(seconds) {
  if (isMissing(seconds)) {
    return "–";
  }
  const total = Math.round(seconds);
  if (total < 60) {
    return `${total} giây`;
  }
  const hours = Math.floor(total / 3600);
  const minutes = Math.floor((total % 3600) / 60);
  return hours ? `${hours} giờ ${minutes} phút` : `${minutes} phút ${total % 60} giây`;
}

// "2026-12-09 10:15:30" → "10:15:30 09/12"
function timeText(stamp) {
  return stamp ? `${stamp.slice(11, 19)} ${stamp.slice(8, 10)}/${stamp.slice(5, 7)}` : "–";
}

function dateText(isoDate) {
  return isoDate ? isoDate.slice(0, 10).split("-").reverse().join("/") : "–";
}

function cssVar(name) {
  return getComputedStyle(document.documentElement).getPropertyValue(name).trim();
}

async function getJson(url) {
  const response = await fetch(url);
  const body = await response.json().catch(() => ({}));
  if (!response.ok) {
    const error = new Error(body.detail || "Lỗi " + response.status);
    error.status = response.status;
    throw error;
  }
  document.getElementById("banner").hidden = true;
  return body;
}

function showError(error) {
  const banner = document.getElementById("banner");
  banner.textContent = error.status === 503 ? error.message : "Không tải được dữ liệu: " + error.message;
  banner.hidden = false;
}

// ---------- Chú giải khi di chuột ----------

const helpTip = document.getElementById("help-tip");
let helpTarget = null;

function showHelp(element) {
  helpTarget = element;
  helpTip.textContent = element.dataset.help;
  helpTip.hidden = false;
  const box = element.getBoundingClientRect();
  const tip = helpTip.getBoundingClientRect();
  const left = Math.min(Math.max(8, box.left), window.innerWidth - tip.width - 8);
  const below = box.bottom + 8;
  const top = below + tip.height > window.innerHeight - 8 ? box.top - tip.height - 8 : below;
  helpTip.style.left = left + "px";
  helpTip.style.top = Math.max(8, top) + "px";
}

function hideHelp() {
  helpTarget = null;
  helpTip.hidden = true;
}

function helpFrom(event) {
  return event.target.closest ? event.target.closest("[data-help]") : null;
}

document.addEventListener("pointerover", (event) => {
  const element = helpFrom(event);
  if (element && element !== helpTarget) {
    showHelp(element);
  } else if (!element) {
    hideHelp();
  }
});
document.addEventListener("focusin", (event) => {
  const element = helpFrom(event);
  if (element) {
    showHelp(element);
  }
});
document.addEventListener("focusout", hideHelp);
window.addEventListener("scroll", hideHelp, { passive: true });

// tiêu đề có giải thích: thêm biểu tượng (i) và cho phép dùng bàn phím
function markHelpTitles() {
  document.querySelectorAll("h2[data-help], .tag[data-help], #date-control, #period-control, #refresh-control, .sidebar-foot").forEach((element) => {
    element.tabIndex = 0;
    if (element.tagName === "H2" && !element.querySelector(".info")) {
      element.insertAdjacentHTML("beforeend", `<span class="info">${icon("info")}</span>`);
    }
  });
}

// ---------- Biểu đồ dùng chung ----------

// Mọi biểu đồ dùng chung kiểu chữ, màu trục, lưới, vị trí tên trục; chỉ cần truyền phần riêng
function draw(id, option) {
  if (!charts[id]) {
    charts[id] = echarts.init(document.getElementById(id));
  }
  const text = cssVar("--muted");
  const line = cssVar("--line");
  const axis = (items) => [].concat(items).map((item) => ({
    axisLine: { lineStyle: { color: line } },
    axisTick: { show: false },
    splitLine: { lineStyle: { color: line, type: "dashed" } },
    nameLocation: "middle",
    nameGap: 30,
    nameTextStyle: { color: cssVar("--text"), fontWeight: 500, fontSize: 12 },
    ...item,
    axisLabel: { color: text, ...(item.axisLabel || {}) },
  }));
  const base = {
    color: COLORS,
    textStyle: { fontFamily: "Inter, system-ui, sans-serif", color: text },
    grid: { left: 72, right: 24, top: 40, bottom: 52, containLabel: false },
    tooltip: { trigger: "axis", backgroundColor: cssVar("--panel"), borderColor: line, textStyle: { color: cssVar("--text") }, confine: true },
    legend: option.legend ? { top: 0, left: 0, icon: "circle", itemWidth: 8, itemHeight: 8, textStyle: { color: text }, ...option.legend } : undefined,
  };
  const merged = { ...base, ...option, legend: base.legend };
  if (option.tooltip) {
    merged.tooltip = { ...base.tooltip, ...option.tooltip };
  }
  if (option.xAxis) {
    merged.xAxis = axis(option.xAxis);
  }
  if (option.yAxis) {
    merged.yAxis = axis(option.yAxis);
  }
  charts[id].setOption(merged, true);
}

function resizeCharts() {
  Object.values(charts).forEach((chart) => chart.resize());
}

function gradient(color) {
  return new echarts.graphic.LinearGradient(0, 0, 0, 1, [{ offset: 0, color: color + "33" }, { offset: 1, color: color + "00" }]);
}

function endLabel(color, formatter) {
  return { show: true, formatter: (p) => formatter(p.value), backgroundColor: color, color: "#fff", padding: [3, 7], borderRadius: 6, fontWeight: 600, fontSize: 11 };
}

function setCards(id, items) {
  document.getElementById(id).innerHTML = items.map((item) => `
    <div class="kpi"${helpAttr(item.help)}>
      <div class="kpi-label">${icon(item.icon)}<span>${item.label}</span>${item.help ? `<span class="info">${icon("info")}</span>` : ""}</div>
      <div class="kpi-value">${item.value}</div>
      ${item.note ? `<div class="kpi-note">${item.note}</div>` : ""}
    </div>`).join("");
}

function changeText(value, label, unit = "%") {
  if (isMissing(value)) {
    return `<span class="flat">–</span> ${label}`;
  }
  const css = value > 0 ? "up" : value < 0 ? "down" : "flat";
  const arrow = value > 0 ? "↑" : value < 0 ? "↓" : "→";
  const amount = unit === "pp" ? (Math.abs(value) * 100).toFixed(3).replace(".", ",") + " điểm %" : percent(Math.abs(value));
  return `<span class="${css}">${arrow} ${amount}</span> ${label}`;
}

function badge(status, level) {
  if (status === "pass") {
    return '<span class="badge pass">Đạt</span>';
  }
  return level === "warn" ? '<span class="badge warn">Cảnh báo</span>' : '<span class="badge fail">Không đạt</span>';
}

// headers: chuỗi, hoặc [tên cột, giải thích]
function fillTable(id, headers, rows, numeric = []) {
  const head = "<thead><tr>" + headers.map((header, i) => {
    const [label, help] = Array.isArray(header) ? header : [header, ""];
    const css = (numeric.includes(i) ? "num" : "") + (help ? " has-help" : "");
    return `<th class="${css}"${helpAttr(help)}>${label}</th>`;
  }).join("") + "</tr></thead>";
  const body = rows.map((cells) => {
    const css = cells.rowClass ? ` class="${cells.rowClass}"` : "";
    return `<tr${css}>` + cells.map((c, i) => `<td class="${numeric.includes(i) ? "num" : ""}">${isMissing(c) ? "–" : c}</td>`).join("") + "</tr>";
  }).join("");
  document.getElementById(id).innerHTML = head + "<tbody>" + body + "</tbody>";
}

function fillLegend(id, items) {
  document.getElementById(id).innerHTML = items.map((item) => `
    <li><span class="dot" style="background:${item.color}"></span>
    <span>${item.name}<div class="sub">${item.sub}</div></span><b>${item.value}</b></li>`).join("");
}

function donut(id, items) {
  draw(id, {
    tooltip: { trigger: "item", formatter: (p) => `${p.name}: ${percent(p.percent / 100)}` },
    series: [{
      type: "pie", radius: ["58%", "86%"], center: ["50%", "50%"], avoidLabelOverlap: true, label: { show: false },
      itemStyle: { borderColor: cssVar("--panel"), borderWidth: 3, borderRadius: 6 },
      data: items.map((item) => ({ name: item.name, value: item.value, itemStyle: { color: item.color } })),
    }],
  });
}

// Số dòng cần hiện của biểu đồ xếp hạng: giá trị của ô chọn top N, và cập nhật số trên tiêu đề
function topRows(selectId, titleId, rows) {
  const value = document.getElementById(selectId).value;
  const shown = value === "all" ? rows : rows.slice(0, Number(value));
  document.getElementById(titleId).textContent = shown.length;
  return shown;
}

// ---------- Khoảng ngày ----------

function rangeQuery() {
  return `start=${range.start}&end=${range.end}`;
}

function isFullRange() {
  return range.start === dataBounds.first_date && range.end === dataBounds.as_of_date;
}

function rangeText() {
  return `${dateText(range.start)} – ${dateText(range.end)}`;
}

// địa chỉ #/tên-trang?from=…&to=… giữ trang và khoảng ngày khi tải lại hoặc gửi đường dẫn
// (dấu / để trình duyệt không cuộn tới phần tử cùng id)
function readHash() {
  const [path, query] = location.hash.replace(/^#\/?/, "").split("?");
  const name = PAGE_ALIASES[path] || path;
  const params = new URLSearchParams(query || "");
  return { page: PAGES[name] ? name : "overview", from: params.get("from"), to: params.get("to") };
}

function clampDate(value, fallback) {
  if (!value || !/^\d{4}-\d{2}-\d{2}$/.test(value)) {
    return fallback;
  }
  if (value < dataBounds.first_date) {
    return dataBounds.first_date;
  }
  return value > dataBounds.as_of_date ? dataBounds.as_of_date : value;
}

function writeHash(page, start, end) {
  const full = start === dataBounds.first_date && end === dataBounds.as_of_date;
  location.hash = "/" + page + (full ? "" : `?from=${start}&to=${end}`);
}

function applyRange(from, to) {
  let start = clampDate(from, dataBounds.first_date);
  let end = clampDate(to, dataBounds.as_of_date);
  if (start > end) {
    [start, end] = [end, start];
  }
  range = { start, end };
  document.getElementById("date-start").value = start;
  document.getElementById("date-end").value = end;
}

// giới hạn ô chọn ngày theo khoảng gold có dữ liệu (gọi lại khi gold đổi)
function setBounds(bounds) {
  dataBounds = bounds;
  for (const id of ["date-start", "date-end"]) {
    document.getElementById(id).min = bounds.first_date;
    document.getElementById(id).max = bounds.as_of_date;
  }
  document.getElementById("as-of").textContent = "Dữ liệu đến " + dateText(bounds.as_of_date);
}

function setupDateControl(bounds) {
  const startInput = document.getElementById("date-start");
  const endInput = document.getElementById("date-end");
  setBounds(bounds);
  document.getElementById("date-control").addEventListener("submit", (event) => {
    event.preventDefault();
    const start = startInput.value || dataBounds.first_date;
    const end = endInput.value || dataBounds.as_of_date;
    if (start > end) {
      showError(new Error("Ngày bắt đầu phải trước hoặc bằng ngày kết thúc"));
      return;
    }
    writeHash(readHash().page, start, end);
  });
  document.getElementById("date-reset").addEventListener("click", () => writeHash(readHash().page, dataBounds.first_date, dataBounds.as_of_date));
}

// ---------- Tổng quan chi tiêu ----------

// nhãn của một kỳ: 01/2020, 13/01–19/01/2020 hoặc 31/01/2020
function periodText(period, row) {
  const [year, month] = row.period_start.split("-");
  if (period === "monthly") {
    return `${month}/${year}`;
  }
  if (period === "weekly") {
    return `${dateText(row.period_start).slice(0, 5)}–${dateText(row.period_end)}`;
  }
  return dateText(row.period_start);
}

function setTotalCards(totals) {
  const days = count(totals.day_cnt);
  document.getElementById("totals-heading").innerHTML = `Tổng cả khoảng <strong>${rangeText()}</strong> · ${days} ngày`;
  setCards("total-cards", [
    { icon: "dollar", label: "Doanh số (TPV)", value: money(totals.gross_amount), note: `Giá trị ròng ${money(totals.net_amount)}`, help: HELP.totalTpv },
    { icon: "cart", label: "Số giao dịch", value: count(totals.txn_cnt), note: `${count(totals.purchase_cnt)} giao dịch mua`, help: HELP.totalTxnCnt },
    { icon: "tag", label: "Giá trị TB (AOV)", value: moneyExact(totals.avg_ticket), help: HELP.aov },
    { icon: "users", label: "Khách hoạt động", value: count(totals.active_users), help: HELP.totalActiveUsers },
    { icon: "trend", label: "Hoàn tiền", value: money(totals.refund_amount), help: HELP.refund },
  ]);
}

async function loadKpi() {
  const period = document.getElementById("period").value;
  const data = await getJson(`/api/kpi?period=${period}&limit=${PERIOD_LIMITS[period]}&${rangeQuery()}`);
  setTotalCards(data.totals);
  const latest = data.latest;
  const heading = document.getElementById("period-heading");
  if (!latest) {
    heading.textContent = `Khoảng ${rangeText()} không có ${PERIOD_UNITS[period]} nào trọn vẹn; chọn khoảng dài hơn hoặc đổi độ dài kỳ.`;
    setCards("kpi-cards", []);
    return;
  }
  const c = data.changes;
  const prev = "so với " + PERIOD_NAMES[period];
  const both = (field) => changeText(c[field].prev, prev) + "<br>" + changeText(c[field].yoy, "so với năm trước");
  const tag = `<span class="kpi-period">${periodText(period, latest)}</span>`;
  const days = period === "monthly" ? ` (từ ${dateText(latest.period_start)} đến ${dateText(latest.period_end)})` : "";
  heading.innerHTML = `Riêng ${PERIOD_UNITS[period]} trọn vẹn gần nhất: <strong>${periodText(period, latest)}</strong>${days}`;
  setCards("kpi-cards", [
    { icon: "dollar", label: `Doanh số (TPV) ${tag}`, value: money(latest.gross_amount), note: both("gross_amount"), help: HELP.tpv },
    { icon: "cart", label: `Số giao dịch ${tag}`, value: count(latest.txn_cnt), note: both("txn_cnt"), help: HELP.txnCnt },
    { icon: "tag", label: `Giá trị TB (AOV) ${tag}`, value: moneyExact(latest.avg_ticket), note: both("avg_ticket"), help: HELP.aov },
    { icon: "users", label: `Khách hoạt động ${tag}`, value: count(latest.active_users), note: both("active_users"), help: HELP.activeUsers },
    { icon: "card", label: "Tổng hạn mức tín dụng", value: money(data.credit.total_credit_limit),
      note: `${count(data.credit.card_cnt)} thẻ · ${count(data.credit.customer_cnt)} khách<br>Tại ngày dữ liệu cuối`, help: HELP.creditLimit },
  ]);
}

function drawTrend() {
  const range24 = document.getElementById("trend-range").value;
  const blue = COLORS[0];
  const violet = COLORS[1];
  let labels;
  let amounts;
  let counts;
  let complete;
  if (range24 === "year") {
    const y = spendingData.yearly;
    labels = (y.year || []).map(String);
    amounts = y.gross_amount || [];
    counts = y.txn_cnt || [];
    complete = y.is_complete_period || [];
  } else {
    const m = spendingData.monthly;
    const months = m.month || [];
    const start = range24 === "all" ? 0 : Math.max(0, months.length - Number(range24));
    labels = months.slice(start).map((d) => d.slice(0, 7));
    amounts = m.gross_amount.slice(start);
    counts = m.txn_cnt.slice(start);
    complete = m.is_complete_period.slice(start);
  }
  // kỳ chưa đủ dữ liệu: nét đứt nối từ kỳ trọn vẹn liền trước
  const solid = (values) => values.map((v, i) => (complete[i] ? v : null));
  const dashed = (values) => values.map((v, i) => (!complete[i] || complete[i + 1] === false || complete[i - 1] === false ? v : null));
  const hasPartial = complete.includes(false);
  const series = [
    { name: "Doanh số (USD)", type: "line", smooth: true, showSymbol: range24 !== "all", symbolSize: 6, data: solid(amounts), color: blue,
      areaStyle: { color: gradient(blue) }, lineStyle: { width: 2.5 }, endLabel: hasPartial ? undefined : endLabel(blue, moneyShort) },
    { name: "Số giao dịch", type: "line", smooth: true, showSymbol: range24 !== "all", symbolSize: 6, yAxisIndex: 1, data: solid(counts), color: violet,
      lineStyle: { width: 2.5 }, endLabel: hasPartial ? undefined : endLabel(violet, (v) => compact.format(v)) },
  ];
  if (hasPartial) {
    series.push(
      { name: "Chưa đủ dữ liệu", type: "line", data: dashed(amounts), color: blue, showSymbol: false, lineStyle: { type: "dashed", width: 2 }, tooltip: { show: false } },
      { name: "Chưa đủ dữ liệu", type: "line", yAxisIndex: 1, data: dashed(counts), color: violet, showSymbol: false,
        lineStyle: { type: "dashed", width: 2 }, tooltip: { show: false } },
    );
  }
  draw("chart-trend", {
    legend: { data: ["Doanh số (USD)", "Số giao dịch", ...(hasPartial ? ["Chưa đủ dữ liệu"] : [])] },
    grid: { left: 76, right: 96, top: window.innerWidth < 560 ? 64 : 44, bottom: 52 },
    tooltip: { trigger: "axis" },
    xAxis: { type: "category", data: labels, boundaryGap: false, splitLine: { show: false }, name: range24 === "year" ? "Năm" : "Tháng" },
    yAxis: [
      { type: "value", axisLabel: { formatter: moneyShort }, name: "Doanh số (USD)", nameGap: 54 },
      { type: "value", splitLine: { show: false }, axisLabel: { formatter: (v) => compact.format(v) }, name: "Số giao dịch", nameGap: 44 },
    ],
    series,
  });
}

function renderHighlights(h) {
  const items = [];
  if (h.last_year) {
    items.push({ icon: "trend", value: moneyShort(h.last_year.gross_amount), label: `Doanh số năm ${h.last_year.year}`,
      delta: changeText(h.last_year.gross_amount_yoy, ""), help: "Doanh số (TPV) của năm trọn vẹn gần nhất trong khoảng ngày, so với năm trước đó." });
    items.push({ icon: "cart", value: compact.format(h.last_year.txn_cnt), label: `Giao dịch năm ${h.last_year.year}`,
      delta: changeText(h.last_year.txn_cnt_yoy, ""), help: "Số giao dịch của năm trọn vẹn gần nhất trong khoảng ngày, so với năm trước đó." });
  }
  if (h.peak_month) {
    items.push({ icon: "sun", value: "Tháng " + h.peak_month.month, label: "Cao điểm mùa vụ",
      delta: `<span class="up">+${percent(h.peak_month.season_index - 1)}</span>`, help: "Tháng có chỉ số mùa vụ cao nhất: giá trị ròng cao hơn trung bình tháng của năm bao nhiêu %." });
  }
  if (h.top_mcc) {
    items.push({ icon: "tag", value: h.top_mcc.mcc_group, label: "Nhóm ngành chi tiêu lớn nhất", delta: `<span class="flat">${percent(h.top_mcc.share)}</span>`,
      help: "Nhóm ngành hàng có giá trị ròng lớn nhất trong khoảng ngày, kèm tỉ trọng trong tổng giá trị ròng." });
  }
  const online = h.channels.find((c) => c.channel === "Online");
  if (online) {
    items.push({ icon: "globe", value: percent(online.share), label: "Tỉ trọng giao dịch trực tuyến", delta: "",
      help: "Số giao dịch Online ÷ tổng số giao dịch trong khoảng ngày." });
  }
  document.getElementById("highlights").innerHTML = items.map((item) => `
    <li${helpAttr(item.help)}><span class="icon-box">${icon(item.icon)}</span>
    <span><div class="value">${item.value}</div><div class="label">${item.label}</div></span>
    <span class="delta">${item.delta}</span></li>`).join("");
}

function drawTopMcc() {
  const rows = topRows("top-mcc-select", "top-mcc-n", spendingData.top_mcc);
  const maxNet = Math.max(...rows.map((r) => r.net_amount), 1);
  document.getElementById("top-mcc").innerHTML = rows.map((r) => `
    <li${helpAttr(`${r.mcc_group}: giá trị ròng ${money(r.net_amount)}, ${count(r.txn_cnt)} giao dịch, chiếm ${percent(r.share)} tổng giá trị ròng; tỉ lệ hoàn tiền ${percent(r.refund_rate)}, tỉ lệ gian lận ${percent(r.fraud_rate, 3)}.`)}>
    <span class="name">${r.mcc_group}</span>
    <span class="track"><span class="fill" style="width:${(Math.max(r.net_amount, 0) / maxNet) * 100}%; display:block"></span></span>
    <span class="num">${moneyShort(r.net_amount)} · ${percent(r.share, 0)}</span></li>`).join("");
}

async function loadOverview() {
  const [, data] = await Promise.all([loadKpi(), getJson(`/api/spending?${rangeQuery()}`)]);
  spendingData = data;
  drawTrend();
  renderHighlights(data.highlights);
  drawTopMcc();

  const channels = data.channels.total.map((c) => ({
    name: c.channel, value: c.txn_cnt, color: CHANNEL_COLORS[c.channel],
    sub: `${compact.format(c.txn_cnt)} giao dịch · ${moneyShort(c.net_amount)}`,
  }));
  donut("chart-channel-donut", channels);
  fillLegend("channel-legend", data.channels.total.map((c, i) => ({ ...channels[i], value: percent(c.share) })));

  draw("chart-season", {
    tooltip: { valueFormatter: (v) => percent(v - 1, 1) + " so với TB năm" },
    grid: { left: 72, right: 16, top: 24, bottom: 52 },
    xAxis: { type: "category", data: data.seasonality.map((r) => MONTH_NAMES[r.month - 1]), name: "Tháng trong năm" },
    yAxis: { type: "value", min: (v) => Math.floor(v.min * 10) / 10, axisLabel: { formatter: (v) => percent(v - 1, 0) }, name: "Chênh lệch so với TB năm", nameGap: 48 },
    series: [{
      type: "bar", barWidth: "55%", itemStyle: { borderRadius: [6, 6, 0, 0] },
      data: data.seasonality.map((r) => ({ value: r.season_index, itemStyle: { color: r.season_index >= 1 ? COLORS[0] : "#c7d4f5" } })),
      markLine: { symbol: "none", data: [{ yAxis: 1 }], lineStyle: { color: cssVar("--muted"), type: "dashed" }, label: { formatter: "TB năm", position: "insideStartTop" } },
    }],
  });

  draw("chart-channel-years", {
    legend: {},
    tooltip: { valueFormatter: (v) => percent(v) },
    grid: { left: 72, right: 16, top: 40, bottom: 52 },
    xAxis: { type: "category", data: data.channels.years.map(String), name: "Năm" },
    yAxis: { type: "value", max: 1, axisLabel: { formatter: (v) => percent(v, 0) }, name: "Tỉ trọng số giao dịch", nameGap: 48 },
    series: data.channels.yearly.map((s) => ({ name: s.channel, type: "bar", stack: "share", barWidth: "70%", data: s.share, color: CHANNEL_COLORS[s.channel] })),
  });
}

// ---------- Khách hàng ----------

function spendDtiChart(id, rows, axisName) {
  draw(id, {
    legend: {},
    grid: { left: 76, right: 64, top: 40, bottom: 52 },
    xAxis: { type: "category", data: rows.map((r) => r.label), name: axisName },
    yAxis: [
      { type: "value", axisLabel: { formatter: moneyShort }, name: "Chi tiêu TB 12 tháng / khách (USD)", nameGap: 54 },
      { type: "value", splitLine: { show: false }, axisLabel: { formatter: (v) => v.toFixed(1) }, name: "Nợ / thu nhập (lần)", nameGap: 40 },
    ],
    tooltip: { formatter: (ps) => `<b>${ps[0].name}</b> (${count(rows[ps[0].dataIndex].customer_cnt)} khách)<br>` +
      ps.map((p) => `${p.marker}${p.seriesName}: ${p.seriesIndex === 0 ? money(p.value) : ratioText(p.value)}`).join("<br>") },
    series: [
      { name: "Chi tiêu TB 12 tháng / khách", type: "bar", barWidth: "45%", itemStyle: { borderRadius: [6, 6, 0, 0] }, data: rows.map((r) => r.avg_spend_12m) },
      { name: "Nợ / thu nhập (trung vị)", type: "line", yAxisIndex: 1, smooth: true, symbolSize: 8, data: rows.map((r) => r.median_dti) },
    ],
  });
}

function drawStates() {
  const rows = topRows("top-states-select", "top-states-n", pageData.customers.states);
  draw("chart-states", {
    legend: {},
    grid: { left: 64, right: 76, top: 40, bottom: 52 },
    xAxis: { type: "category", data: rows.map((r) => r.label), name: "Bang (nơi khách ở)", axisLabel: { interval: 0 } },
    yAxis: [
      { type: "value", name: "Số khách", nameGap: 44 },
      { type: "value", splitLine: { show: false }, axisLabel: { formatter: moneyShort }, name: "Chi tiêu TB 12 tháng / khách (USD)", nameGap: 54 },
      { type: "value", show: false },
    ],
    tooltip: { formatter: (ps) => `<b>${ps[0].name}</b><br>` +
      ps.map((p) => `${p.marker}${p.seriesName}: ${p.seriesIndex === 0 ? count(p.value) : p.seriesIndex === 1 ? money(p.value) : ratioText(p.value)}`).join("<br>") },
    series: [
      { name: "Số khách", type: "bar", barWidth: "45%", itemStyle: { borderRadius: [6, 6, 0, 0] }, data: rows.map((r) => r.customer_cnt) },
      { name: "Chi tiêu TB 12 tháng / khách", type: "line", yAxisIndex: 1, smooth: true, data: rows.map((r) => r.avg_spend_12m) },
      { name: "Nợ / thu nhập (trung vị)", type: "line", yAxisIndex: 2, smooth: true, lineStyle: { type: "dashed" }, data: rows.map((r) => r.median_dti) },
    ],
  });
}

async function loadCustomers() {
  const data = await getJson(`/api/customers?${rangeQuery()}`);
  pageData.customers = data;
  const t = data.totals;
  setCards("customer-cards", [
    { icon: "users", label: "Khách hàng", value: count(t.customer_cnt), help: HELP.customers },
    { icon: "cart", label: "Khách có giao dịch 12 tháng", value: count(t.active_cnt), note: `${percent(t.active_cnt / t.customer_cnt)} số khách`, help: HELP.activeCustomers },
    { icon: "dollar", label: "Chi tiêu TB tháng / khách", value: money(t.spend_per_active), help: HELP.spendPerActive },
    { icon: "alert", label: "Nợ / thu nhập (trung vị)", value: ratioText(t.median_dti), help: HELP.dti },
    { icon: "trend", label: "Mức dùng hạn mức", value: percent(t.utilization), help: HELP.utilization },
  ]);
  spendDtiChart("chart-age", data.age, "Nhóm tuổi");
  spendDtiChart("chart-income", data.income, "Nhóm thu nhập năm (USD)");

  draw("chart-limit-box", {
    tooltip: { trigger: "item", formatter: (p) => `<b>${p.name}</b><br>Thấp nhất: ${money(p.value[1])}<br>Q1: ${money(p.value[2])}<br>Trung vị: ${money(p.value[3])}<br>Q3: ${money(p.value[4])}<br>Cao nhất: ${money(p.value[5])}` },
    grid: { left: 76, right: 16, top: 24, bottom: 52 },
    xAxis: { type: "category", data: data.income.map((r) => r.label), name: "Nhóm thu nhập năm (USD)" },
    yAxis: { type: "value", axisLabel: { formatter: moneyShort }, name: "Tổng hạn mức / khách (USD)", nameGap: 54 },
    series: [{ type: "boxplot", data: data.income.map((r) => r.credit_limit_box), itemStyle: { color: cssVar("--accent-soft"), borderColor: COLORS[0], borderWidth: 1.5 } }],
  });

  draw("chart-segments", {
    tooltip: { trigger: "item", formatter: (p) => `${p.name}: ${count(p.value)} khách (${percent(p.percent / 100)})` },
    legend: { bottom: 0, top: "auto" },
    series: [{ type: "pie", radius: ["45%", "72%"], center: ["50%", "44%"], label: { show: false }, itemStyle: { borderColor: cssVar("--panel"), borderWidth: 3, borderRadius: 6 },
      data: data.segments.map((r) => ({ name: r.label, value: r.customer_cnt })) }],
  });

  drawStates();

  const cohort = data.cohort;
  draw("chart-cohort", {
    tooltip: { trigger: "item", formatter: (p) => `Khách bắt đầu năm ${cohort.cohorts[p.value[1]].year} (${count(cohort.cohorts[p.value[1]].customer_cnt)} khách)<br>Sau ${p.value[0]} năm: ${percent(p.value[2])} còn giao dịch` },
    grid: { left: 112, right: 16, top: 16, bottom: 84 },
    xAxis: { type: "category", data: Array.from({ length: cohort.max_years_after + 1 }, (_, i) => String(i)), name: "Số năm sau năm giao dịch đầu tiên", nameGap: 28, splitArea: { show: false } },
    yAxis: { type: "category", data: cohort.cohorts.map((c) => `${c.year} (${c.customer_cnt})`), inverse: true, name: "Năm giao dịch đầu tiên (số khách)", nameGap: 88 },
    visualMap: { min: 0.8, max: 1, calculable: false, orient: "horizontal", left: "center", bottom: 0, itemHeight: 160, itemWidth: 10,
      inRange: { color: ["#eef3ff", "#9db8ff", "#2f6bff"] }, textStyle: { color: cssVar("--muted") }, formatter: (v) => percent(v, 0) },
    series: [{ type: "heatmap", data: cohort.cells, itemStyle: { borderColor: cssVar("--panel"), borderWidth: 1 } }],
  });
}

// ---------- Thẻ ----------

async function loadCards() {
  const cards = await getJson("/api/cards");
  const t = cards.totals;
  setCards("card-cards", [
    { icon: "card", label: "Thẻ phát hành", value: count(t.card_cnt), note: `${ratioText(t.cards_per_customer, 1)} thẻ / khách`, help: HELP.cardCnt },
    { icon: "dollar", label: "Tổng hạn mức tín dụng", value: money(t.total_credit_limit), note: `${count(t.customer_cnt)} khách`, help: HELP.creditLimit },
    { icon: "tag", label: "Hạn mức TB / thẻ", value: money(t.avg_credit_limit), help: HELP.avgLimit },
    { icon: "lock", label: "Thẻ có chip", value: percent(t.chip_share), note: `${count(t.no_chip_cnt)} thẻ chỉ có dải từ`, help: HELP.chipShare },
    { icon: "trend", label: "Mức dùng hạn mức", value: percent(t.utilization), help: HELP.utilization },
  ]);

  const brands = cards.by_brand.map((b, i) => ({ name: b.label, value: b.card_cnt, color: COLORS[i], sub: `${count(b.card_cnt)} thẻ · hạn mức TB ${money(b.avg_credit_limit)}` }));
  donut("chart-brand-donut", brands);
  fillLegend("brand-legend", cards.by_brand.map((b, i) => ({ ...brands[i], value: percent(b.share) })));

  draw("chart-card-types", {
    legend: {},
    grid: { left: 72, right: 76, top: 40, bottom: 52 },
    xAxis: { type: "category", data: cards.by_type.map((r) => r.label), name: "Loại thẻ" },
    yAxis: [
      { type: "value", name: "Số thẻ", nameGap: 48 },
      { type: "value", splitLine: { show: false }, axisLabel: { formatter: moneyShort }, name: "Hạn mức TB / thẻ (USD)", nameGap: 50 },
    ],
    tooltip: { formatter: (ps) => `<b>${ps[0].name}</b><br>` + ps.map((p) => `${p.marker}${p.seriesName}: ${p.seriesIndex === 0 ? count(p.value) : money(p.value)}`).join("<br>") },
    series: [
      { name: "Số thẻ", type: "bar", barWidth: "40%", itemStyle: { borderRadius: [6, 6, 0, 0] }, data: cards.by_type.map((r) => r.card_cnt) },
      { name: "Hạn mức TB / thẻ", type: "line", yAxisIndex: 1, symbolSize: 8, data: cards.by_type.map((r) => r.avg_credit_limit) },
    ],
  });

  fillTable("card-table", ["Tổ chức thẻ", "Loại thẻ", ["Chip", HELP.hasChip], "Số thẻ", ["Hạn mức TB", HELP.cardLimit], ["Mức dùng hạn mức", HELP.cardUtil],
    ["Hết hạn vẫn giao dịch", HELP.expiredActive], ["PIN cũ ≥ 10 năm", HELP.oldPin]],
    cards.groups.map((g) => [g.card_brand, g.card_type, g.has_chip ? "Có" : '<span class="badge warn">Không</span>', count(g.card_cnt),
      money(g.avg_credit_limit), percent(g.credit_utilization), count(g.expired_active_cnt), count(g.old_pin_cnt)]), [3, 4, 5, 6, 7]);
}

// ---------- Rủi ro và tuân thủ ----------

function drawFraudMcc() {
  const rows = topRows("top-fraud-mcc-select", "top-fraud-mcc-n", pageData.risk.fraud_mcc);
  draw("chart-fraud-mcc", {
    grid: { left: 204, right: 32, top: 8, bottom: 52 },
    tooltip: { formatter: (ps) => `<b>${ps[0].name}</b><br>Tỉ lệ: ${percent(ps[0].value, 3)}<br>${count(rows[ps[0].dataIndex].fraud_cnt)} / ${count(rows[ps[0].dataIndex].txn_cnt)} giao dịch` },
    xAxis: { type: "value", axisLabel: { formatter: (v) => percent(v, 2) }, name: "Tỉ lệ gian lận" },
    yAxis: { type: "category", data: rows.map((r) => r.label), inverse: true, name: "Nhóm ngành hàng", nameGap: 184 },
    series: [{ type: "bar", barWidth: "55%", itemStyle: { borderRadius: [0, 6, 6, 0] }, data: rows.map((r) => r.fraud_rate), color: COLORS[4] }],
  });
}

function drawFraudState() {
  const rows = topRows("top-fraud-state-select", "top-fraud-state-n", pageData.risk.fraud_state);
  draw("chart-fraud-state", {
    grid: { left: 72, right: 16, top: 16, bottom: 52 },
    tooltip: { formatter: (ps) => `<b>${ps[0].name}</b><br>Tỉ lệ: ${percent(ps[0].value, 3)}<br>${count(rows[ps[0].dataIndex].fraud_cnt)} / ${count(rows[ps[0].dataIndex].txn_cnt)} giao dịch` },
    xAxis: { type: "category", data: rows.map((r) => r.label), name: "Bang (nơi bán)", axisLabel: { interval: 0 } },
    yAxis: { type: "value", axisLabel: { formatter: (v) => percent(v, 2) }, name: "Tỉ lệ gian lận", nameGap: 52 },
    series: [{ type: "bar", barWidth: "50%", itemStyle: { borderRadius: [6, 6, 0, 0] }, data: rows.map((r) => r.fraud_rate), color: COLORS[4] }],
  });
}

async function loadRisk() {
  const data = await getJson(`/api/risk?${rangeQuery()}`);
  pageData.risk = data;
  const t = data.totals;
  setCards("risk-cards", [
    { icon: "alert", label: "Tỉ lệ giao dịch lỗi", value: percent(t.error_rate, 2), note: `${count(t.error_cnt)} / ${count(t.txn_cnt)} giao dịch`, help: HELP.errorRate },
    { icon: "shield", label: "Tỉ lệ gian lận", value: percent(t.fraud_rate, 3), note: `${count(t.fraud_cnt)} giao dịch gian lận`, help: HELP.fraudRate },
    { icon: "card", label: "Thẻ không có chip", value: count(t.no_chip_cnt), note: `${percent(t.no_chip_cnt / t.card_cnt)} số thẻ · ngày dữ liệu cuối`, help: HELP.noChip },
    { icon: "zap", label: "Thẻ hết hạn vẫn giao dịch", value: count(t.expired_active_cnt), help: HELP.expiredActive },
    { icon: "key", label: "Thẻ chưa đổi PIN ≥ 10 năm", value: count(t.old_pin_cnt), note: `${percent(t.old_pin_cnt / t.card_cnt)} số thẻ`, help: HELP.oldPin },
  ]);

  const e = data.errors;
  draw("chart-pareto", {
    legend: {},
    grid: { left: 72, right: 56, top: 40, bottom: 104 },
    xAxis: { type: "category", data: e.error_types, axisLabel: { interval: 0, rotate: 25 }, name: "Loại lỗi", nameGap: 84 },
    yAxis: [
      { type: "value", axisLabel: { formatter: (v) => compact.format(v) }, name: "Số lỗi", nameGap: 48 },
      { type: "value", max: 1, splitLine: { show: false }, axisLabel: { formatter: (v) => percent(v, 0) }, name: "% cộng dồn", nameGap: 42 },
    ],
    tooltip: { formatter: (ps) => `<b>${ps[0].name}</b><br>` + ps.map((p) => `${p.marker}${p.seriesName}: ${p.seriesIndex === 0 ? count(p.value) : percent(p.value)}`).join("<br>") },
    series: [
      { name: "Số lỗi", type: "bar", barWidth: "50%", itemStyle: { borderRadius: [6, 6, 0, 0] }, data: e.error_cnt },
      { name: "% cộng dồn", type: "line", yAxisIndex: 1, symbolSize: 7, data: e.cumulative_share, color: COLORS[4],
        markLine: { symbol: "none", data: [{ yAxis: 0.8 }], lineStyle: { type: "dashed", color: cssVar("--muted") }, label: { formatter: "80%", position: "insideEndTop" } } },
    ],
  });

  draw("chart-error-channel", {
    legend: {},
    grid: { left: 156, right: 24, top: 40, bottom: 52 },
    tooltip: { valueFormatter: count },
    xAxis: { type: "value", axisLabel: { formatter: (v) => compact.format(v) }, name: "Số lỗi" },
    yAxis: { type: "category", data: e.error_types, inverse: true, name: "Loại lỗi", nameGap: 140 },
    series: e.by_channel.map((s) => ({ name: s.channel, type: "bar", stack: "errors", barWidth: "55%", data: s.error_cnt, color: CHANNEL_COLORS[s.channel] })),
  });

  draw("chart-channel-risk", {
    legend: {},
    grid: { left: 72, right: 72, top: 40, bottom: 52 },
    xAxis: { type: "category", data: data.channels.map((c) => c.channel), name: "Phương thức giao dịch" },
    yAxis: [
      { type: "value", axisLabel: { formatter: (v) => percent(v, 1) }, name: "Tỉ lệ lỗi", nameGap: 48 },
      { type: "value", splitLine: { show: false }, axisLabel: { formatter: (v) => percent(v, 2) }, name: "Tỉ lệ gian lận", nameGap: 54 },
    ],
    tooltip: { formatter: (ps) => `<b>${ps[0].name}</b><br>` + ps.map((p) => `${p.marker}${p.seriesName}: ${percent(p.value, 3)}`).join("<br>") },
    series: [
      { name: "Tỉ lệ lỗi", type: "bar", barWidth: "28%", itemStyle: { borderRadius: [6, 6, 0, 0] }, data: data.channels.map((c) => c.error_rate), color: COLORS[3] },
      { name: "Tỉ lệ gian lận (trục phải)", type: "bar", yAxisIndex: 1, barWidth: "28%", itemStyle: { borderRadius: [6, 6, 0, 0] }, data: data.channels.map((c) => c.fraud_rate), color: COLORS[4] },
    ],
  });

  const m = data.monthly;
  const months = m.month || [];
  const start = Math.max(0, months.length - 120);
  draw("chart-risk-trend", {
    legend: {},
    grid: { left: 72, right: 72, top: 40, bottom: 52 },
    xAxis: { type: "category", data: months.slice(start).map((d) => d.slice(0, 7)), boundaryGap: false, name: "Tháng" },
    yAxis: [
      { type: "value", axisLabel: { formatter: (v) => percent(v, 1) }, name: "Tỉ lệ lỗi", nameGap: 48 },
      { type: "value", splitLine: { show: false }, axisLabel: { formatter: (v) => percent(v, 2) }, name: "Tỉ lệ gian lận", nameGap: 54 },
    ],
    tooltip: { valueFormatter: (v) => percent(v, 3) },
    series: [
      { name: "Tỉ lệ lỗi", type: "line", showSymbol: false, smooth: true, data: (m.error_rate || []).slice(start), color: COLORS[3], areaStyle: { color: gradient(COLORS[3]) } },
      { name: "Tỉ lệ gian lận (trục phải)", type: "line", yAxisIndex: 1, showSymbol: false, smooth: true, data: (m.fraud_rate || []).slice(start), color: COLORS[4] },
    ],
  });

  const maxRate = Math.max(...data.heatmap.map((cell) => cell[2] || 0));
  draw("chart-fraud-heat", {
    tooltip: { trigger: "item", formatter: (p) => `${DAY_NAMES[p.value[1]]}, ${p.value[0]}h: ${percent(p.value[2], 3)}` },
    grid: { left: 92, right: 16, top: 8, bottom: 88 },
    xAxis: { type: "category", data: Array.from({ length: 24 }, (_, i) => i + "h"), splitArea: { show: false }, name: "Giờ trong ngày" },
    yAxis: { type: "category", data: DAY_NAMES, inverse: true, name: "Thứ trong tuần", nameGap: 72 },
    visualMap: { min: 0, max: maxRate, orient: "horizontal", left: "center", bottom: 0, itemHeight: 160, itemWidth: 10,
      inRange: { color: ["#fff1f2", "#fda4af", "#e11d48"] }, textStyle: { color: cssVar("--muted") }, formatter: (v) => percent(v, 2) },
    series: [{ type: "heatmap", data: data.heatmap, itemStyle: { borderColor: cssVar("--panel"), borderWidth: 1 } }],
  });

  drawFraudMcc();
  drawFraudState();
}

// ---------- Báo cáo ----------

function renderStream(report) {
  const status = document.getElementById("stream-status");
  const st = report.status;
  if (!st.batch_cnt) {
    status.className = "report-status idle";
    status.innerHTML = `${icon("info")} Chưa có sự kiện nào từ Kafka: bật DAG cc_stream rồi gửi sự kiện bằng python -m src.stream.produce.`;
  } else if (st.failed_cnt) {
    status.className = "report-status bad";
    status.innerHTML = `${icon("x")} Có ${count(st.failed_cnt)} lô nạp lỗi, xem bảng các lô bên dưới; lô lỗi không commit offset nên lượt sau đọc lại.`;
  } else {
    status.className = "report-status ok";
    status.innerHTML = `${icon("check")} Mọi lô nạp đều thành công: ${count(st.batch_cnt)} lô, ${count(st.written_cnt)} sự kiện đã vào lakehouse.`;
  }
  setCards("stream-cards", [
    { icon: "zap", label: "Sự kiện mới nhất", value: timeText(st.last_event_ts), help: HELP.streamLastEvent },
    { icon: "database", label: "Gold cập nhật lúc", value: timeText(st.gold_updated_at), help: HELP.streamGold },
    { icon: "trend", label: "Độ trễ sự kiện → gold", value: durationText(st.latency_seconds), help: HELP.streamLatency },
    { icon: "file", label: "Sự kiện đã nạp", value: count(st.written_cnt || 0), help: HELP.streamWritten },
    { icon: "calendar", label: "Message còn chờ", value: count(st.lag_cnt || 0), help: HELP.streamLag },
    { icon: "alert", label: "Message lỗi (dead letter)", value: count(st.rejected_cnt || 0), help: HELP.streamRejected },
  ]);
  fillTable("stream-daily", ["Ngày (giờ VN)", ["User mới", HELP.streamHeld], "User sửa", "Thẻ mới", "Thẻ sửa", "Giao dịch mới", ["Message lỗi", HELP.streamRejected]],
    report.daily.map((d) => [dateText(d.day), count(d.users_inserts || 0), count(d.users_updates || 0), count(d.cards_inserts || 0),
      count(d.cards_updates || 0), count(d.transactions_inserts || 0), count(d.rejected)]), [1, 2, 3, 4, 5, 6]);
  fillTable("stream-batches", ["Kết thúc (giờ VN)", "Mã lần chạy", "Nguồn", "Partition", ["Offset", HELP.streamOffset], "Đọc", ["Thêm", HELP.streamHeld], "Sửa",
    ["Lỗi", HELP.streamRejected], ["Còn chờ", HELP.streamLag], "Trạng thái"],
    report.batches.map((b) => [b.ended_at, b.batch_id, SOURCE_NAMES[b.source] || b.source, b.partition, `${b.offset_from}–${b.offset_to}`, count(b.events_read),
      count(b.inserts_written), count(b.updates_written), count(b.events_rejected), count(b.lag_after),
      b.status === "success" ? badge("pass") : `<span class="badge fail"${helpAttr(b.error_msg)}>Lỗi</span>`]), [3, 5, 6, 7, 8, 9]);
}

async function loadReports() {
  const [recon, credit, stream] = await Promise.all([
    getJson("/api/reports/reconciliation"), getJson("/api/reports/credit-risk"), getJson("/api/reports/stream"),
  ]);
  renderStream(stream);
  const status = document.getElementById("recon-status");
  status.className = "report-status " + (recon.all_passed ? "ok" : "bad");
  status.innerHTML = recon.all_passed
    ? `${icon("check")} Mọi rule đối soát đều đạt: không mất và không trùng bản ghi qua các tầng (dữ liệu đến ${dateText(recon.as_of_date)}).`
    : `${icon("x")} Có rule đối soát chưa đạt, xem bảng rule bên dưới.`;
  const rt = recon.totals;
  setCards("recon-cards", [
    { icon: "cart", label: "Giao dịch ở gold", value: count(rt.txn_cnt), help: HELP.reconTxn },
    { icon: "dollar", label: "Tổng tiền ròng ở gold", value: moneyExact(rt.net_amount), help: HELP.reconNet },
    { icon: "shield", label: "Giao dịch gian lận", value: count(rt.fraud_cnt), help: HELP.reconFraud },
    { icon: "users", label: "Khách hàng ở gold", value: count(rt.customer_cnt), help: HELP.reconCustomers },
    { icon: "card", label: "Thẻ ở gold", value: count(rt.card_cnt), help: HELP.reconCards },
  ]);
  fillTable("recon-steps", ["Bước", "Mã lần chạy", "Dòng đọc", "Dòng ghi", ["Chênh lệch", HELP.difference], ["Tổng kiểm soát", HELP.controlTotal], "Kết thúc (giờ VN)"],
    recon.steps.map((r) => [`<b>${r.source_id}</b>`, r.batch_id, count(r.rows_read), count(r.rows_written), isMissing(r.difference) ? "–" : count(r.difference),
      moneyExact(r.control_total), r.ended_at]), [2, 3, 4, 5]);
  fillTable("recon-rules", ["Tầng", "Rule", "Điều kiện", "Kết quả", "Quan sát"],
    recon.rules.map((r) => [r.object, `<b>${r.rule_id}</b>`, r.expected, badge(r.status, "error"), r.observed]));
  const yearly = recon.yearly.map((r) => [r.year, count(r.txn_cnt), moneyExact(r.net_amount), count(r.fraud_cnt)]);
  const totalRow = ["Tổng", count(rt.txn_cnt), moneyExact(rt.net_amount), count(rt.fraud_cnt)];
  totalRow.rowClass = "total";
  yearly.push(totalRow);
  fillTable("recon-yearly", ["Năm", "Số giao dịch", "Giá trị ròng", "Số gian lận"], yearly, [1, 2, 3]);

  const ct = credit.totals;
  document.getElementById("credit-thresholds").textContent =
    `Dữ liệu đến ${dateText(credit.as_of_date)}. Cần theo dõi khi nợ / thu nhập năm > ${credit.thresholds.debt_to_income} hoặc chi tiêu TB tháng (12 tháng cuối) > ${percent(credit.thresholds.utilization, 0)} tổng hạn mức.`;
  setCards("credit-cards", [
    { icon: "users", label: "Khách cần theo dõi", value: count(ct.flagged_cnt), note: `${percent(ct.flagged_share)} tổng số khách`, help: HELP.flagged },
    { icon: "alert", label: "Nợ / thu nhập cao", value: count(ct.high_dti_cnt), help: HELP.highDti },
    { icon: "trend", label: "Dùng hạn mức cao", value: count(ct.high_utilization_cnt), help: HELP.highUtil },
    { icon: "zap", label: "Vượt cả hai ngưỡng", value: count(ct.both_cnt), help: HELP.both },
    { icon: "dollar", label: "Hạn mức của nhóm cần theo dõi", value: money(ct.flagged_credit_limit), help: HELP.flaggedLimit },
  ]);
  fillTable("credit-groups", ["Nhóm thu nhập", ["Nhóm FICO", "FICO: điểm tín dụng 300–850, càng cao càng uy tín."], "Số khách", ["Nợ/thu nhập cao", HELP.highDti],
    ["Dùng hạn mức cao", HELP.highUtil], ["Cả hai", HELP.both], "Tỉ lệ cần theo dõi", ["Nợ/thu nhập trung vị", HELP.dti], ["Hạn mức cần theo dõi", HELP.flaggedLimit]],
    credit.groups.map((g) => [g.income_band, g.fico_band, count(g.customer_cnt), count(g.high_dti_cnt), count(g.high_utilization_cnt), count(g.both_cnt),
      percent(g.flagged_share), ratioText(g.median_dti), money(g.flagged_credit_limit)]), [2, 3, 4, 5, 6, 7, 8]);
  document.getElementById("credit-list-title").textContent = `Khách cần theo dõi (${credit.top_customers.length} khách đầu; file Excel có đủ ${count(ct.flagged_cnt)} khách)`;
  fillTable("credit-customers", ["user_id", "Nhóm tuổi", "Thu nhập", "FICO", "Bang", "Số thẻ", "Tổng hạn mức", ["Nợ/thu nhập", HELP.dti], "Chi tiêu TB tháng",
    ["Dùng hạn mức", "Chi tiêu TB tháng (12 tháng cuối) ÷ tổng hạn mức của khách."], "Lý do"],
    credit.top_customers.map((r) => [r.user_id, r.age_band, r.income_band, r.fico_band, r.state, r.num_cards, money(r.total_credit_limit),
      ratioText(r.debt_to_income), money(r.monthly_spend), percent(r.utilization),
      [r.high_dti ? '<span class="badge fail">Nợ cao</span>' : "", r.high_utilization ? '<span class="badge warn">Hạn mức</span>' : ""].join(" ")]), [5, 6, 7, 8, 9]);
}

function printReport(id) {
  document.querySelectorAll(".report").forEach((el) => el.classList.toggle("printing", el.id === id));
  document.body.dataset.printing = "1";
  window.print();
  delete document.body.dataset.printing;
}

// ---------- Điều hướng ----------

const LOADERS = { overview: loadOverview, customers: loadCustomers, cards: loadCards, risk: loadRisk, reports: loadReports };

async function openPage() {
  const state = readHash();
  const name = state.page;
  const page = PAGES[name];
  applyRange(state.from, state.to);
  document.querySelectorAll(".page").forEach((el) => el.classList.toggle("active", el.id === name));
  document.querySelectorAll("#nav button").forEach((el) => el.classList.toggle("active", el.dataset.page === name));
  document.getElementById("page-title").textContent = page.title;
  document.getElementById("date-control").hidden = !page.dates;
  document.getElementById("period-control").hidden = !page.period;
  document.getElementById("snapshot-pill").hidden = Boolean(page.dates);
  // trang dùng khoảng ngày thì tải lại khi khoảng ngày đổi
  const key = page.dates ? rangeQuery() : "fixed";
  if (loadedPages[name] !== key) {
    try {
      await LOADERS[name]();
      loadedPages[name] = key;
    } catch (error) {
      showError(error);
    }
  }
  resizeCharts();
}

// ---------- Tự tải lại khi gold đổi (B3) ----------

let loadedVersion = null;
let loadedUpdatedAt = null;
let refreshSeconds = DEFAULT_REFRESH_SECONDS;
let pollTimer = null;
let freshTimer = null;
let checking = false;

function setLive(text, state = "") {
  const pill = document.getElementById("live-pill");
  pill.classList.remove("updating", "fresh");
  if (state) {
    pill.classList.add(state);
  }
  document.getElementById("live-text").textContent = text;
}

function showLoadedTime() {
  const time = timeText(loadedUpdatedAt);
  setLive(refreshSeconds ? `Gold cập nhật ${time}` : `Đang xem gold lúc ${time}`);
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function fetchVersion() {
  try {
    const response = await fetch("/api/version", { cache: "no-store" });
    return response.ok ? await response.json() : null;
  } catch {
    return null;
  }
}

// tải lại khoảng ngày và trang đang xem (trang khác tải lại khi mở); lỗi được ném ra để lần hỏi sau thử lại
async function refreshData() {
  setBounds(await getJson("/api/dates"));
  for (const name of Object.keys(loadedPages)) {
    delete loadedPages[name];
  }
  const state = readHash();
  applyRange(state.from, state.to);
  await LOADERS[state.page]();
  loadedPages[state.page] = PAGES[state.page].dates ? rangeQuery() : "fixed";
  resizeCharts();
}

// /api/version đổi khi publish_ops ghi xong cả lượt (silver, gold, ops): tải lại trang đang xem một lần
async function checkVersion() {
  if (checking || document.hidden) {
    return;
  }
  checking = true;
  try {
    const info = await fetchVersion();
    if (!info) {
      return;
    }
    if (loadedVersion === null || info.version === loadedVersion) {
      loadedVersion = info.version;
      loadedUpdatedAt = info.updated_at;
      if (info.updating) {
        setLive("Gold đang được dựng lại…", "updating");
      } else if (!document.getElementById("live-pill").classList.contains("fresh")) {
        showLoadedTime();
      }
      return;
    }
    setLive("Đang tải dữ liệu mới…", "updating");
    for (;;) {
      try {
        await refreshData();
        break;
      } catch (error) {
        if (error.status !== 503) {
          showError(error);
          return;
        }
        // lượt sau đã bắt đầu ghi warehouse (503): chờ một nhịp rồi thử lại
        await sleep(RETRY_MS);
        if (!refreshSeconds) {
          showLoadedTime();
          return;
        }
      }
    }
    loadedVersion = info.version;
    loadedUpdatedAt = info.updated_at;
    setLive(`Dữ liệu mới lúc ${timeText(loadedUpdatedAt)}`, "fresh");
    clearTimeout(freshTimer);
    freshTimer = setTimeout(showLoadedTime, FRESH_HIGHLIGHT_MS);
  } finally {
    checking = false;
  }
}

function startPolling() {
  clearInterval(pollTimer);
  pollTimer = refreshSeconds ? setInterval(checkVersion, refreshSeconds * 1000) : null;
}

// chu kỳ hỏi /api/version do người dùng chọn, lưu trong trình duyệt; 0 = tắt
function setupRefreshControl() {
  const select = document.getElementById("refresh-interval");
  const allowed = [...select.options].map((option) => Number(option.value));
  const saved = Number(localStorage.getItem(REFRESH_STORAGE_KEY) ?? DEFAULT_REFRESH_SECONDS);
  refreshSeconds = allowed.includes(saved) ? saved : DEFAULT_REFRESH_SECONDS;
  select.value = String(refreshSeconds);
  select.addEventListener("change", () => {
    refreshSeconds = Number(select.value);
    localStorage.setItem(REFRESH_STORAGE_KEY, String(refreshSeconds));
    startPolling();
    if (refreshSeconds) {
      checkVersion();
    } else if (loadedUpdatedAt) {
      showLoadedTime();
    }
  });
  // tab bị ẩn thì không hỏi; mở lại tab thì hỏi ngay
  document.addEventListener("visibilitychange", () => {
    if (!document.hidden && refreshSeconds) {
      checkVersion();
    }
  });
}

function navigate(page) {
  const full = isFullRange();
  location.hash = "/" + page + (full ? "" : `?from=${range.start}&to=${range.end}`);
}

document.querySelectorAll("[data-icon]").forEach((el) => el.insertAdjacentHTML("afterbegin", icon(el.dataset.icon)));
markHelpTitles();
document.querySelectorAll("#nav button").forEach((button) => button.addEventListener("click", () => navigate(button.dataset.page)));
document.querySelectorAll("[data-print]").forEach((button) => button.addEventListener("click", () => printReport(button.dataset.print)));
document.getElementById("period").addEventListener("change", () => loadKpi().catch(showError));
document.getElementById("trend-range").addEventListener("change", drawTrend);
document.getElementById("top-mcc-select").addEventListener("change", drawTopMcc);
document.getElementById("top-states-select").addEventListener("change", drawStates);
document.getElementById("top-fraud-mcc-select").addEventListener("change", drawFraudMcc);
document.getElementById("top-fraud-state-select").addEventListener("change", drawFraudState);
window.addEventListener("resize", resizeCharts);
window.addEventListener("hashchange", openPage);

getJson("/api/dates")
  .then((bounds) => {
    setupDateControl(bounds);
    return openPage();
  })
  .then(() => {
    setupRefreshControl();
    checkVersion();
    startPolling();
  })
  .catch(showError);
