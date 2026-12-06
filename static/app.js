(() => {
  const state = {
    selectedStation: "독산",
    direction: "ALL",
    pollSeconds: 30,
    timerId: null,
    isPolling: false,
    stationReqId: 0,
    mapData: null,
  };

  // Coordinates along the stylized Line 1 curve in viewBox 1060x350
  // Center: 독산, 2 north (가산디지털단지, 구로), 2 south (금천구청, 석수)
  const STATION_COORDS = {
    구로: { x: 920, y: 162 },
    가산디지털단지: { x: 725, y: 191 },
    독산: { x: 530, y: 214 },
    금천구청: { x: 335, y: 234 },
    석수: { x: 140, y: 254 },
  };

  const MOOD_EMOJI = {
    NORMAL: "😌 평온",
    SLIGHT_DELAY: "🤨 슬슬 초조",
    DELAYED: "😤 열받는 중",
    SEVERE_DELAY: "🤬 뚜껑 열림",
    UNKNOWN: "😶‍🌫️ 확인 불가",
  };

  const REASON_LABEL = {
    NO_TIMETABLE_MATCH: "시간표 미매칭",
    STALE_DATA: "오래된 도착 정보",
    INVALID_BARVL_DT: "도착시간 정보 무효",
    INVALID_RECPTN_DT: "수신시각 형식 오류",
  };

  const COLOR_HEX = {
    green: "#16a34a",
    yellow: "#eab308",
    orange: "#f97316",
    red: "#dc2626",
    gray: "#64748b",
  };

  const FACE_FILL = {
    NORMAL: "#fde68a",
    SLIGHT_DELAY: "#fcd34d",
    DELAYED: "#fdba74",
    SEVERE_DELAY: "#f87171",
    UNKNOWN: "#cbd5e1",
  };

  const $ = (sel) => document.querySelector(sel);

  function escapeHtml(str) {
    return String(str ?? "")
      .replaceAll("&", "&amp;")
      .replaceAll("<", "&lt;")
      .replaceAll(">", "&gt;")
      .replaceAll('"', "&quot;");
  }

  function formatTime(iso) {
    if (!iso) return "-";
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return iso;
    return d.toLocaleTimeString("ko-KR", { hour12: false });
  }

  function buildComicCharacterSvg(node) {
    const status = node.worst_status || "UNKNOWN";
    const face = FACE_FILL[status] || FACE_FILL.UNKNOWN;

    let extras = "";
    let eyesAndMouth = "";

    if (status === "NORMAL") {
      eyesAndMouth = `
        <path d="M -9 -2 Q -6 -6 -3 -2" fill="none" stroke="#1e293b" stroke-width="2.2" stroke-linecap="round"/>
        <path d="M 3 -2 Q 6 -6 9 -2" fill="none" stroke="#1e293b" stroke-width="2.2" stroke-linecap="round"/>
        <path d="M -6 6 Q 0 11 6 6" fill="none" stroke="#1e293b" stroke-width="2.2" stroke-linecap="round"/>
      `;
      extras = `
        <circle cx="22" cy="8" r="7" fill="#dcfce7" stroke="#1e293b" stroke-width="1.8"/>
        <text x="22" y="12" text-anchor="middle" font-size="10">☕</text>
      `;
    } else if (status === "SLIGHT_DELAY") {
      eyesAndMouth = `
        <line x1="-10" y1="-6" x2="-3" y2="-5" stroke="#1e293b" stroke-width="2" stroke-linecap="round"/>
        <line x1="3" y1="-5" x2="10" y2="-7" stroke="#1e293b" stroke-width="2" stroke-linecap="round"/>
        <circle cx="-6" cy="-1" r="2.2" fill="#1e293b"/>
        <circle cx="6" cy="-1" r="2.2" fill="#1e293b"/>
        <path d="M -5 8 Q 0 6 5 8" fill="none" stroke="#1e293b" stroke-width="2.2" stroke-linecap="round"/>
      `;
      extras = `
        <path d="M 15 -14 C 18 -9 19 -6 15 -4 C 11 -6 12 -9 15 -14 Z" fill="#38bdf8" stroke="#1e293b" stroke-width="1.5"/>
      `;
    } else if (status === "DELAYED") {
      eyesAndMouth = `
        <line x1="-11" y1="-7" x2="-2" y2="-3" stroke="#1e293b" stroke-width="2.5" stroke-linecap="round"/>
        <line x1="11" y1="-7" x2="2" y2="-3" stroke="#1e293b" stroke-width="2.5" stroke-linecap="round"/>
        <circle cx="-6" cy="0" r="2.3" fill="#1e293b"/>
        <circle cx="6" cy="0" r="2.3" fill="#1e293b"/>
        <circle cx="-11" cy="5" r="3.5" fill="#f97316" opacity="0.55"/>
        <circle cx="11" cy="5" r="3.5" fill="#f97316" opacity="0.55"/>
        <path d="M -6 10 Q 0 5 6 10" fill="none" stroke="#1e293b" stroke-width="2.3" stroke-linecap="round"/>
      `;
      extras = `
        <g transform="translate(15, -16)">
          <path d="M -4 -1 L -1 -1 L -1 -4 M 4 -1 L 1 -1 L 1 -4 M -4 1 L -1 1 L -1 4 M 4 1 L 1 1 L 1 4"
                fill="none" stroke="#dc2626" stroke-width="2" stroke-linecap="round"/>
        </g>
      `;
    } else if (status === "SEVERE_DELAY") {
      eyesAndMouth = `
        <line x1="-12" y1="-9" x2="-2" y2="-3" stroke="#1e293b" stroke-width="2.8" stroke-linecap="round"/>
        <line x1="12" y1="-9" x2="2" y2="-3" stroke="#1e293b" stroke-width="2.8" stroke-linecap="round"/>
        <circle cx="-6" cy="0" r="2.6" fill="#fff"/>
        <circle cx="-6" cy="0" r="1.4" fill="#1e293b"/>
        <circle cx="6" cy="0" r="2.6" fill="#fff"/>
        <circle cx="6" cy="0" r="1.4" fill="#1e293b"/>
        <rect x="-7" y="6" width="14" height="7" rx="2.5" fill="#7f1d1d" stroke="#1e293b" stroke-width="1.8"/>
        <line x1="-4" y1="9.5" x2="4" y2="9.5" stroke="#fff" stroke-width="1.6"/>
      `;
      extras = `
        <g class="steam-puff">
          <circle cx="-14" cy="-24" r="6" fill="#fecaca" stroke="#dc2626" stroke-width="1.6"/>
          <circle cx="-21" cy="-31" r="4.5" fill="#fee2e2" stroke="#dc2626" stroke-width="1.4"/>
        </g>
        <g class="steam-puff delay-2">
          <circle cx="14" cy="-24" r="6" fill="#fecaca" stroke="#dc2626" stroke-width="1.6"/>
          <circle cx="21" cy="-31" r="4.5" fill="#fee2e2" stroke="#dc2626" stroke-width="1.4"/>
        </g>
        <path d="M 0 -20 C -5 -28 2 -32 0 -38 C 6 -32 8 -26 0 -20 Z" fill="#ef4444" stroke="#991b1b" stroke-width="1.5"/>
      `;
    } else {
      eyesAndMouth = `
        <circle cx="-6" cy="-1" r="2" fill="#334155"/>
        <circle cx="6" cy="-1" r="2" fill="#334155"/>
        <line x1="-4" y1="8" x2="4" y2="8" stroke="#334155" stroke-width="2.2" stroke-linecap="round"/>
      `;
      extras = `
        <circle cx="17" cy="-16" r="8" fill="#e2e8f0" stroke="#1e293b" stroke-width="1.6"/>
        <text x="17" y="-12" text-anchor="middle" font-size="11" font-weight="900" fill="#1e293b">?</text>
      `;
    }

    return `
      <g transform="translate(0, -54)">
        <g class="char-${status}">
          ${extras}
          <!-- Shoulders -->
          <path d="M -16 26 C -15 16, 15 16, 16 26 Z" fill="#334155" stroke="#1e293b" stroke-width="2"/>
          <!-- Head -->
          <circle cx="0" cy="0" r="19" fill="${face}" stroke="#1e293b" stroke-width="2.4"/>
          <!-- Comic Hair -->
          <path d="M -18 -4 C -17 -20, 17 -20, 18 -4 C 12 -11, -12 -11, -18 -4 Z" fill="#1e293b"/>
          ${eyesAndMouth}
        </g>
      </g>
    `;
  }

  function renderComicMap(mapResp) {
    state.mapData = mapResp;
    const layer = $("#map-stations-layer");
    if (!layer) return;

    const nodesHtml = (mapResp.stations || []).map((node) => {
      const pos = STATION_COORDS[node.statn_nm] || { x: 480, y: 200 };
      const isSelected = node.statn_nm === state.selectedStation;
      const badgeColor = COLOR_HEX[node.worst_status_color] || COLOR_HEX.gray;
      // The face follows the median train; the max stays in the tooltip and the station detail
      const delayText =
        node.median_delay_min !== null && node.median_delay_min !== undefined
          ? `중앙값 ${node.median_delay_min}분`
          : "확인 불가";
      const maxText =
        node.max_delay_min !== null && node.max_delay_min !== undefined ? ` (최대 ${node.max_delay_min}분)` : "";
      const starPrefix = node.is_primary ? "★ " : "";
      const bubbleW = Math.max(128, node.speech_bubble.length * 10.5 + 20);

      return `
        <g
          class="station-node ${isSelected ? "selected" : ""}"
          data-station="${escapeHtml(node.statn_nm)}"
          transform="translate(${pos.x}, ${pos.y})"
          tabindex="0"
          role="button"
          aria-label="${escapeHtml(node.statn_nm)}역 ${escapeHtml(node.worst_status_label)} ${delayText}${maxText}"
        >
          <title>${escapeHtml(node.statn_nm)}역 연착 중앙값 ${delayText.replace("중앙값 ", "")}${maxText}</title>

          <!-- Speech Bubble -->
          <g transform="translate(0, -108)" filter="url(#comic-shadow)">
            <rect
              x="${-bubbleW / 2}"
              y="-18"
              width="${bubbleW}"
              height="28"
              rx="12"
              fill="#ffffff"
              stroke="#1e293b"
              stroke-width="2"
            />
            <polygon points="-6,10 6,10 0,18" fill="#ffffff" stroke="#1e293b" stroke-width="2"/>
            <line x1="-5" y1="10" x2="5" y2="10" stroke="#ffffff" stroke-width="3"/>
            <text x="0" y="0" text-anchor="middle" class="speech-text">${escapeHtml(node.speech_bubble)}</text>
          </g>

          <!-- Comic Commuter -->
          ${buildComicCharacterSvg(node)}

          <!-- Station Nameplate + Delay Pill -->
          <g transform="translate(0, 26)" filter="url(#comic-shadow)">
            <rect x="-75" y="0" width="150" height="44" rx="10" fill="#ffffff" stroke="#1e293b" stroke-width="2.2"/>
            <text x="0" y="17" text-anchor="middle" class="station-label-text">${starPrefix}${escapeHtml(node.statn_nm)}</text>
            <rect x="-68" y="23" width="136" height="17" rx="8.5" fill="${badgeColor}"/>
            <text x="0" y="35" text-anchor="middle" class="station-delay-text">${escapeHtml(node.worst_status_label)} · ${delayText}</text>
          </g>
        </g>
      `;
    });

    layer.innerHTML = nodesHtml.join("");

    // Selection halo + station dot on the track, in a layer below the trains
    const dotsLayer = $("#map-station-dots-layer");
    if (dotsLayer) {
      dotsLayer.innerHTML = (mapResp.stations || [])
        .map((node) => {
          const pos = STATION_COORDS[node.statn_nm] || { x: 480, y: 200 };
          const isSelected = node.statn_nm === state.selectedStation;
          const badgeColor = COLOR_HEX[node.worst_status_color] || COLOR_HEX.gray;
          return `
            <g class="station-node ${isSelected ? "selected" : ""}" data-station="${escapeHtml(node.statn_nm)}"
               transform="translate(${pos.x}, ${pos.y})">
              <circle class="station-halo" cx="0" cy="0" r="22" fill="${badgeColor}" opacity="0.28"/>
              <circle class="station-ring" cx="0" cy="0" r="12" fill="#ffffff" stroke="#1e293b" stroke-width="3.5"/>
              <circle cx="0" cy="0" r="6" fill="${badgeColor}"/>
            </g>
          `;
        })
        .join("");
    }

    document.querySelectorAll("#map-stations-layer .station-node, #map-station-dots-layer .station-node").forEach((el) => {
      const pick = () => {
        const st = el.getAttribute("data-station");
        if (st) selectStation(st);
      };
      el.addEventListener("click", pick);
      el.addEventListener("keydown", (e) => {
        if (e.key === "Enter" || e.key === " ") {
          e.preventDefault();
          pick();
        }
      });
    });

    renderStationTabs(mapResp.stations || []);
    renderActiveTrains(mapResp.active_trains || []);
  }

  function interpolateTrackPoint(progressIndex) {
    // 0: 석수 -> 1: 금천구청 -> 2: 독산 -> 3: 가산디지털단지 -> 4: 구로
    const pts = [
      STATION_COORDS["석수"],
      STATION_COORDS["금천구청"],
      STATION_COORDS["독산"],
      STATION_COORDS["가산디지털단지"],
      STATION_COORDS["구로"],
    ];
    const clamped = Math.max(0, Math.min(4, progressIndex));
    const lo = Math.floor(clamped);
    const hi = Math.min(4, lo + 1);
    const t = clamped - lo;
    return {
      x: pts[lo].x + (pts[hi].x - pts[lo].x) * t,
      y: pts[lo].y + (pts[hi].y - pts[lo].y) * t,
    };
  }

  // y of the drawn track (the first path in the map) at a given x; the path runs right -> left
  function trackYAt(x) {
    const path = document.querySelector("#seoul-comic-map path");
    if (!path || !path.getTotalLength) return interpolateTrackPoint(0).y;
    let lo = 0;
    let hi = path.getTotalLength();
    for (let i = 0; i < 30; i++) {
      const mid = (lo + hi) / 2;
      if (path.getPointAtLength(mid).x > x) lo = mid;
      else hi = mid;
    }
    return path.getPointAtLength(lo).y;
  }

  function renderActiveTrains(trains) {
    const layer = $("#map-trains-layer");
    if (!layer) return;

    // 46x16 markers (direction + train number) in the gap between the passenger (shoulders end
    // 28 px above the track) and the nameplate (starts 26 px below): 상행 above the track, 하행
    // below, following the drawn track curve. Trains close together stay in one row: the one
    // farther from its next station slides back (against its travel direction) just enough
    // to clear the one ahead, so neither drops onto the nameplate.
    const GAP = 48;
    const placed = [];
    const ordered = [...trains].sort((a, b) => (a.barvl_dt ?? 0) - (b.barvl_dt ?? 0));
    layer.innerHTML = ordered
      .map((tr) => {
        const isUp = tr.updn_line === "상행";
        const back = isUp ? -1 : 1; // 상행 runs left -> right, 하행 right -> left
        let x = interpolateTrackPoint(tr.progress_index).x;
        for (let i = 0; i < trains.length; i++) {
          const hit = placed.find((p) => p.isUp === isUp && Math.abs(p.x - x) < GAP);
          if (!hit) break;
          x = hit.x + back * GAP;
        }
        placed.push({ isUp, x });
        const pt = { x, y: trackYAt(x) };
        const yOffset = (isUp ? -1 : 1) * 21;
        const fill = COLOR_HEX[tr.status_color] || "#0052a4";
        const arrow = isUp ? "▶" : "◀";
        const delayTxt =
          tr.expected_delay_min !== null && tr.expected_delay_min !== undefined
            ? `${tr.expected_delay_min}분`
            : "";
        const tooltip = `#${tr.btrain_no} ${tr.bstatn_nm}행 (${tr.updn_line}) · ${tr.next_station}역 ${Math.round(tr.barvl_dt / 60)}분 전 · 예상연착 ${delayTxt}`;

        return `
          <g class="train-marker" transform="translate(${pt.x.toFixed(1)}, ${(pt.y + yOffset).toFixed(1)})">
            <title>${escapeHtml(tooltip)}</title>
            <rect x="-23" y="-8" width="46" height="16" rx="5" fill="${fill}" stroke="#1e293b" stroke-width="1.8"/>
            <text x="0" y="3.5" text-anchor="middle" class="train-label">${arrow}${escapeHtml(tr.btrain_no)}</text>
          </g>
        `;
      })
      .join("");
  }

  function renderStationTabs(stations) {
    const container = $("#station-tabs");
    if (!container) return;
    container.innerHTML = stations
      .map((s) => {
        const active = s.statn_nm === state.selectedStation ? "active" : "";
        const star = s.is_primary ? "★ " : "";
        return `<button type="button" class="seg-btn ${active}" data-station="${escapeHtml(s.statn_nm)}">${star}${escapeHtml(s.statn_nm)}</button>`;
      })
      .join("");

    container.querySelectorAll(".seg-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        const st = btn.getAttribute("data-station");
        if (st) selectStation(st);
      });
    });
  }

  function renderRealtime(rt) {
    $("#selected-station-title").textContent = rt.station;
    $("#updated-at").textContent = `갱신: ${formatTime(rt.updated_at)}`;

    const modeEl = $("#mode-badge");
    // Spark writes "live (spark-socket)"; FastAPI writes "live"
    const isLive = (rt.data_source || "").toLowerCase().startsWith("live");
    modeEl.textContent = isLive ? "MODE: LIVE API" : "MODE: MOCK";
    modeEl.classList.toggle("live", isLive);

    $("#kpi-total").textContent = `${rt.summary.total_trains}대`;
    $("#kpi-unknown-sub").textContent = `유효 ${rt.summary.valid_trains}대 / 확인불가 ${rt.summary.unknown_trains}대`;
    $("#kpi-avg").textContent =
      rt.summary.avg_delay_min !== null ? `${rt.summary.avg_delay_min}분` : "확인 불가";
    $("#kpi-max").textContent =
      rt.summary.max_delay_min !== null ? `${rt.summary.max_delay_min}분` : "확인 불가";

    const mapNode = (state.mapData?.stations || []).find((s) => s.statn_nm === rt.station);
    const moodCard = $("#kpi-mood-card");
    moodCard.className = `kpi-card kpi-mood tone-${mapNode?.worst_status_color || "gray"}`;
    $("#kpi-mood-label").textContent = MOOD_EMOJI[mapNode?.worst_status || "UNKNOWN"];
    $("#kpi-mood-bubble").textContent = mapNode?.speech_bubble || "-";

    const tbody = $("#realtime-tbody");
    if (!rt.items || rt.items.length === 0) {
      tbody.innerHTML = `<tr><td colspan="8" class="empty-cell">표시할 열차 정보가 없습니다.</td></tr>`;
      return;
    }

    tbody.innerHTML = rt.items
      .map((item) => {
        const badgeText =
          item.status === "UNKNOWN"
            ? "확인 불가"
            : `${item.expected_delay_min}분 (${item.status_label})`;
        const reasonText = item.unknown_reason
          ? `<span class="reason-hint">${escapeHtml(REASON_LABEL[item.unknown_reason] || item.unknown_reason)}</span>`
          : "";
        return `
          <tr>
            <td data-label="방향"><strong>${escapeHtml(item.updn_line)}</strong></td>
            <td data-label="열차번호">#${escapeHtml(item.btrain_no)}</td>
            <td data-label="행선지">${escapeHtml(item.bstatn_nm)}행</td>
            <td data-label="현재 상태">${escapeHtml(item.arvl_msg || "-")}</td>
            <td data-label="정규 도착">${escapeHtml(item.scheduled_arrival || "-")}</td>
            <td data-label="예상 도착">${escapeHtml(item.expected_arrival || "-")}</td>
            <td data-label="예상 연착">
              <span class="status-badge ${escapeHtml(item.status_color)}">${escapeHtml(badgeText)}</span>
              ${reasonText}
            </td>
            <td data-label="승객 기분">${MOOD_EMOJI[item.status] || MOOD_EMOJI.UNKNOWN}</td>
          </tr>
        `;
      })
      .join("");
  }

  function colorForDelayMin(min) {
    if (min === null || min === undefined) return "gray";
    if (min < 1) return "green";
    if (min < 3) return "yellow";
    if (min < 5) return "orange";
    return "red";
  }

  function renderStats(stats) {
    const dayText = stats.service_date ? `운행일 ${stats.service_date} · ` : "";
    $("#batch-updated-at").textContent = `${dayText}마지막 배치: ${formatTime(stats.generated_at)}`;
    const grid = $("#stats-grid");
    grid.innerHTML = (stats.items || [])
      .map((item) => {
        const maxMin = item.max_delay_min ?? 0;
        const avgMin = item.avg_delay_min;
        const pct = Math.min(100, Math.round((maxMin / 7) * 100));
        const tone = colorForDelayMin(item.max_delay_min);
        const ratioText =
          item.delayed_ratio !== null && item.delayed_ratio !== undefined
            ? `${Math.round(item.delayed_ratio * 100)}%`
            : "-";
        return `
          <article class="stat-card">
            <div class="stat-card-head">
              <span class="stat-station">${escapeHtml(item.statn_nm)}역</span>
              <span class="status-badge ${tone}">최대 ${item.max_delay_min ?? "-"}분</span>
            </div>
            <div class="stat-metrics">
              <div>평균 연착<strong>${avgMin !== null ? `${avgMin}분` : "-"}</strong></div>
              <div>연착 비율<strong>${ratioText}</strong></div>
            </div>
            <div class="thermo-track" aria-label="${escapeHtml(item.statn_nm)}역 열받음 온도계">
              <div class="thermo-fill ${tone}" style="width: ${pct}%"></div>
            </div>
            <div class="stat-foot">
              <span>유효 열차 ${item.valid_train_count}대</span>
              <span>제외(확인불가) ${item.excluded_count}건</span>
            </div>
          </article>
        `;
      })
      .join("");
  }

  async function fetchJson(url, options = {}) {
    const signal = options.signal || (AbortSignal.timeout ? AbortSignal.timeout(10000) : undefined);
    const resp = await fetch(url, { ...options, signal });
    if (!resp.ok) {
      throw new Error(`HTTP ${resp.status} for ${url}`);
    }
    return resp.json();
  }

  async function refreshAll() {
    const reqId = ++state.stationReqId;
    const [mapRes, rtRes, statsRes] = await Promise.allSettled([
      fetchJson("/api/map"),
      fetchJson(
        `/api/realtime?station=${encodeURIComponent(state.selectedStation)}&direction=${encodeURIComponent(state.direction)}`
      ),
      fetchJson("/api/stats"),
    ]);
    if (mapRes.status === "fulfilled") {
      renderComicMap(mapRes.value);
    }
    if (rtRes.status === "fulfilled" && reqId === state.stationReqId) {
      renderRealtime(rtRes.value);
    }
    if (statsRes.status === "fulfilled") {
      renderStats(statsRes.value);
    }
  }

  async function selectStation(stationName) {
    state.selectedStation = stationName;
    const reqId = ++state.stationReqId;
    if (state.mapData) renderComicMap(state.mapData);
    const rtResp = await fetchJson(
      `/api/realtime?station=${encodeURIComponent(state.selectedStation)}&direction=${encodeURIComponent(state.direction)}`
    );
    if (reqId === state.stationReqId) {
      renderRealtime(rtResp);
    }
  }

  function resetPollTimer() {
    if (state.timerId) clearInterval(state.timerId);
    state.timerId = null;
    if (state.pollSeconds > 0) {
      state.timerId = setInterval(async () => {
        if (state.isPolling) return;
        state.isPolling = true;
        try {
          await refreshAll();
        } catch (err) {
          console.error("Auto-poll failed:", err);
        } finally {
          state.isPolling = false;
        }
      }, state.pollSeconds * 1000);
    }
  }

  function wireEvents() {
    $("#direction-tabs").addEventListener("click", async (e) => {
      const btn = e.target.closest(".seg-btn");
      if (!btn) return;
      state.direction = btn.getAttribute("data-dir") || "ALL";
      $("#direction-tabs")
        .querySelectorAll(".seg-btn")
        .forEach((b) => b.classList.toggle("active", b === btn));
      await selectStation(state.selectedStation);
    });

    $("#poll-interval").addEventListener("change", (e) => {
      state.pollSeconds = Number(e.target.value) || 0;
      resetPollTimer();
    });

    $("#btn-collect").addEventListener("click", async (e) => {
      const btn = e.currentTarget;
      btn.disabled = true;
      try {
        await fetchJson("/api/pipeline/collect", { method: "POST" });
        await refreshAll();
      } catch (err) {
        console.error("Manual collect failed:", err);
      } finally {
        btn.disabled = btn.dataset.readOnly === "true";
      }
    });

    $("#btn-batch").addEventListener("click", async (e) => {
      const btn = e.currentTarget;
      btn.disabled = true;
      try {
        await fetchJson("/api/pipeline/batch", { method: "POST" });
        const statsResp = await fetchJson("/api/stats");
        renderStats(statsResp);
      } catch (err) {
        console.error("Manual batch failed:", err);
      } finally {
        btn.disabled = btn.dataset.readOnly === "true";
      }
    });

    $("#btn-motion").addEventListener("click", (e) => {
      const paused = document.body.classList.toggle("motion-paused");
      e.currentTarget.textContent = paused ? "애니메이션 재생" : "애니메이션 일시정지";
    });
  }

  // SERVING_READ_ONLY (클러스터 모드): 수집·집계는 Spark가 담당하므로(FastAPI는 409) 수동 버튼을
  // 숨긴다. 로컬 목 모드에서는 버튼을 그대로 쓴다.
  async function applyServingMode() {
    try {
      const health = await fetchJson("/api/health");
      if (!health.serving_read_only) return;
      for (const id of ["#btn-collect", "#btn-batch"]) {
        const btn = $(id);
        btn.disabled = true;
        btn.dataset.readOnly = "true";
        btn.hidden = true;
      }
    } catch (err) {
      console.error("Health check failed:", err);
    }
  }

  wireEvents();
  applyServingMode();
  refreshAll().catch((err) => console.error("Initial load failed:", err)).finally(resetPollTimer);
})();
