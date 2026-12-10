const vehicles = new Map();   // agency_id:entity_id -> latest vehicle JSON
const positions = new Map();  // agency_id:entity_id -> current displayed [lng, lat]
const animations = new Map(); // agency_id:entity_id -> { path, cumDist, totalDist, startTime, durationMs }
const lastUpdated = new Map(); // agency_id:entity_id -> performance.now() of latest SSE update

let mapLoaded = false;
let hoveredKey = null;
let heartbeatStartMs = -Infinity;
let lastCloudBeat = -1;
let lastVeinBeat = -1;

const HEARTBEAT_DURATION_MS = 1800; // Single unhurried lub-dub swell triggered by incoming live data
const HEARTBEAT_COOLDOWN_MS = 2500; // Collapse one poll burst of hundreds of SSE events into one beat
const VEIN_LAG_MS = 120;            // Arteries faintly swell a split-second after the core beat
const VEHICLE_PING_MS = 1400;       // Soft bioluminescent decay on freshly updated vehicles

// Asymmetric double-Gaussian "lub-dub" waveform in [0, 1] for elapsedMs since a real-time data arrival
function heartbeatWave(elapsedMs) {
  if (elapsedMs < 0 || elapsedMs > HEARTBEAT_DURATION_MS) return 0;
  const u = elapsedMs / HEARTBEAT_DURATION_MS;
  const lub = Math.exp(-Math.pow((u - 0.18) / 0.08, 2));
  const dub = 0.62 * Math.exp(-Math.pow((u - 0.44) / 0.11, 2));
  const value = Math.min(1, lub + dub);
  return value < 0.004 ? 0 : Math.round(value * 200) / 200;
}

function triggerHeartbeat(now) {
  if (now - heartbeatStartMs >= HEARTBEAT_COOLDOWN_MS) {
    heartbeatStartMs = now;
  }
}

function updateHeartbeat(now) {
  const elapsed = now - heartbeatStartMs;
  const cloudBeat = heartbeatWave(elapsed);
  if (cloudBeat !== lastCloudBeat) {
    lastCloudBeat = cloudBeat;
    map.setPaintProperty("vehicles-heatmap-layer", "heatmap-intensity", [
      "interpolate",
      ["linear"],
      ["zoom"],
      10, 0.42 + cloudBeat * 0.24,
      12, 0.6 + cloudBeat * 0.3,
      15, 0.8 + cloudBeat * 0.32,
    ]);
    map.setPaintProperty("vehicles-heatmap-layer", "heatmap-radius", [
      "interpolate",
      ["linear"],
      ["zoom"],
      10, 22 + cloudBeat * 5,
      12, 34 + cloudBeat * 6,
      14, 48 + cloudBeat * 7,
      16, 60 + cloudBeat * 7,
    ]);
    map.setPaintProperty("vehicles-heatmap-layer", "heatmap-opacity", [
      "interpolate",
      ["linear"],
      ["zoom"],
      10, 0.56 + cloudBeat * 0.22,
      13, 0.46 + cloudBeat * 0.2,
      16, 0.22 + cloudBeat * 0.14,
    ]);
  }

  const veinBeat = heartbeatWave(elapsed - VEIN_LAG_MS);
  if (veinBeat !== lastVeinBeat) {
    lastVeinBeat = veinBeat;
    map.setPaintProperty("static-routes-layer", "line-opacity", [
      "case",
      ["==", ["get", "route_type"], 1],
      0.22 + veinBeat * 0.24,
      0.11 + veinBeat * 0.14,
    ]);
  }
}

const API_BASE = "/api";

const state = {
  lng: -73.5673, // Montréal
  lat: 45.5017,
  cameraBearing: 0,
  cameraPitch: 0,
};

const map = new maplibregl.Map({
  container: "map",
  style: "https://tiles.openfreemap.org/styles/dark",
  center: [state.lng, state.lat],
  zoom: 12,
  pitch: state.cameraPitch,
  bearing: state.cameraBearing,
  maxPitch: 85,
  antialias: true,
});

const DEFAULT_OCCUPANCY = {
  color: "#94a3b8",
  label: "Occupancy unavailable",
  weight: 0.18,
  radius: 3.0,
};

const OCCUPANCY_INFO = {
  EMPTY: { color: "#38bdf8", label: "Empty", weight: 0.12, radius: 2.8 },
  MANY_SEATS_AVAILABLE: { color: "#2dd4bf", label: "Many seats available", weight: 0.28, radius: 3.3 },
  FEW_SEATS_AVAILABLE: { color: "#fbbf24", label: "Few seats available", weight: 0.55, radius: 4.3 },
  STANDING_ROOM_ONLY: { color: "#fb923c", label: "Standing room only", weight: 0.78, radius: 5.5 },
  CRUSHED_STANDING_ROOM_ONLY: { color: "#f43f5e", label: "Very crowded", weight: 0.92, radius: 6.8 },
  FULL: { color: "#e11d48", label: "Full", weight: 1.0, radius: 8.0 },
  NOT_ACCEPTING_PASSENGERS: { color: "#64748b", label: "Not accepting passengers", weight: 0.08, radius: 2.6 },
  NO_DATA_AVAILABLE: DEFAULT_OCCUPANCY,
};

function getOccupancyInfo(status) {
  return OCCUPANCY_INFO[status] || DEFAULT_OCCUPANCY;
}

const popup = new maplibregl.Popup({
  closeButton: false,
  closeOnClick: false,
  offset: 8,
  maxWidth: "300px",
});

function buildPopupContent(vehicle) {
  const container = document.createElement("div");
  container.style.fontSize = "12px";
  container.style.lineHeight = "1.4";

  const header = document.createElement("div");
  header.style.display = "flex";
  header.style.alignItems = "center";
  header.style.gap = "6px";

  const badge = document.createElement("span");
  badge.textContent = vehicle.route_short_name || vehicle.route_id || "?";
  badge.style.backgroundColor = vehicle.route_color || "#78b7da";
  badge.style.color = "#ffffff";
  badge.style.fontWeight = "600";
  badge.style.padding = "1px 6px";
  badge.style.borderRadius = "4px";
  badge.style.flexShrink = "0";
  header.appendChild(badge);

  const title = document.createElement("div");
  if (vehicle.route_long_name) {
    const name = document.createElement("strong");
    name.textContent = vehicle.route_long_name;
    title.appendChild(name);
  }
  if (vehicle.direction) {
    const dir = document.createElement("span");
    dir.textContent = vehicle.route_long_name ? ` · ${vehicle.direction}` : vehicle.direction;
    dir.style.color = "#cbd5e1";
    dir.style.whiteSpace = "nowrap";
    title.appendChild(dir);
  }
  if (title.childNodes.length > 0) {
    header.appendChild(title);
  }

  container.appendChild(header);

  if (vehicle.route_desc) {
    const desc = document.createElement("div");
    desc.textContent = vehicle.route_desc;
    desc.style.color = "#94a3b8";
    desc.style.fontSize = "11px";
    desc.style.marginTop = "2px";
    container.appendChild(desc);
  }

  const occ = getOccupancyInfo(vehicle.occupancy_status);
  const occRow = document.createElement("div");
  occRow.style.display = "flex";
  occRow.style.alignItems = "center";
  occRow.style.gap = "5px";
  occRow.style.marginTop = "3px";
  occRow.style.fontSize = "11px";
  occRow.style.color = "#e2e8f0";

  const occDot = document.createElement("span");
  occDot.style.width = "8px";
  occDot.style.height = "8px";
  occDot.style.borderRadius = "50%";
  occDot.style.backgroundColor = occ.color;
  occDot.style.boxShadow = `0 0 6px ${occ.color}`;
  occDot.style.flexShrink = "0";
  occRow.appendChild(occDot);

  const occText = document.createElement("span");
  occText.textContent = occ.label;
  occRow.appendChild(occText);
  container.appendChild(occRow);

  const speedText = vehicle.est_speed_kmh != null ? `${vehicle.est_speed_kmh} km/h` : "N/A";
  const meta = document.createElement("div");
  meta.style.color = "#94a3b8";
  meta.style.fontSize = "11px";
  meta.style.marginTop = "2px";
  meta.textContent = `${vehicle.agency_id} · Speed: ${speedText} · ${new Date(vehicle.timestamp * 1000).toLocaleTimeString()}`;
  container.appendChild(meta);

  return container;
}

map.on("load", () => {
  // Strip basemap text/POI labels so the city becomes a quiet dark canvas
  for (const layer of map.getStyle().layers) {
    if (layer.type === "symbol") {
      map.setLayoutProperty(layer.id, "visibility", "none");
    }
  }

  // Static GTFS route shapes as whisper-thin glowing "city veins"
  map.addSource("static-routes", {
    type: "geojson",
    data: `${API_BASE}/static/routes`,
  });

  map.addLayer({
    id: "static-routes-layer",
    type: "line",
    source: "static-routes",
    layout: {
      "line-join": "round",
      "line-cap": "round",
    },
    paint: {
      "line-color": ["get", "route_color"],
      // Metro (route_type 1) slightly stronger than bus threads
      "line-width": ["case", ["==", ["get", "route_type"], 1], 2.2, 1.0],
      "line-opacity": ["case", ["==", ["get", "route_type"], 1], 0.28, 0.14],
    },
  });

  map.addSource("vehicles", {
    type: "geojson",
    data: { type: "FeatureCollection", features: [] },
  });

  // Living occupancy-weighted density cloud pooling along busy corridors & hubs
  map.addLayer({
    id: "vehicles-heatmap-layer",
    type: "heatmap",
    source: "vehicles",
    paint: {
      "heatmap-weight": ["get", "weight"],
      "heatmap-intensity": [
        "interpolate",
        ["linear"],
        ["zoom"],
        10, 0.45,
        12, 0.65,
        15, 0.85,
      ],
      "heatmap-radius": [
        "interpolate",
        ["linear"],
        ["zoom"],
        10, 22,
        12, 34,
        14, 48,
        16, 60,
      ],
      "heatmap-color": [
        "interpolate",
        ["linear"],
        ["heatmap-density"],
        0, "rgba(15, 23, 42, 0)",
        0.15, "rgba(30, 64, 175, 0.25)",
        0.35, "rgba(45, 212, 191, 0.45)",
        0.6, "rgba(251, 191, 36, 0.65)",
        0.82, "rgba(251, 146, 60, 0.8)",
        1.0, "rgba(244, 63, 94, 0.92)",
      ],
      "heatmap-opacity": [
        "interpolate",
        ["linear"],
        ["zoom"],
        10, 0.65,
        13, 0.55,
        16, 0.25,
      ],
    },
  });

  // Soft ambient halo scaled by occupancy, brightening briefly on fresh live telemetry
  map.addLayer({
    id: "vehicles-glow-layer",
    type: "circle",
    source: "vehicles",
    paint: {
      "circle-radius": [
        "interpolate",
        ["linear"],
        ["zoom"],
        10, ["+", ["*", ["get", "radius"], 2.0], ["*", ["get", "ping"], 4]],
        12, ["+", ["*", ["get", "radius"], 2.6], ["*", ["get", "ping"], 6]],
        15, ["+", ["*", ["get", "radius"], 3.2], ["*", ["get", "ping"], 8]],
      ],
      "circle-color": ["get", "color"],
      "circle-blur": 1.0,
      "circle-opacity": [
        "min",
        0.8,
        [
          "+",
          ["interpolate", ["linear"], ["get", "weight"], 0.1, 0.12, 1.0, 0.42],
          ["*", ["get", "ping"], 0.3],
        ],
      ],
    },
  });

  // Soft feathered particle core scaled & brightened by occupancy
  map.addLayer({
    id: "vehicles-layer",
    type: "circle",
    source: "vehicles",
    paint: {
      "circle-radius": [
        "interpolate",
        ["linear"],
        ["zoom"],
        10, ["*", ["get", "radius"], 0.85],
        12, ["*", ["get", "radius"], 1.0],
        15, ["*", ["get", "radius"], 1.3],
      ],
      "circle-color": ["get", "color"],
      "circle-blur": 0.5,
      "circle-opacity": [
        "interpolate",
        ["linear"],
        ["get", "weight"],
        0.1, 0.65,
        1.0, 0.92,
      ],
    },
  });

  map.on("mouseenter", "vehicles-layer", (e) => {
    map.getCanvas().style.cursor = "pointer";
    const feature = e.features[0];
    hoveredKey = feature.properties.key;
    const vehicle = vehicles.get(hoveredKey);
    if (vehicle) {
      popup
        .setLngLat(feature.geometry.coordinates)
        .setDOMContent(buildPopupContent(vehicle))
        .addTo(map);
    }
  });

  map.on("mousemove", "vehicles-layer", (e) => {
    const feature = e.features[0];
    hoveredKey = feature.properties.key;
    const vehicle = vehicles.get(hoveredKey);
    if (vehicle) {
      popup
        .setLngLat(feature.geometry.coordinates)
        .setDOMContent(buildPopupContent(vehicle));
    }
  });

  map.on("mouseleave", "vehicles-layer", () => {
    map.getCanvas().style.cursor = "";
    hoveredKey = null;
    popup.remove();
  });

  mapLoaded = true;
});

function buildAnimation(path, durationMs = 25000) {
  const cumDist = [0];
  let totalDist = 0;
  for (let i = 1; i < path.length; i++) {
    const dx = path[i][0] - path[i - 1][0];
    const dy = path[i][1] - path[i - 1][1];
    totalDist += Math.hypot(dx, dy);
    cumDist.push(totalDist);
  }
  return { path, cumDist, totalDist, startTime: performance.now(), durationMs };
}

function interpolateAlongPath(anim, t) {
  const targetDist = t * anim.totalDist;
  for (let i = 1; i < anim.cumDist.length; i++) {
    if (anim.cumDist[i] >= targetDist) {
      const segLen = anim.cumDist[i] - anim.cumDist[i - 1];
      const segT = segLen > 0 ? (targetDist - anim.cumDist[i - 1]) / segLen : 0;
      const [x1, y1] = anim.path[i - 1];
      const [x2, y2] = anim.path[i];
      return [x1 + (x2 - x1) * segT, y1 + (y2 - y1) * segT];
    }
  }
  return anim.path[anim.path.length - 1];
}

function animateVehicles(now) {
  for (const [key, anim] of animations.entries()) {
    if (anim.totalDist === 0) continue;
    const t = Math.min((now - anim.startTime) / anim.durationMs, 1.0);
    positions.set(key, interpolateAlongPath(anim, t));
  }

  if (mapLoaded) {
    updateHeartbeat(now);
  }

  if (mapLoaded && positions.size > 0) {
    const features = [];
    for (const [key, coords] of positions.entries()) {
      const vehicle = vehicles.get(key);
      const occ = getOccupancyInfo(vehicle?.occupancy_status);
      const ageMs = now - (lastUpdated.get(key) ?? -Infinity);
      const ping = ageMs >= 0 && ageMs < VEHICLE_PING_MS
        ? Math.pow(1 - ageMs / VEHICLE_PING_MS, 2)
        : 0;
      features.push({
        type: "Feature",
        properties: {
          key,
          color: occ.color,
          weight: occ.weight,
          radius: occ.radius,
          ping,
        },
        geometry: {
          type: "Point",
          coordinates: coords,
        },
      });
    }
    map.getSource("vehicles").setData({
      type: "FeatureCollection",
      features,
    });

    if (hoveredKey && positions.has(hoveredKey)) {
      popup.setLngLat(positions.get(hoveredKey));
    }
  }

  requestAnimationFrame(animateVehicles);
}
requestAnimationFrame(animateVehicles);

const vehiclePositionsSource = new EventSource(`${API_BASE}/stream/vehicle_positions`);

vehiclePositionsSource.onmessage = (event) => {
  const now = performance.now();
  const vehicle = JSON.parse(event.data);
  const key = `${vehicle.agency_id}:${vehicle.entity_id}`;
  const prevVehicle = vehicles.get(key);
  vehicles.set(key, vehicle);
  lastUpdated.set(key, now);
  triggerHeartbeat(now);

  if (vehicle.latitude != null && vehicle.longitude != null) {
    const durationMs = (vehicle.horizon_sec ?? 25) * 1000;
    const hasPredictedPath = Array.isArray(vehicle.predicted_path) && vehicle.predicted_path.length >= 2;

    if (hasPredictedPath) {
      const curPos = positions.get(key);
      const sameTrip = prevVehicle && prevVehicle.trip_id === vehicle.trip_id;
      const distFromStart = curPos
        ? Math.hypot(curPos[0] - vehicle.predicted_path[0][0], curPos[1] - vehicle.predicted_path[0][1])
        : Infinity;

      const path = sameTrip && distFromStart < 0.005
        ? [curPos, ...vehicle.predicted_path]
        : vehicle.predicted_path;

      if (!curPos) {
        positions.set(key, vehicle.predicted_path[0]);
      }
      animations.set(key, buildAnimation(path, durationMs));
    } else {
      animations.delete(key);
      positions.set(key, [vehicle.longitude, vehicle.latitude]);
    }

    if (hoveredKey === key) {
      popup.setDOMContent(buildPopupContent(vehicle));
    }
  }
};

vehiclePositionsSource.onerror = (err) => {
  console.error("EventSource failed:", err);
};

const aboutBtn = document.getElementById("about-btn");
const aboutModal = document.getElementById("about-modal");
const aboutClose = document.getElementById("about-close");

if (aboutBtn && aboutModal && aboutClose) {
  const closeModal = () => {
    aboutModal.hidden = true;
    aboutBtn.focus();
  };

  aboutBtn.addEventListener("click", () => {
    aboutModal.hidden = false;
    aboutClose.focus();
  });

  aboutClose.addEventListener("click", closeModal);

  aboutModal.addEventListener("click", (e) => {
    if (e.target === aboutModal) {
      closeModal();
    }
  });

  document.addEventListener("keydown", (e) => {
    if (e.key === "Escape" && !aboutModal.hidden) {
      closeModal();
    }
  });
}
