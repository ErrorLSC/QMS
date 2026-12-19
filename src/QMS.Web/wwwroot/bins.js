// The one script of these pages: draws the bins as boxes and turns them under the pointer, which a round trip to the
// server for every frame could not. What is shown, and in what colour, the page says (paint).
const inside = 0.9, stretch = 1.5; // of a bin, the part drawn, so that one is told from the next; heights are drawn half as high again

export function create(canvas, places, page) {
  const g = canvas.getContext("2d"), tip = canvas.nextElementSibling;
  const xs = places.map(p => p[0]), ys = places.map(p => p[1]);
  const box = { x0: Math.min(...xs) - 1, x1: Math.max(...xs) + 1, y0: Math.min(...ys) - 1, y1: Math.max(...ys) + 1 };
  // As wide as its diagonal, however it is turned; as high as its highest bin, and some air.
  const across = Math.hypot(box.x1 - box.x0, box.y1 - box.y0), top = Math.max(...places.map(p => p[2] + p[5] / 2)) * stretch;
  const middle = [(box.x0 + box.x1) / 2, (box.y0 + box.y1) / 2];
  let yaw = -0.6, pitch = 0.65, zoom = 1, levels = places.map(() => 0), labels = [], on = new Set(), lines = [], own = false, colours = [], drawn = [], hover = -1, frame = 0, wide = 1, high = 1;

  const theme = () => {
    // A canvas knows no light-dark(): the browser works each colour out on an element first.
    const probe = canvas.parentElement.appendChild(document.createElement("i")), v = n => { probe.style.color = `var(${n})`; return getComputedStyle(probe).color; };
    colours = [0, 1, 2, 3, 4, 5].map(i => v("--bin-" + i)).concat(v("--bin-on"), v("--line"), v("--soft"), v("--ink"), v("--line-1"), v("--line-2"), v("--line-3"), v("--line-4"), v("--flow-1"), v("--flow-2"), v("--flow-3"), v("--flow-4"));
    probe.remove();
  };
  // To the screen's axes: right, up, and away.
  const turn = (x, y, z) => {
    const a = x - middle[0], b = y - middle[1], r = a * Math.cos(yaw) - b * Math.sin(yaw), d = a * Math.sin(yaw) + b * Math.cos(yaw), h = z * stretch;
    return [r, d * Math.sin(pitch) + h * Math.cos(pitch), d * Math.cos(pitch) - h * Math.sin(pitch)];
  };
  const scale = () => zoom * Math.min(wide / across, high / (1.04 * across * Math.sin(pitch) + (top + 4) * Math.cos(pitch)));
  const point = (x, y, z) => { const [r, u] = turn(x, y, z), s = scale(); return [wide / 2 + r * s, high / 2 - (u - top / 2 * Math.cos(pitch)) * s]; };
  const path = ps => { g.beginPath(); ps.forEach(([x, y], i) => i ? g.lineTo(x, y) : g.moveTo(x, y)); g.closePath(); };

  function draw() {
    frame = 0;
    const ratio = window.devicePixelRatio || 1;
    g.setTransform(ratio, 0, 0, ratio, 0, 0);
    g.clearRect(0, 0, wide, high);
    g.font = "12px system-ui, sans-serif"; g.textAlign = "center"; g.textBaseline = "middle";
    // The floor, a line every 5 m.
    g.strokeStyle = colours[7]; g.lineWidth = 1; g.fillStyle = colours[8];
    const stroke = (a, b) => { g.beginPath(); g.moveTo(...a); g.lineTo(...b); g.stroke(); };
    for (let x = Math.ceil(box.x0 / 5) * 5; x <= box.x1; x += 5) { stroke(point(x, box.y0, 0), point(x, box.y1, 0)); g.fillText(x + " m", ...point(x, box.y0 - 1.2, 0)); }
    for (let y = Math.ceil(box.y0 / 5) * 5; y <= box.y1; y += 5) { stroke(point(box.x0, y, 0), point(box.x1, y, 0)); g.fillText(y + " m", ...point(box.x0 - 1.4, y, 0)); }

    const sin = Math.sin(yaw), cos = Math.cos(yaw), h = inside / 2;
    // The far ones first; of the sides, the two that face us.
    const order = places.map((p, i) => [turn(...p)[2], i]).sort((a, b) => b[0] - a[0]);
    drawn = [];
    for (const [, i] of order) {
      const [x, y, z, w, d, up] = places[i], c = (dx, dy, dz) => point(x + dx * w * h, y + dy * d * h, z + dz * up * h);
      const sx = sin < 0 ? 1 : -1, sy = cos > 0 ? -1 : 1;
      const faces = [
        [c(sx, -1, -1), c(sx, 1, -1), c(sx, 1, 1), c(sx, -1, 1)], [c(-1, sy, -1), c(1, sy, -1), c(1, sy, 1), c(-1, sy, 1)], [c(-1, -1, 1), c(1, -1, 1), c(1, 1, 1), c(-1, 1, 1)]];
      const lit = on.has(i);
      g.globalAlpha = on.size && !lit ? 0.15 : 1;
      faces.forEach((f, side) => {
        path(f);
        g.fillStyle = lit && !own ? colours[6] : colours[levels[i]]; g.fill();
        if (side < 2) { g.fillStyle = side ? "rgb(0 0 0 / .12)" : "rgb(0 0 0 / .26)"; g.fill(); }
      });
      if (i === hover) { g.globalAlpha = 1; g.strokeStyle = colours[9]; g.lineWidth = 2; faces.forEach(f => { path(f); g.stroke(); }); }
      drawn.push([i, faces]);
    }
    g.globalAlpha = 1; g.strokeStyle = colours[9]; g.lineWidth = 2;
    for (const [a, b] of lines) { g.setLineDash([6, 4]); stroke(point(...places[a]), point(...places[b])); g.setLineDash([]); }
  }
  const redraw = () => { frame ||= requestAnimationFrame(draw); };

  const find = (x, y) => {
    const ratio = window.devicePixelRatio || 1;
    for (let k = drawn.length - 1; k >= 0; k--) for (const f of drawn[k][1]) { path(f); if (g.isPointInPath(x * ratio, y * ratio)) return drawn[k][0]; }
    return -1;
  };
  const tell = (i, x, y) => {
    if (i !== hover) { hover = i; redraw(); }
    tip.hidden = i < 0; canvas.style.cursor = i < 0 ? "grab" : "pointer";
    if (i >= 0) { tip.textContent = labels[i] ?? ""; tip.style.left = Math.min(x + 14, wide - tip.offsetWidth - 4) + "px"; tip.style.top = Math.min(y + 14, high - tip.offsetHeight - 4) + "px"; }
  };
  const tilt = (a, b) => { yaw += a; pitch = Math.min(Math.max(pitch + b, 0.08), Math.PI / 2); redraw(); };

  const stop = new AbortController(), listen = (who, what, how, more) => who.addEventListener(what, how, { signal: stop.signal, ...more });
  let from = null, far = 0;
  listen(canvas, "pointerdown", e => { from = [e.clientX, e.clientY]; far = 0; canvas.setPointerCapture(e.pointerId); });
  listen(canvas, "pointermove", e => {
    if (!from) return tell(find(e.offsetX, e.offsetY), e.offsetX, e.offsetY);
    const a = e.clientX - from[0], b = e.clientY - from[1];
    from = [e.clientX, e.clientY]; far += Math.abs(a) + Math.abs(b);
    if (far > 4) { tip.hidden = true; tilt(-a * 0.008, b * 0.008); }
  });
  listen(canvas, "pointerup", e => { if (from && far <= 4) { const i = find(e.offsetX, e.offsetY); if (i >= 0) page.invokeMethodAsync("Choose", i); } from = null; });
  listen(canvas, "pointercancel", () => { from = null; });
  listen(canvas, "pointerleave", () => tell(-1));
  listen(canvas, "wheel", e => { e.preventDefault(); zoom = Math.min(Math.max(zoom * Math.exp(-e.deltaY * 0.001), 0.6), 8); redraw(); }, { passive: false });
  listen(canvas, "keydown", e => {
    const by = { ArrowLeft: [0.1, 0], ArrowRight: [-0.1, 0], ArrowUp: [0, 0.08], ArrowDown: [0, -0.08] }[e.key];
    if (by) { e.preventDefault(); tilt(...by); } else if (e.key === "+" || e.key === "-") { zoom = Math.min(Math.max(zoom * (e.key === "+" ? 1.2 : 1 / 1.2), 0.6), 8); redraw(); }
  });
  listen(window.matchMedia("(prefers-color-scheme: dark)"), "change", () => { theme(); redraw(); });
  const sized = new ResizeObserver(() => {
    const ratio = window.devicePixelRatio || 1;
    [wide, high] = [canvas.clientWidth, canvas.clientHeight]; [canvas.width, canvas.height] = [wide * ratio, high * ratio]; redraw();
  });
  theme(); sized.observe(canvas);

  return {
    // Of what is lit, each in the one colour that says so, or in its own.
    paint(l, texts, lit, links, keep) { [levels, labels, on, lines, own] = [l, texts, new Set(lit), links, keep]; redraw(); },
    view(y, p) { [yaw, pitch, zoom] = [y, p, 1]; redraw(); },
    dispose() { stop.abort(); sized.disconnect(); cancelAnimationFrame(frame); },
  };
}
