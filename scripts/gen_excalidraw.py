import json, uuid

def eid():
    return uuid.uuid4().hex

els = []

def box(x, y, w, h, label, sublabel="", fill="#a5d8ff", stroke="#1971c2"):
    bid = eid()
    els.append({
        "id": bid, "type": "rectangle", "x": x, "y": y, "width": w, "height": h,
        "angle": 0, "strokeColor": stroke, "backgroundColor": fill, "fillStyle": "solid",
        "strokeWidth": 2, "strokeStyle": "solid", "roughness": 1, "opacity": 100,
        "groupIds": [], "frameId": None, "index": "a%d" % len(els),
        "roundness": {"type": 3}, "seed": len(els) * 7 + 1, "version": 1,
        "versionNonce": 1, "isDeleted": False, "boundElements": [{"id": None, "type": "text"}],
        "updated": 1, "link": None, "locked": False,
    })
    t = label + ("\n" + sublabel if sublabel else "")
    els.append({
        "id": eid(), "type": "text", "x": x + 10, "y": y + h / 2 - 20, "width": w - 20, "height": 40,
        "angle": 0, "strokeColor": "#1e1e1e", "backgroundColor": "transparent", "fillStyle": "solid",
        "strokeWidth": 2, "strokeStyle": "solid", "roughness": 1, "opacity": 100,
        "groupIds": [], "frameId": None, "index": "a%d" % len(els), "roundness": None,
        "seed": len(els) * 13 + 2, "version": 1, "versionNonce": 1, "isDeleted": False,
        "boundElements": None, "updated": 1, "link": None, "locked": False,
        "text": t, "fontSize": 16, "fontFamily": 1, "textAlign": "center", "verticalAlign": "middle",
        "baseline": 20, "containerId": bid, "originalText": t, "lineHeight": 1.25,
    })
    els[-2]["boundElements"] = [{"id": els[-1]["id"], "type": "text"}]
    return bid

def arrow(x1, y1, x2, y2, label=""):
    els.append({
        "id": eid(), "type": "arrow", "x": x1, "y": y1, "width": x2 - x1, "height": y2 - y1,
        "angle": 0, "strokeColor": "#343a40", "backgroundColor": "transparent", "fillStyle": "solid",
        "strokeWidth": 2, "strokeStyle": "solid", "roughness": 1, "opacity": 100,
        "groupIds": [], "frameId": None, "index": "a%d" % len(els), "roundness": {"type": 2},
        "seed": len(els) * 17 + 3, "version": 1, "versionNonce": 1, "isDeleted": False,
        "boundElements": None, "updated": 1, "link": None, "locked": False,
        "points": [[0, 0], [x2 - x1, y2 - y1]], "lastCommittedPoint": None,
        "startBinding": None, "endBinding": None, "startArrowhead": None, "endArrowhead": "arrow",
        "elbowed": False,
    })

def text(x, y, t, size=20, color="#1e1e1e", w=600):
    els.append({
        "id": eid(), "type": "text", "x": x, "y": y, "width": w, "height": size * 1.25,
        "angle": 0, "strokeColor": color, "backgroundColor": "transparent", "fillStyle": "solid",
        "strokeWidth": 2, "strokeStyle": "solid", "roughness": 1, "opacity": 100,
        "groupIds": [], "frameId": None, "index": "a%d" % len(els), "roundness": None,
        "seed": len(els) * 19 + 4, "version": 1, "versionNonce": 1, "isDeleted": False,
        "boundElements": None, "updated": 1, "link": None, "locked": False,
        "text": t, "fontSize": size, "fontFamily": 1, "textAlign": "left", "verticalAlign": "top",
        "baseline": size, "containerId": None, "originalText": t, "lineHeight": 1.25,
    })

text(40, 20, "chronos-mq architecture (Rust message broker)", 28)
text(40, 60, "Acks fire only after durable sync. Delivery is at-least-once.", 16, "#495057")

# clients row
box(40, 130, 200, 70, "Producers", "TCP · protocol v2/v1", "#b2f2bb", "#2b8a3e")
box(270, 130, 200, 70, "Consumers", "Fetch / commit offsets", "#b2f2bb", "#2b8a3e")

# server
box(40, 250, 430, 80, "TCP server (src/server.rs)", "connection limits · idle timeouts · v1/v2 peek demux", "#a5d8ff", "#1971c2")
arrow(140, 200, 140, 250)
arrow(370, 200, 370, 250, )

# dispatcher
box(40, 380, 430, 80, "Dispatcher (src/dispatcher.rs)", "single global sequencing · FNV-1a lane hash · bounded reorder window", "#a5d8ff", "#1971c2")
arrow(255, 330, 255, 380)

# lanes
for i, x in enumerate([40, 165, 290]):
    box(x, 510, 125, 70, "Lane %d worker" % i, "append+sync ≤64", "#ffe066", "#e67700")
arrow(120, 460, 100, 510)
arrow(255, 460, 225, 510)
arrow(390, 460, 350, 510)

# commit / reorder
box(40, 630, 200, 70, "Commit journal", "src/commit.rs · CRC · visible_end", "#d0bfff", "#6741d9")
box(270, 630, 200, 70, "Reorder buffer", "src/reorder.rs · contiguous retire", "#d0bfff", "#6741d9")
arrow(350, 580, 140, 630)
arrow(350, 580, 370, 630)

# storage
box(40, 750, 200, 70, "Segmented log", "src/storage.rs · lanes", "#ffc9c9", "#e03131")
box(270, 750, 200, 70, "Dedup journal", "producer-dedup.journal", "#ffc9c9", "#e03131")
arrow(120, 780, 120, 750)  # placeholder reversed below
els.pop()
arrow(140, 700, 140, 750)
arrow(370, 700, 370, 750)

# side boxes
box(520, 130, 220, 70, "Metrics (src/metrics.rs)", "counters · tracing", "#e9ecef", "#495057")
box(520, 250, 220, 80, "netproto.rs", "codec · DedupStore · opcodes 0x10–0x31", "#e9ecef", "#495057")
arrow(470, 290, 520, 290)
box(520, 380, 220, 80, "Consumer groups", "src/consumer.rs · GroupReader", "#e9ecef", "#495057")
arrow(470, 420, 520, 420)
box(520, 630, 220, 70, "On disk", "segments · journal · dedup", "#e9ecef", "#495057")
arrow(470, 665, 520, 665)

text(40, 850, "Durability order: lane append → lane sync (batched) → completion → reorder retire → journal sync → dedup sync → ack", 16, "#495057", 900)
text(40, 880, "Merged to main: PR #11 (Phase 4 hardening) + PR #10 (protocol v2, dedup, fetch/commit, batched syncs)", 16, "#495057", 900)

doc = {
    "type": "excalidraw", "version": 2, "source": "https://excalidraw.com",
    "elements": els,
    "appState": {"gridSize": None, "viewBackgroundColor": "#ffffff"},
    "files": {},
}
with open("docs/architecture.excalidraw", "w", encoding="utf-8") as f:
    json.dump(doc, f, indent=1)
print("elements:", len(els))
