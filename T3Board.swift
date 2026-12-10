// T3 Board — a small floating status board for T3 Code threads (waiting / error / done / working).
//
// Two sources, merged:
//  • local:  ~/.t3/userdata/statev2.sqlite on this Mac (read-only)
//  • remote: `ssh <host> python3 - stream` runs bridge.py on your server (fed over stdin,
//            nothing installed there) and streams one JSON snapshot per line.
//
// Build:  bash build.sh  (installs "T3 Board.app" into /Applications and launches it)

import AppKit
import CoreText
import SQLite3

// MARK: - Model

enum PetState: Int, Comparable {
    case offline = 0, idle, working, done, error, attention
    static func < (a: PetState, b: PetState) -> Bool { a.rawValue < b.rawValue }

    init(code: String) {
        switch code {
        case "working": self = .working
        case "done": self = .done
        case "error": self = .error
        case "attention": self = .attention
        default: self = .idle
        }
    }

    var color: NSColor {
        switch self {
        case .offline: return NSColor(calibratedRed: 0.55, green: 0.57, blue: 0.62, alpha: 1)
        case .idle: return NSColor(calibratedRed: 0.45, green: 0.62, blue: 0.95, alpha: 1)
        case .working: return NSColor(calibratedRed: 1.00, green: 0.66, blue: 0.20, alpha: 1)
        case .done: return NSColor(calibratedRed: 0.30, green: 0.80, blue: 0.45, alpha: 1)
        case .error: return NSColor(calibratedRed: 0.93, green: 0.33, blue: 0.33, alpha: 1)
        case .attention: return NSColor(calibratedRed: 0.72, green: 0.38, blue: 0.98, alpha: 1)
        }
    }
}

struct ThreadInfo {
    let id: String
    let title: String
    let project: String
    let state: PetState
    let detail: String
    let finishedAt: String?
    let updatedAt: String
    /// T3 environment id; with it a click opens this exact thread.
    var env: String = ""
    /// Thread that spawned this one (subagent / delegated chat), if any.
    var parent: String = ""
}

/// done/error count only if they finished after the user's "mark all as seen".
func applyAck(_ t: ThreadInfo, _ ackAt: String) -> ThreadInfo {
    guard t.state == .done || t.state == .error, let f = t.finishedAt, f <= ackAt else { return t }
    return ThreadInfo(id: t.id, title: t.title, project: t.project, state: .idle,
                      detail: "", finishedAt: nil, updatedAt: t.updatedAt, env: t.env, parent: t.parent)
}

// MARK: - Local store (read-only SQLite)

final class T3Store {
    let dbPath = NSHomeDirectory() + "/.t3/userdata/statev2.sqlite"
    let runtimePath = NSHomeDirectory() + "/.t3/userdata/server-runtime.json"
    lazy var envId: String = {
        let p = NSHomeDirectory() + "/.t3/userdata/environment-id"
        return ((try? String(contentsOfFile: p, encoding: .utf8)) ?? "")
            .trimmingCharacters(in: .whitespacesAndNewlines)
    }()
    private var db: OpaquePointer?

    deinit { close() }

    private func close() {
        if db != nil { sqlite3_close(db); db = nil }
    }

    private func open() -> Bool {
        if db != nil { return true }
        guard FileManager.default.fileExists(atPath: dbPath) else { return false }
        var handle: OpaquePointer?
        if sqlite3_open_v2(dbPath, &handle, SQLITE_OPEN_READONLY | SQLITE_OPEN_NOMUTEX, nil) == SQLITE_OK {
            db = handle
            sqlite3_busy_timeout(db, 300)
            return true
        }
        if handle != nil { sqlite3_close(handle) }
        return false
    }

    func serverAlive() -> Bool {
        guard let data = FileManager.default.contents(atPath: runtimePath),
              let obj = try? JSONSerialization.jsonObject(with: data) as? [String: Any],
              let pid = obj["pid"] as? Int else { return false }
        return kill(pid_t(pid), 0) == 0 || errno == EPERM
    }

    private static let sql = """
    SELECT
      t.thread_id,
      t.title,
      COALESCE(p.title, ''),
      json_extract(t.payload_json, '$.lastVisitedAt'),
      (SELECT r.kind FROM orchestration_v2_projection_runtime_requests r
         WHERE r.thread_id = t.thread_id AND r.status IN ('pending','waiting') LIMIT 1),
      CASE WHEN EXISTS (SELECT 1 FROM orchestration_v2_projection_runs r WHERE r.thread_id = t.thread_id)
        THEN EXISTS (SELECT 1 FROM orchestration_v2_projection_runs r
                       WHERE r.thread_id = t.thread_id
                         AND r.status IN ('preparing','queued','starting','running','waiting'))
        ELSE EXISTS (SELECT 1 FROM orchestration_v2_projection_provider_turns pt
                       WHERE pt.thread_id = t.thread_id AND pt.completed_at IS NULL
                         AND pt.status IN ('pending','starting','running','waiting'))
      END,
      COALESCE(
        (SELECT r.status || '|' || COALESCE(r.completed_at, '') FROM orchestration_v2_projection_runs r
           WHERE r.thread_id = t.thread_id ORDER BY r.ordinal DESC LIMIT 1),
        (SELECT pt.status || '|' || pt.completed_at FROM orchestration_v2_projection_provider_turns pt
           WHERE pt.thread_id = t.thread_id AND pt.completed_at IS NOT NULL
           ORDER BY pt.completed_at DESC LIMIT 1)),
      t.updated_at,
      (EXISTS (SELECT 1 FROM orchestration_v2_projection_turn_items ti
                 WHERE ti.thread_id = t.thread_id AND ti.type IN ('subagent','dynamic_tool')
                   AND ti.status IN ('pending','running','waiting'))
       OR EXISTS (SELECT 1 FROM orchestration_v2_projection_provider_threads pth,
                         json_each(pth.payload_json, '$.pendingBackgroundTasks') j
                 WHERE pth.thread_id = t.thread_id
                   AND (t.active_provider_thread_id IS NULL OR pth.provider_thread_id = t.active_provider_thread_id)
                   AND (json_extract(j.value, '$.kind') IN ('subagent','background_task')
                        OR json_extract(j.value, '$.awaited') = 1))),
      CASE WHEN json_extract(t.payload_json, '$.lineage.relationshipToParent') = 'subagent'
           THEN json_extract(t.payload_json, '$.lineage.parentThreadId')
           ELSE json_extract(t.payload_json, '$.delegatedFrom.threadId') END
    FROM orchestration_v2_projection_threads t
    LEFT JOIN projection_projects p ON p.project_id = t.project_id
    WHERE t.deleted_at IS NULL AND t.archived_at IS NULL
    ORDER BY t.updated_at DESC
    LIMIT 40
    """

    /// nil when the DB can't be read.
    func fetch() -> [ThreadInfo]? {
        guard open() else { return nil }
        var stmt: OpaquePointer?
        guard sqlite3_prepare_v2(db, T3Store.sql, -1, &stmt, nil) == SQLITE_OK else {
            close()
            return nil
        }
        defer { sqlite3_finalize(stmt) }

        func text(_ i: Int32) -> String? {
            guard let c = sqlite3_column_text(stmt, i) else { return nil }
            return String(cString: c)
        }

        var out: [ThreadInfo] = []
        while true {
            let rc = sqlite3_step(stmt)
            if rc == SQLITE_DONE { break }
            if rc != SQLITE_ROW { close(); return out.isEmpty ? nil : out }

            let visited = text(3) ?? ""
            let requestKind = text(4)
            let working = sqlite3_column_int(stmt, 5) != 0
            let last = text(6)

            var state = PetState.idle
            var detail = ""
            var finishedAt: String? = nil

            if let kind = requestKind {
                state = .attention
                detail = (kind == "user_input") ? "awaiting reply" : "awaiting approval"
            } else if working {
                state = .working
                detail = "working"
            } else if sqlite3_column_int(stmt, 8) != 0 {
                // run finished but it is waiting on a subagent / background task (T3 shows "Waiting")
                state = .working
                detail = "waiting for subagent"
            } else if let last = last {
                let parts = last.split(separator: "|", maxSplits: 1).map(String.init)
                let status = parts.first ?? ""
                let at = parts.count > 1 ? parts[1] : ""
                if !at.isEmpty && at > visited {
                    switch status {
                    case "completed": state = .done; detail = "done"; finishedAt = at
                    case "failed", "interrupted": state = .error; detail = "error"; finishedAt = at
                    default: break
                    }
                }
            }
            out.append(ThreadInfo(id: text(0) ?? "", title: text(1) ?? "Untitled",
                                  project: text(2) ?? "", state: state, detail: detail,
                                  finishedAt: finishedAt, updatedAt: text(7) ?? "", env: envId,
                                  parent: text(9) ?? ""))
        }
        return out
    }
}

// MARK: - Remote snapshot

struct RemoteSnapshot {
    let host: String
    let threads: [ThreadInfo]
    let error: String?
    let receivedAt: Date
}

/// Turns a bridge payload ({"h","e","ts","threads":[...],"err"}) into a snapshot.
func parseSnapshot(_ p: [String: Any], receivedAt: Date) -> RemoteSnapshot {
    let rows = (p["threads"] as? [[String: Any]]) ?? []
    let env = p["e"] as? String ?? ""
    let threads = rows.map { r in
        ThreadInfo(id: r["i"] as? String ?? "",
                   title: r["t"] as? String ?? "Untitled",
                   project: r["p"] as? String ?? "",
                   state: PetState(code: r["s"] as? String ?? "idle"),
                   detail: r["d"] as? String ?? "",
                   finishedAt: r["f"] as? String,
                   updatedAt: r["u"] as? String ?? "",
                   env: env,
                   parent: r["pa"] as? String ?? "")
    }
    return RemoteSnapshot(host: p["h"] as? String ?? "server", threads: threads,
                          error: p["err"] as? String, receivedAt: receivedAt)
}

// MARK: - Remote over SSH

/// Runs `ssh <host> python3 - stream`, feeding bridge.py on stdin, and reads one JSON
/// snapshot per line. Nothing has to be installed on the server. Reconnects on its own.
final class SSHSource {
    let host: String
    let script: Data
    var onSnapshot: ((RemoteSnapshot) -> Void)?
    private(set) var lastError: String?
    private(set) var connected = false

    private var process: Process?
    private var buffer = Data()
    private var stopped = false

    init(host: String, script: Data) {
        self.host = host
        self.script = script
    }

    func start() { stopped = false; launch() }

    func stop() {
        stopped = true
        process?.terminate()
        process = nil
    }

    private func relaunchSoon() {
        DispatchQueue.main.asyncAfter(deadline: .now() + 5) { [weak self] in self?.launch() }
    }

    private func launch() {
        guard !stopped, process == nil else { return }
        let p = Process()
        p.executableURL = URL(fileURLWithPath: "/usr/bin/ssh")
        p.arguments = ["-o", "BatchMode=yes", "-o", "ConnectTimeout=10",
                       "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=3",
                       host, "python3 - stream"]
        let inPipe = Pipe(), outPipe = Pipe(), errPipe = Pipe()
        p.standardInput = inPipe
        p.standardOutput = outPipe
        p.standardError = errPipe

        outPipe.fileHandleForReading.readabilityHandler = { [weak self] h in
            let d = h.availableData
            DispatchQueue.main.async { self?.consume(d) }
        }
        errPipe.fileHandleForReading.readabilityHandler = { [weak self] h in
            let d = h.availableData
            guard !d.isEmpty, let text = String(data: d, encoding: .utf8) else { return }
            let last = text.split(separator: "\n").last.map(String.init) ?? ""
            DispatchQueue.main.async { if !last.isEmpty { self?.lastError = last } }
        }
        p.terminationHandler = { [weak self] proc in
            outPipe.fileHandleForReading.readabilityHandler = nil
            errPipe.fileHandleForReading.readabilityHandler = nil
            DispatchQueue.main.async {
                guard let self = self, self.process === proc else { return }
                self.process = nil
                self.connected = false
                if !self.stopped { self.relaunchSoon() }
            }
        }
        do {
            try p.run()
        } catch {
            lastError = error.localizedDescription
            relaunchSoon()
            return
        }
        process = p
        buffer.removeAll()
        try? inPipe.fileHandleForWriting.write(contentsOf: script)
        try? inPipe.fileHandleForWriting.close()
    }

    private func consume(_ d: Data) {
        guard !d.isEmpty else { return }
        buffer.append(d)
        while let nl = buffer.firstIndex(of: 0x0A) {
            let line = buffer.subdata(in: buffer.startIndex..<nl)
            buffer.removeSubrange(buffer.startIndex...nl)
            guard let p = try? JSONSerialization.jsonObject(with: line) as? [String: Any] else { continue }
            connected = true
            lastError = nil
            onSnapshot?(parseSnapshot(p, receivedAt: Date()))
        }
    }
}

// MARK: - LCD board view

func parseISO(_ s: String) -> Date? {
    let f = ISO8601DateFormatter()
    f.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
    if let d = f.date(from: s) { return d }
    f.formatOptions = [.withInternetDateTime]
    return f.date(from: s)
}

func agoShort(_ d: Date) -> String {
    let s = max(0, Int(Date().timeIntervalSince(d)))
    if s < 60 { return "now" }
    if s < 3600 { return "\(s / 60)m" }
    if s < 86400 { return "\(s / 3600)h" }
    return "\(s / 86400)d"
}


enum LCD {
    static let bezel = NSColor(srgbRed: 42 / 255, green: 44 / 255, blue: 40 / 255, alpha: 1)

    /// Frame colour presets: key → (menu title, colour). "none" paints the frame as screen.
    static let bezels: [(key: String, title: String, color: NSColor?)] = [
        ("gray", "Gray (Game Boy)", NSColor(srgbRed: 195 / 255, green: 192 / 255, blue: 185 / 255, alpha: 1)),
        ("dark", "Dark", NSColor(srgbRed: 42 / 255, green: 44 / 255, blue: 40 / 255, alpha: 1)),
        ("red", "Red (Game & Watch)", NSColor(srgbRed: 143 / 255, green: 29 / 255, blue: 33 / 255, alpha: 1)),
        ("white", "Light", NSColor(srgbRed: 233 / 255, green: 231 / 255, blue: 225 / 255, alpha: 1)),
        ("none", "No bezel", nil),
    ]
    static func bezelColor(_ key: String) -> NSColor {
        bezels.first(where: { $0.key == key })?.color ?? screen
    }
    static var screen = NSColor(srgbRed: 222 / 255, green: 222 / 255, blue: 222 / 255, alpha: 1)
    static var ink = NSColor(srgbRed: 27 / 255, green: 27 / 255, blue: 27 / 255, alpha: 1)

    private static func rgb(_ r: CGFloat, _ g: CGFloat, _ b: CGFloat) -> NSColor {
        NSColor(srgbRed: r / 255, green: g / 255, blue: b / 255, alpha: 1)
    }
    enum Digits { case seg, dots, mono, heavy }
    enum Face { case pixel, mono, sans }

    /// One look for the screen: colours, fonts and how the big counters are drawn.
    struct Skin {
        let key: String
        let title: String
        let screen: NSColor
        let ink: NSColor
        var accent: NSColor? = nil      // colour for WAIT / attention
        var digits: Digits = .seg
        var face: Face = .pixel
        var ghost: Bool = true          // faint unlit segments / dots
        var colorful: Bool = false      // icons & counters in status colours (terminal style)
        var flap: Bool = false          // counters on split-flap plates
        var flapColor: NSColor? = nil
        var rule: CGFloat = 2           // separator thickness
    }

    static let themes: [Skin] = [
        Skin(key: "light", title: "LCD light", screen: rgb(222, 222, 222), ink: rgb(27, 27, 27)),
        Skin(key: "dark", title: "LCD dark", screen: rgb(26, 26, 26), ink: rgb(222, 222, 222)),
        Skin(key: "green", title: "LCD green", screen: rgb(168, 174, 153), ink: rgb(31, 35, 28)),
        Skin(key: "nothing", title: "Nothing (dots)", screen: rgb(0, 0, 0), ink: rgb(240, 240, 240),
             accent: rgb(215, 25, 33), digits: .dots, face: .mono),
        Skin(key: "te", title: "Teenage Engineering", screen: rgb(232, 231, 227), ink: rgb(17, 17, 17),
             accent: rgb(255, 90, 31), digits: .heavy, face: .mono, ghost: false),
        Skin(key: "flap", title: "Departure board", screen: rgb(14, 14, 14), ink: rgb(240, 240, 232),
             accent: rgb(245, 196, 0), digits: .mono, face: .mono, ghost: false,
             flap: true, flapColor: rgb(40, 40, 40)),
        Skin(key: "tui", title: "Terminal (btop)", screen: rgb(13, 17, 23), ink: rgb(201, 209, 217),
             digits: .mono, face: .mono, ghost: false, colorful: true, rule: 1),
        Skin(key: "eink", title: "E-ink (paper)", screen: rgb(242, 240, 235), ink: rgb(17, 17, 17),
             digits: .heavy, face: .sans, ghost: false, rule: 1),
        Skin(key: "amber", title: "Amber terminal", screen: rgb(18, 10, 0), ink: rgb(255, 176, 0)),
    ]
    static var skin: Skin = themes[0]

    static func applyTheme(_ key: String) {
        guard let t = themes.first(where: { $0.key == key }) ?? themes.first else { return }
        skin = t
        screen = t.screen
        ink = t.ink
    }

    /// Unlit segments / dots: faint on LCD-like skins, invisible elsewhere.
    static func unlit(_ a: CGFloat) -> NSColor { skin.ghost ? ghost(a) : .clear }

    /// Colour of a status mark (icon, counter).
    static func mark(_ s: PetState) -> NSColor {
        if skin.colorful { return s.color }
        if s == .attention, let a = skin.accent { return a }
        return ink
    }

    /// Vertical nudges so non-pixel fonts sit like the pixel one.
    static var titleDY: CGFloat { skin.face == .pixel ? 7 : 4 }
    static var smallDY: CGFloat { skin.face == .pixel ? 9 : 6 }

    /// 5×7 dot-matrix digits (Nothing-style counters).
    static let dotDigits: [Character: [String]] = [
        "0": [".###.", "#...#", "#..##", "#.#.#", "##..#", "#...#", ".###."],
        "1": ["..#..", ".##..", "..#..", "..#..", "..#..", "..#..", ".###."],
        "2": [".###.", "#...#", "....#", "...#.", "..#..", ".#...", "#####"],
        "3": ["#####", "...#.", "..#..", "...#.", "....#", "#...#", ".###."],
        "4": ["...#.", "..##.", ".#.#.", "#..#.", "#####", "...#.", "...#."],
        "5": ["#####", "#....", "####.", "....#", "....#", "#...#", ".###."],
        "6": ["..##.", ".#...", "#....", "####.", "#...#", "#...#", ".###."],
        "7": ["#####", "....#", "...#.", "..#..", ".#...", ".#...", ".#..."],
        "8": [".###.", "#...#", "#...#", ".###.", "#...#", "#...#", ".###."],
        "9": [".###.", "#...#", "#...#", ".####", "....#", "...#.", ".##.."],
    ]

    /// 5×7 dot-matrix letters for short status words.
    static let dotLetters: [Character: [String]] = [
        "A": [".###.", "#...#", "#...#", "#####", "#...#", "#...#", "#...#"],
        "E": ["#####", "#....", "#....", "####.", "#....", "#....", "#####"],
        "I": [".###.", "..#..", "..#..", "..#..", "..#..", "..#..", ".###."],
        "L": ["#....", "#....", "#....", "#....", "#....", "#....", "#####"],
        "Q": [".###.", "#...#", "#...#", "#...#", "#.#.#", "#..#.", ".##.#"],
        "T": ["#####", "..#..", "..#..", "..#..", "..#..", "..#..", "..#.."],
        "U": ["#...#", "#...#", "#...#", "#...#", "#...#", "#...#", ".###."],
    ]

    /// Draws text as dots (only lit dots). Unknown characters become a gap.
    static func drawDotText(_ text: String, at p: NSPoint, pitch: CGFloat = 2.2, dot: CGFloat = 1.8,
                            color: NSColor) {
        color.setFill()
        var x = p.x
        for ch in text {
            if let rows = dotLetters[ch] ?? dotDigits[ch] {
                for (r, row) in rows.enumerated() {
                    for (c, cell) in row.enumerated() where cell == "#" {
                        NSBezierPath(ovalIn: NSRect(x: x + CGFloat(c) * pitch, y: p.y + CGFloat(r) * pitch,
                                                    width: dot, height: dot)).fill()
                    }
                }
            }
            x += 6 * pitch   // 5 dots + 1 gap per character
        }
    }

    static func drawDotNumber(_ text: String, centerX: CGFloat, top: CGFloat, color: NSColor) {
        let pitch: CGFloat = 4.2, dot: CGFloat = 3.4, gap: CGFloat = 6
        let digitW = 5 * pitch
        let total = CGFloat(text.count) * digitW + CGFloat(max(text.count - 1, 0)) * gap
        var x = centerX - total / 2
        for ch in text {
            let rows = dotDigits[ch] ?? dotDigits["0"]!
            for (r, row) in rows.enumerated() {
                for (c, cell) in row.enumerated() {
                    (cell == "#" ? color : unlit(0.12)).setFill()
                    NSBezierPath(ovalIn: NSRect(x: x + CGFloat(c) * pitch, y: top + CGFloat(r) * pitch,
                                                width: dot, height: dot)).fill()
                }
            }
            x += digitW + gap
        }
    }
    /// Unlit segments / pixels — faintly visible, like a real LCD.
    static func ghost(_ a: CGFloat = 0.09) -> NSColor { ink.withAlphaComponent(a) }

    /// Text font of the current skin (sizes are given in pixel-font units).
    static func pixel(_ size: CGFloat) -> NSFont {
        switch skin.face {
        case .pixel:
            return NSFont(name: "PressStart2P-Regular", size: size) ?? .monospacedSystemFont(ofSize: size, weight: .bold)
        case .mono:
            return .monospacedSystemFont(ofSize: size + 2, weight: .semibold)
        case .sans:
            return .systemFont(ofSize: size + 3, weight: .semibold)
        }
    }
    static func seg(_ size: CGFloat) -> NSFont {
        NSFont(name: "DSEG7Classic-Bold", size: size) ?? .monospacedDigitSystemFont(ofSize: size, weight: .bold)
    }

    static func registerFonts() {
        for name in ["PressStart2P-Regular", "DSEG7Classic-Bold"] {
            if let url = Bundle.main.url(forResource: name, withExtension: "ttf") {
                CTFontManagerRegisterFontsForURL(url as CFURL, .process, nil)
            }
        }
    }

    /// 7×7 dot-matrix icons.
    static let icons: [PetState: [String]] = [
        .attention: ["...#...", "..###..", ".#####.", ".#####.", ".#####.", "#######", "...#..."],
        .error:     ["#.....#", ".#...#.", "..#.#..", "...#...", "..#.#..", ".#...#.", "#.....#"],
        .done:      [".......", "......#", ".....##", "#...##.", "##.##..", ".###...", "..#...."],
        .working:   ["#######", ".#####.", "..###..", "...#...", "..#.#..", ".#...#.", "#######"],
        .idle:      [".......", ".......", ".......", "...#...", ".......", ".......", "......."],
        .offline:   [".......", ".......", ".......", "#######", ".......", ".......", "......."],
    ]

    /// Faded "cheap two-colour screen" green for the all-quiet state; a bit lighter on dark glass.
    static var quiet: NSColor {
        let g = screen.usingColorSpace(.sRGB)
        let luma = g.map { ($0.redComponent + $0.greenComponent + $0.blueComponent) / 3 } ?? 1
        return luma < 0.5 ? rgb(116, 146, 102) : rgb(72, 102, 62)
    }

    static func drawIcon(_ state: PetState, at p: NSPoint, cell: CGFloat = 2, dim: Bool = false,
                         tint: NSColor? = nil) {
        guard let rows = icons[state] else { return }
        for (y, row) in rows.enumerated() {
            for (x, c) in row.enumerated() {
                let on = c == "#" && !dim
                (on ? (tint ?? mark(state)) : unlit(0.1)).setFill()
                NSRect(x: p.x + CGFloat(x) * cell, y: p.y + CGFloat(y) * cell,
                       width: cell - 0.4, height: cell - 0.4).fill()
            }
        }
    }
}

func agoLCD(_ d: Date) -> String {
    let s = max(0, Int(Date().timeIntervalSince(d)))
    if s < 60 { return "NOW" }
    if s < 3600 { return "\(s / 60)M" }
    if s < 86400 { return "\(s / 3600)H" }
    return "\(s / 86400)D"
}

final class BoardView: NSView {
    struct Section {
        let title: String
        let state: PetState
        let items: [ThreadInfo]
    }

    var sections: [Section] = []
    var counts: [(state: PetState, count: Int)] = []
    var note: String?
    var compact = false
    var bezelColor: NSColor = LCD.bezel
    enum Style { case lcd, classic }
    /// .classic = the plain card with coloured dots (follows macOS light/dark)
    var style: Style = .lcd
    /// Whole-panel zoom; everything is drawn at 1x and scaled.
    var scale: CGFloat = 1
    var onResize: ((CGFloat) -> Void)?
    var onResizeEnd: (() -> Void)?
    static let minScale: CGFloat = 0.6
    static let maxScale: CGFloat = 2.0

    var onRowClick: ((ThreadInfo) -> Void)?
    var onMenu: ((NSPoint) -> Void)?
    var onToggleCompact: (() -> Void)?
    var onMoved: (() -> Void)?

    static let width: CGFloat = 340
    static let bezel: CGFloat = 2
    static let pad: CGFloat = 12
    static let headerH: CGFloat = 18
    static let noteH: CGFloat = 16
    static let countersH: CGFloat = 64
    static let rowH: CGFloat = 26
    static let maxRows = 10

    private var rowHits: [(rect: NSRect, item: ThreadInfo)] = []
    private var headerRect = NSRect.zero
    private var menuRect = NSRect.zero
    private var hoverId: String?
    private var dragStart: NSPoint?
    private var dragged = false
    private var gripRect = NSRect.zero
    private var resizing = false
    private var resizeStartScale: CGFloat = 1
    private var resizeStartX: CGFloat = 0

    /// Mouse point in the 1x layout coordinates used for drawing and hit tests.
    private func layoutPoint(_ event: NSEvent) -> NSPoint {
        let p = convert(event.locationInWindow, from: nil)
        return NSPoint(x: p.x / scale, y: p.y / scale)
    }

    override var isFlipped: Bool { true }
    override func acceptsFirstMouse(for event: NSEvent?) -> Bool { true }

    private var allRows: [ThreadInfo] { sections.flatMap { $0.items } }

    /// Rows in display order; a spawned chat sits right under the chat that started it.
    private var displayRows: [(item: ThreadInfo, depth: Int)] { BoardView.nested(allRows) }

    /// A spawned chat goes right under the chat that started it (when both are in `rows`).
    static func nested(_ rows: [ThreadInfo]) -> [(item: ThreadInfo, depth: Int)] {
        let ids = Set(rows.map(\.id))
        var children: [String: [ThreadInfo]] = [:]
        var top: [ThreadInfo] = []
        for r in rows {
            if !r.parent.isEmpty, r.parent != r.id, ids.contains(r.parent) {
                children[r.parent, default: []].append(r)
            } else {
                top.append(r)
            }
        }
        var out: [(item: ThreadInfo, depth: Int)] = []
        var seen = Set<String>()
        func add(_ t: ThreadInfo, _ depth: Int) {
            guard !seen.contains(t.id) else { return }
            seen.insert(t.id)
            out.append((item: t, depth: depth))
            for c in children[t.id] ?? [] { add(c, min(depth + 1, 3)) }
        }
        for t in top { add(t, 0) }
        for r in rows where !seen.contains(r.id) { add(r, 0) }   // parent cycles: show flat
        return out
    }

    func contentHeight() -> CGFloat { ceil(layoutHeight() * scale) }

    private func layoutHeight() -> CGFloat {
        if style == .classic { return classicHeight() }
        var h = BoardView.bezel + BoardView.pad + BoardView.headerH
        if note != nil { h += BoardView.noteH }
        h += 6 + 2 + BoardView.countersH + 2
        if !compact {
            let n = allRows.count
            let shown = min(n, BoardView.maxRows)
            h += 8 + CGFloat(max(shown, 1)) * BoardView.rowH
            if n > BoardView.maxRows { h += BoardView.rowH }
        }
        return ceil(h + BoardView.pad + BoardView.bezel)
    }

    private func rightText(_ item: ThreadInfo, depth: Int = 0) -> String {
        switch item.state {
        case .attention:
            return item.detail.contains("reply") ? "REPLY" : "APPROVE"
        case .done, .error:
            if let f = item.finishedAt, let d = parseISO(f) { return agoLCD(d) }
            return ""
        default:
            // a child row sits under its parent — the project is already obvious
            return depth > 0 ? "" : String(item.project.uppercased().prefix(8))
        }
    }

    private func line(_ y: CGFloat, _ x0: CGFloat, _ w: CGFloat) {
        (LCD.skin.rule < 2 ? LCD.ghost(0.35) : LCD.ink).setFill()
        NSRect(x: x0, y: y, width: w, height: LCD.skin.rule).fill()
    }

    /// One big two-digit counter in the current skin.
    private func drawCounter(_ n: Int, state: PetState, cx: CGFloat, top: CGFloat) {
        let text = String(format: "%02d", min(n, 99))
        let color = n > 0 ? LCD.mark(state) : LCD.ghost(0.18)
        switch LCD.skin.digits {
        case .dots:
            LCD.drawDotNumber(text, centerX: cx, top: top + 2, color: color)
        case .seg:
            let f = LCD.seg(30)
            let ga: [NSAttributedString.Key: Any] = [.font: f, .foregroundColor: LCD.unlit(0.08)]
            let gs = ("88" as NSString).size(withAttributes: ga)
            let p = NSPoint(x: cx - gs.width / 2, y: top)
            ("88" as NSString).draw(at: p, withAttributes: ga)
            (text as NSString).draw(at: p, withAttributes: [.font: f, .foregroundColor: color])
        case .mono, .heavy:
            let f: NSFont = LCD.skin.digits == .mono
                ? .monospacedSystemFont(ofSize: 30, weight: .bold)
                : .monospacedDigitSystemFont(ofSize: 32, weight: .black)
            let a: [NSAttributedString.Key: Any] = [.font: f, .foregroundColor: color]
            let ts = (text as NSString).size(withAttributes: a)
            if LCD.skin.flap {
                let pw = ts.width / 2 + 6, ph: CGFloat = 36
                for (i, ch) in text.enumerated() {
                    let r = NSRect(x: cx - pw - 1 + CGFloat(i) * (pw + 2), y: top - 3, width: pw, height: ph)
                    (LCD.skin.flapColor ?? LCD.ghost(0.2)).setFill()
                    NSBezierPath(roundedRect: r, xRadius: 3, yRadius: 3).fill()
                    let cs = (String(ch) as NSString).size(withAttributes: a)
                    (String(ch) as NSString).draw(at: NSPoint(x: r.midX - cs.width / 2, y: r.midY - cs.height / 2),
                                                  withAttributes: a)
                    LCD.screen.setFill()
                    NSRect(x: r.minX, y: r.midY - 0.5, width: r.width, height: 1).fill()   // the flap split
                }
            } else {
                (text as NSString).draw(at: NSPoint(x: cx - ts.width / 2, y: top - 4), withAttributes: a)
            }
        }
    }

    override func draw(_ dirtyRect: NSRect) {
        rowHits = []
        NSColor.clear.set()
        bounds.fill(using: .copy)
        guard let ctx = NSGraphicsContext.current?.cgContext else { return }
        ctx.saveGState()
        defer { ctx.restoreGState() }
        ctx.scaleBy(x: scale, y: scale)
        let b = NSRect(x: 0, y: 0, width: bounds.width / scale, height: bounds.height / scale)
        if style == .classic { drawClassic(b); return }

        // device bezel + LCD glass
        bezelColor.setFill()
        NSBezierPath(roundedRect: b, xRadius: 8, yRadius: 8).fill()
        let screen = b.insetBy(dx: BoardView.bezel, dy: BoardView.bezel)
        LCD.screen.setFill()
        let glass = NSBezierPath(roundedRect: screen, xRadius: 6, yRadius: 6)
        glass.fill()
        if bezelColor != LCD.screen {   // a thin edge so light frames still read as a screen
            LCD.ghost(0.25).setStroke()
            glass.lineWidth = 1
            glass.stroke()
        }

        // resize grip: three dots in the bottom-right corner
        gripRect = NSRect(x: screen.maxX - 16, y: screen.maxY - 16, width: 16, height: 16)
        LCD.ghost(0.4).setFill()
        for (dx, dy) in [(10, 10), (6, 10), (10, 6)] {
            NSRect(x: gripRect.minX + CGFloat(dx) - 2, y: gripRect.minY + CGFloat(dy) - 2, width: 2, height: 2).fill()
        }

        let x0 = screen.minX + BoardView.pad
        let cw = screen.width - 2 * BoardView.pad
        var y = screen.minY + BoardView.pad

        let ink: [NSAttributedString.Key: Any] = [.font: LCD.pixel(10), .foregroundColor: LCD.ink]
        let small: [NSAttributedString.Key: Any] = [.font: LCD.pixel(8), .foregroundColor: LCD.ink]
        let smallDim: [NSAttributedString.Key: Any] = [.font: LCD.pixel(8), .foregroundColor: LCD.ghost(0.25)]

        // ── header ──
        headerRect = NSRect(x: 0, y: 0, width: b.width, height: y + BoardView.headerH)
        ("T3 CODE" as NSString).draw(at: NSPoint(x: x0, y: y + 3), withAttributes: ink)
        menuRect = NSRect(x: x0 + cw - 24, y: y - 2, width: 24, height: 20)
        if hoverId == "__menu" {
            LCD.ghost(0.12).setFill()
            NSRect(x: menuRect.minX, y: menuRect.minY, width: menuRect.width, height: menuRect.height).fill()
        }
        LCD.ink.setFill()
        for i in 0..<3 {
            NSRect(x: menuRect.minX + 4 + CGFloat(i) * 6, y: menuRect.midY - 2, width: 4, height: 4).fill()
        }
        y += BoardView.headerH
        if let note = note {
            (note as NSString).draw(at: NSPoint(x: x0, y: y + 2), withAttributes: small)
            y += BoardView.noteH
        }
        y += 6
        line(y, x0, cw)
        y += 2

        // ── seven-segment counters ──
        let labels: [PetState: String] = [.attention: "WAIT", .error: "ERR", .done: "DONE", .working: "WORK"]
        let colW = cw / CGFloat(max(counts.count, 1))
        for (i, c) in counts.enumerated() {
            let cx = x0 + colW * CGFloat(i) + colW / 2
            let lit = c.count > 0
            drawCounter(c.count, state: c.state, cx: cx, top: y + 10)
            let label = (labels[c.state] ?? "") as NSString
            let la = lit ? small : smallDim
            let ls = label.size(withAttributes: la)
            label.draw(at: NSPoint(x: cx - ls.width / 2, y: y + BoardView.countersH - 14), withAttributes: la)
        }
        y += BoardView.countersH
        line(y, x0, cw)
        y += 2
        if compact { return }

        // ── thread list ──
        y += 8
        let rows = displayRows
        if rows.isEmpty {
            LCD.drawIcon(.done, at: NSPoint(x: x0, y: y + 6), tint: LCD.quiet)
            LCD.drawDotText("ALL QUIET", at: NSPoint(x: x0 + 22, y: y + 8), pitch: 1.4, dot: 1.15, color: LCD.quiet)
            return
        }
        let truncate = NSMutableParagraphStyle()
        truncate.lineBreakMode = .byTruncatingTail
        var titleAttrs = ink
        titleAttrs[.paragraphStyle] = truncate

        for (item, depth) in rows.prefix(BoardView.maxRows) {
            let r = NSRect(x: x0 - 4, y: y, width: cw + 8, height: BoardView.rowH)
            let ix = x0 + CGFloat(depth) * 14          // icon x for this nesting level
            rowHits.append((rect: r, item: item))
            if hoverId == item.id {
                LCD.ghost(0.12).setFill()
                r.fill()
            }
            if depth > 0 {
                // └ connector from the parent's icon
                let lx = ix - 14 + 6                    // under the middle of the parent's icon
                LCD.ink.setFill()
                NSRect(x: lx, y: y - 6, width: 2, height: 19).fill()
                NSRect(x: lx, y: y + 12, width: ix - lx - 2, height: 2).fill()
            }
            LCD.drawIcon(item.state, at: NSPoint(x: ix, y: y + 6))
            let right = rightText(item, depth: depth) as NSString
            let rs = right.size(withAttributes: small)
            right.draw(at: NSPoint(x: x0 + cw - rs.width, y: y + LCD.smallDY), withAttributes: small)
            let titleRect = NSRect(x: ix + 22, y: y + LCD.titleDY, width: x0 + cw - (ix + 22) - rs.width - 10, height: 18)
            (item.title as NSString).draw(with: titleRect,
                                          options: [.usesLineFragmentOrigin, .truncatesLastVisibleLine],
                                          attributes: titleAttrs)
            y += BoardView.rowH
        }
        if rows.count > BoardView.maxRows {
            ("+\(rows.count - BoardView.maxRows) MORE" as NSString)
                .draw(at: NSPoint(x: x0 + 22, y: y + 9), withAttributes: small)
        }
    }

    // MARK: classic card style

    static let cPad: CGFloat = 12
    static let cHeaderH: CGFloat = 26
    static let cNoteH: CGFloat = 18
    static let cSectionGap: CGFloat = 8
    static let cSectionH: CGFloat = 22
    static let cRowH: CGFloat = 24
    static let cMaxRows = 6

    private func classicHeight() -> CGFloat {
        var h = BoardView.cPad + BoardView.cHeaderH
        if note != nil { h += BoardView.cNoteH }
        if !compact {
            if sections.isEmpty { h += BoardView.cSectionGap + BoardView.cRowH }
            for s in sections {
                h += BoardView.cSectionGap + BoardView.cSectionH
                h += CGFloat(min(s.items.count, BoardView.cMaxRows)) * BoardView.cRowH
                if s.items.count > BoardView.cMaxRows { h += BoardView.cRowH }
            }
        }
        return ceil(h + BoardView.cPad - 2)
    }

    private func classicRightText(_ item: ThreadInfo, depth: Int = 0) -> String {
        var parts: [String] = []
        let showProject = depth == 0 && !item.project.isEmpty
        switch item.state {
        case .attention:
            parts.append(item.detail.replacingOccurrences(of: "awaiting ", with: ""))
        case .done, .error:
            if showProject { parts.append(item.project) }
            if let f = item.finishedAt, let d = parseISO(f) { parts.append(agoShort(d)) }
        default:
            if showProject { parts.append(item.project) }
        }
        return parts.joined(separator: " · ")
    }

    private func drawClassic(_ b: NSRect) {
        let W = b.width
        let pad = BoardView.cPad
        var y = pad
        let secondary = NSColor.secondaryLabelColor
        let truncate = NSMutableParagraphStyle()
        truncate.lineBreakMode = .byTruncatingTail

        let card = NSBezierPath(roundedRect: b.insetBy(dx: 0.5, dy: 0.5), xRadius: 12, yRadius: 12)
        NSColor.windowBackgroundColor.setFill()
        card.fill()
        NSColor.separatorColor.setStroke()
        card.lineWidth = 1
        card.stroke()

        // resize grip
        gripRect = NSRect(x: b.maxX - 18, y: b.maxY - 18, width: 16, height: 16)
        NSColor.tertiaryLabelColor.setFill()
        for (dx, dy) in [(10, 10), (6, 10), (10, 6)] {
            NSRect(x: gripRect.minX + CGFloat(dx) - 2, y: gripRect.minY + CGFloat(dy) - 2, width: 2, height: 2).fill()
        }

        // header
        headerRect = NSRect(x: 0, y: 0, width: W, height: pad + BoardView.cHeaderH)
        ("T3 Code" as NSString).draw(at: NSPoint(x: pad, y: y + 4), withAttributes: [
            .font: NSFont.systemFont(ofSize: 13, weight: .bold), .foregroundColor: NSColor.labelColor])
        menuRect = NSRect(x: W - pad - 22, y: y + 2, width: 22, height: 22)
        if hoverId == "__menu" {
            NSColor.labelColor.withAlphaComponent(0.1).setFill()
            NSBezierPath(roundedRect: menuRect, xRadius: 6, yRadius: 6).fill()
        }
        let dotsAttrs: [NSAttributedString.Key: Any] = [
            .font: NSFont.systemFont(ofSize: 15, weight: .bold), .foregroundColor: secondary]
        let ds = ("⋯" as NSString).size(withAttributes: dotsAttrs)
        ("⋯" as NSString).draw(at: NSPoint(x: menuRect.midX - ds.width / 2, y: menuRect.midY - ds.height / 2),
                               withAttributes: dotsAttrs)

        var x = menuRect.minX - 6
        let chipAttrs: [NSAttributedString.Key: Any] = [
            .font: NSFont.monospacedDigitSystemFont(ofSize: 12, weight: .bold), .foregroundColor: NSColor.white]
        for c in counts.reversed() where c.count > 0 {
            let label = "\(c.count)" as NSString
            let sz = label.size(withAttributes: chipAttrs)
            let w = max(24, sz.width + 14)
            x -= w
            let r = NSRect(x: x, y: y + 3, width: w, height: 20)
            c.state.color.setFill()
            NSBezierPath(roundedRect: r, xRadius: 10, yRadius: 10).fill()
            label.draw(at: NSPoint(x: r.midX - sz.width / 2, y: r.midY - sz.height / 2), withAttributes: chipAttrs)
            x -= 5
        }
        y += BoardView.cHeaderH

        let noteAttrs: [NSAttributedString.Key: Any] = [.font: NSFont.systemFont(ofSize: 11), .foregroundColor: secondary]
        if let note = note {
            (note as NSString).draw(at: NSPoint(x: pad, y: y), withAttributes: noteAttrs)
            y += BoardView.cNoteH
        }
        if compact { return }

        if sections.isEmpty {
            y += BoardView.cSectionGap
            ("All quiet — nothing running" as NSString).draw(at: NSPoint(x: pad, y: y + 4), withAttributes: [
                .font: NSFont.systemFont(ofSize: 12), .foregroundColor: secondary])
            return
        }

        let sectionAttrs: [NSAttributedString.Key: Any] = [
            .font: NSFont.systemFont(ofSize: 10.5, weight: .semibold), .foregroundColor: secondary, .kern: 0.6]
        let rowTitleAttrs: [NSAttributedString.Key: Any] = [
            .font: NSFont.systemFont(ofSize: 12.5, weight: .medium),
            .foregroundColor: NSColor.labelColor, .paragraphStyle: truncate]
        let rightAttrs: [NSAttributedString.Key: Any] = [
            .font: NSFont.systemFont(ofSize: 11), .foregroundColor: secondary, .paragraphStyle: truncate]

        for s in sections {
            y += BoardView.cSectionGap
            s.state.color.setFill()
            NSBezierPath(ovalIn: NSRect(x: pad, y: y + 7, width: 8, height: 8)).fill()
            ("\(s.title.uppercased())  \(s.items.count)" as NSString)
                .draw(at: NSPoint(x: pad + 14, y: y + 4), withAttributes: sectionAttrs)
            y += BoardView.cSectionH

            for (item, depth) in BoardView.nested(s.items).prefix(BoardView.cMaxRows) {
                let r = NSRect(x: pad - 6, y: y, width: W - 2 * pad + 12, height: BoardView.cRowH)
                rowHits.append((rect: r, item: item))
                if hoverId == item.id {
                    NSColor.labelColor.withAlphaComponent(0.08).setFill()
                    NSBezierPath(roundedRect: r, xRadius: 6, yRadius: 6).fill()
                }
                let dx = pad + 1 + CGFloat(depth) * 14
                if depth > 0 {
                    let lx = dx - 14 + 2
                    NSColor.tertiaryLabelColor.setFill()
                    NSRect(x: lx, y: y - 6, width: 1.5, height: 18).fill()
                    NSRect(x: lx, y: y + 11.5, width: dx - lx - 2, height: 1.5).fill()
                }
                item.state.color.setFill()
                NSBezierPath(ovalIn: NSRect(x: dx, y: y + 9, width: 6, height: 6)).fill()

                let right = classicRightText(item, depth: depth) as NSString
                let rightW = min(right.size(withAttributes: rightAttrs).width, 120)
                right.draw(with: NSRect(x: W - pad - rightW, y: y + 5, width: rightW, height: 15),
                           options: [.usesLineFragmentOrigin, .truncatesLastVisibleLine], attributes: rightAttrs)
                let tx = dx + 13
                (item.title as NSString).draw(with: NSRect(x: tx, y: y + 4, width: W - pad - rightW - 10 - tx, height: 17),
                                              options: [.usesLineFragmentOrigin, .truncatesLastVisibleLine],
                                              attributes: rowTitleAttrs)
                y += BoardView.cRowH
            }
            if s.items.count > BoardView.cMaxRows {
                ("\(s.items.count - BoardView.cMaxRows) more…" as NSString)
                    .draw(at: NSPoint(x: pad + 14, y: y + 4), withAttributes: noteAttrs)
                y += BoardView.cRowH
            }
        }
    }

    // MARK: hover

    override func updateTrackingAreas() {
        super.updateTrackingAreas()
        for a in trackingAreas { removeTrackingArea(a) }
        addTrackingArea(NSTrackingArea(rect: .zero,
                                       options: [.mouseMoved, .mouseEnteredAndExited, .activeAlways, .inVisibleRect],
                                       owner: self, userInfo: nil))
    }

    override func mouseMoved(with event: NSEvent) {
        let p = layoutPoint(event)
        let id = menuRect.contains(p) ? "__menu" : rowHits.first(where: { $0.rect.contains(p) })?.item.id
        if id != hoverId { hoverId = id; needsDisplay = true }
    }

    override func mouseExited(with event: NSEvent) {
        hoverId = nil
        needsDisplay = true
    }

    // MARK: click / drag

    override func mouseDown(with event: NSEvent) {
        dragStart = NSEvent.mouseLocation
        dragged = false
        resizing = gripRect.contains(layoutPoint(event))
        resizeStartScale = scale
        resizeStartX = NSEvent.mouseLocation.x
    }

    override func mouseDragged(with event: NSEvent) {
        if resizing {
            let startW = BoardView.width * resizeStartScale
            let dx = NSEvent.mouseLocation.x - resizeStartX
            let s = min(BoardView.maxScale, max(BoardView.minScale, resizeStartScale * (startW + dx) / startW))
            onResize?(s)
            return
        }
        guard let start = dragStart, let win = window else { return }
        let p = NSEvent.mouseLocation
        let d = NSPoint(x: p.x - start.x, y: p.y - start.y)
        if !dragged && hypot(d.x, d.y) < 3 { return }
        dragged = true
        var o = win.frame.origin
        o.x += d.x; o.y += d.y
        win.setFrameOrigin(o)
        dragStart = p
    }

    override func mouseUp(with event: NSEvent) {
        defer { dragStart = nil; resizing = false }
        if resizing { onResizeEnd?(); return }
        if dragged { onMoved?(); return }
        let p = layoutPoint(event)
        if menuRect.contains(p) {
            onMenu?(NSPoint(x: menuRect.minX * scale, y: (menuRect.maxY + 4) * scale))
        } else if let hit = rowHits.first(where: { $0.rect.contains(p) }) {
            onRowClick?(hit.item)
        } else if headerRect.contains(p) {
            onToggleCompact?()
        }
    }

    override func rightMouseDown(with event: NSEvent) {
        onMenu?(convert(event.locationInWindow, from: nil))
    }
}

// MARK: - App

final class AppDelegate: NSObject, NSApplicationDelegate {
    var panel: NSPanel!
    var board: BoardView!
    let store = T3Store()
    var remote: RemoteSnapshot?
    var threads: [ThreadInfo] = []
    var prevStates: [String: PetState] = [:]
    var firstPoll = true
    var pollTimer: Timer?

    /// A heartbeat comes over SSH every 20 s; no data for longer than this = connection lost.
    let remoteStaleAfter: TimeInterval = 90

    let defaults = UserDefaults.standard
    var soundOn: Bool {
        get { defaults.object(forKey: "sound") as? Bool ?? true }
        set { defaults.set(newValue, forKey: "sound") }
    }
    var compactOn: Bool {
        get { defaults.bool(forKey: "compact") }
        set { defaults.set(newValue, forKey: "compact") }
    }
    /// One-time copy of settings from the app's old name (T3Pet, bundle id local.t3pet).
    func migrateFromT3Pet() {
        guard !defaults.bool(forKey: "migratedFromT3Pet") else { return }
        if let old = UserDefaults(suiteName: "local.t3pet") {
            for k in ["sshHost", "lcdTheme", "bezel", "scale", "boardTopLeft", "compact", "sound", "trayOnly", "ackAt"] {
                if defaults.object(forKey: k) == nil, let v = old.object(forKey: k) { defaults.set(v, forKey: k) }
            }
            if defaults.string(forKey: "sshHost") == nil, old.string(forKey: "remoteTopic") != nil {
                defaults.set("server", forKey: "sshHost")   // it used the ntfy bridge before; SSH replaced it
            }
        }
        defaults.set(true, forKey: "migratedFromT3Pet")
    }

    // MARK: autostart (a LaunchAgent that opens the app at login)

    var agentPath: String { NSHomeDirectory() + "/Library/LaunchAgents/local.t3board.plist" }
    var autostartOn: Bool { FileManager.default.fileExists(atPath: agentPath) }

    @objc func toggleAutostart() {
        if autostartOn {
            try? FileManager.default.removeItem(atPath: agentPath)
            return
        }
        let plist: [String: Any] = [
            "Label": "local.t3board",
            "ProgramArguments": ["/usr/bin/open", "-a", Bundle.main.bundlePath],
            "RunAtLoad": true,
        ]
        let dir = (agentPath as NSString).deletingLastPathComponent
        try? FileManager.default.createDirectory(atPath: dir, withIntermediateDirectories: true)
        if let data = try? PropertyListSerialization.data(fromPropertyList: plist, format: .xml, options: 0) {
            try? data.write(to: URL(fileURLWithPath: agentPath))
        }
    }

    var lcdTheme: String {
        get { defaults.string(forKey: "lcdTheme") ?? "light" }
        set { defaults.set(newValue, forKey: "lcdTheme") }
    }

    @objc func pickLCDTheme(_ sender: NSMenuItem) {
        lcdTheme = sender.representedObject as? String ?? "light"
        applyLCDTheme()
        relayout()
    }

    func applyLCDTheme() {
        board.style = lcdTheme == "classic" ? .classic : .lcd
        LCD.applyTheme(lcdTheme)
        board.bezelColor = LCD.bezelColor(bezelKey)   // "no frame" follows the glass colour
        board.needsDisplay = true
    }

    var bezelKey: String {
        get { defaults.string(forKey: "bezel") ?? "gray" }
        set { defaults.set(newValue, forKey: "bezel") }
    }

    @objc func pickBezel(_ sender: NSMenuItem) {
        bezelKey = sender.representedObject as? String ?? "gray"
        board.bezelColor = LCD.bezelColor(bezelKey)
        board.needsDisplay = true
    }

    var scaleSetting: CGFloat {
        get { CGFloat(defaults.object(forKey: "scale") as? Double ?? 1) }
        set { defaults.set(Double(newValue), forKey: "scale") }
    }
    var trayOnly: Bool {
        get { defaults.bool(forKey: "trayOnly") }
        set { defaults.set(newValue, forKey: "trayOnly") }
    }
    var statusItem: NSStatusItem!
    var flashNote: String?
    var flashUntil = Date.distantPast

    func setScale(_ s: CGFloat) {
        board.scale = s
        relayout()
        board.needsDisplay = true
    }

    @objc func pickScale(_ sender: NSMenuItem) {
        let s = CGFloat(sender.representedObject as? Double ?? 1)
        scaleSetting = s
        setScale(s)
    }

    /// Hide the panel while T3 Code itself is the frontmost app (statuses are visible there anyway).
    var hideOverT3: Bool {
        get { defaults.object(forKey: "hideOverT3") as? Bool ?? true }
        set { defaults.set(newValue, forKey: "hideOverT3") }
    }
    var t3Active = false

    static func isT3(_ app: NSRunningApplication?) -> Bool {
        (app?.localizedName ?? "").hasPrefix("T3 Code")
    }

    func updateVisibility() {
        if !trayOnly && !(hideOverT3 && t3Active) { panel.orderFrontRegardless() } else { panel.orderOut(nil) }
    }

    @objc func toggleHideOverT3() {
        hideOverT3.toggle()
        updateVisibility()
    }

    /// Tray click: show if hidden (even over T3 Code, until the next app switch), hide if shown.
    @objc func toggleTray() {
        if panel.isVisible {
            trayOnly = true
            panel.orderOut(nil)
        } else {
            trayOnly = false
            panel.orderFrontRegardless()
        }
    }

    @objc func statusClicked(_ sender: Any?) {
        let isRight = NSApp.currentEvent?.type == .rightMouseUp
            || NSApp.currentEvent?.modifierFlags.contains(.control) == true
        if isRight {
            statusItem.menu = buildMenu()
            statusItem.button?.performClick(nil)
            statusItem.menu = nil
        } else {
            toggleTray()
        }
    }

    func updateStatusItem(attention: Int, errors: Int, done: Int, working: Int) {
        // always "in work" and "done"; waiting / errors only when there are any
        var parts = ["⧗\(working)", "✓\(done)"]
        if errors > 0 { parts.insert("×\(errors)", at: 0) }
        if attention > 0 { parts.insert("!\(attention)", at: 0) }
        let text = parts.joined(separator: " ")
        statusItem.button?.attributedTitle = NSAttributedString(string: text, attributes: [
            .font: NSFont.monospacedDigitSystemFont(ofSize: 12, weight: .semibold)])
    }

    var ackAt: String {
        get { defaults.string(forKey: "ackAt") ?? "" }
        set { defaults.set(newValue, forKey: "ackAt") }
    }

    func applicationDidFinishLaunching(_ note: Notification) {
        LCD.registerFonts()
        migrateFromT3Pet()
        signal(SIGPIPE, SIG_IGN)   // writing to a dead ssh must not kill the app
        let w = BoardView.width
        panel = NSPanel(contentRect: NSRect(x: 0, y: 0, width: w, height: 120),
                        styleMask: [.borderless, .nonactivatingPanel],
                        backing: .buffered, defer: false)
        panel.isOpaque = false
        panel.backgroundColor = .clear
        panel.hasShadow = true
        panel.level = .statusBar
        panel.collectionBehavior = [.canJoinAllSpaces, .fullScreenAuxiliary, .stationary, .ignoresCycle]
        panel.hidesOnDeactivate = false
        panel.isMovable = false
        panel.acceptsMouseMovedEvents = true

        board = BoardView(frame: NSRect(x: 0, y: 0, width: w, height: 120))
        board.autoresizingMask = [.width, .height]
        board.compact = compactOn
        board.scale = scaleSetting
        applyLCDTheme()
        board.onResize = { [weak self] s in self?.setScale(s) }
        board.onResizeEnd = { [weak self] in
            guard let self = self else { return }
            self.scaleSetting = self.board.scale
        }
        board.onRowClick = { [weak self] item in self?.openThread(item) }
        board.onMenu = { [weak self] p in self?.showMenu(at: p) }
        board.onToggleCompact = { [weak self] in self?.toggleCompact() }
        board.onMoved = { [weak self] in self?.saveOrigin() }
        panel.contentView = board

        if let s = defaults.string(forKey: "boardTopLeft") {
            let p = NSPointFromString(s)
            panel.setFrameTopLeftPoint(p)
        } else if let vf = NSScreen.main?.visibleFrame {
            panel.setFrameTopLeftPoint(NSPoint(x: vf.maxX - w - 16, y: vf.maxY - 16))
        }
        t3Active = AppDelegate.isT3(NSWorkspace.shared.frontmostApplication)
        updateVisibility()
        NSWorkspace.shared.notificationCenter.addObserver(
            forName: NSWorkspace.didActivateApplicationNotification, object: nil, queue: .main
        ) { [weak self] note in
            guard let self = self else { return }
            let app = note.userInfo?[NSWorkspace.applicationUserInfoKey] as? NSRunningApplication
            self.t3Active = AppDelegate.isT3(app)
            self.updateVisibility()
        }

        statusItem = NSStatusBar.system.statusItem(withLength: NSStatusItem.variableLength)
        statusItem.button?.target = self
        statusItem.button?.action = #selector(statusClicked(_:))
        statusItem.button?.sendAction(on: [.leftMouseUp, .rightMouseUp])
        updateStatusItem(attention: 0, errors: 0, done: 0, working: 0)

        startBridgeIfConfigured()
        poll()
        pollTimer = Timer.scheduledTimer(withTimeInterval: 1.5, repeats: true) { [weak self] _ in self?.poll() }
        RunLoop.main.add(pollTimer!, forMode: .common)
    }

    func saveOrigin() {
        let f = panel.frame
        defaults.set(NSStringFromPoint(NSPoint(x: f.minX, y: f.maxY)), forKey: "boardTopLeft")
    }

    // MARK: remote config


    var sshHost: String? {
        get { defaults.string(forKey: "sshHost") }
        set { defaults.set(newValue, forKey: "sshHost") }
    }
    var ssh: SSHSource?
    var remoteConfigured: Bool { sshHost != nil }

    func startBridgeIfConfigured() {
        ssh?.stop()
        ssh = nil
        if let host = sshHost {
            guard let path = Bundle.main.path(forResource: "bridge", ofType: "py"),
                  let script = FileManager.default.contents(atPath: path) else { return }
            let src = SSHSource(host: host, script: script)
            src.onSnapshot = { [weak self] snap in
                self?.remote = snap
                self?.poll()
            }
            src.start()
            ssh = src
        }
    }

    var remoteFresh: Bool {
        guard let r = remote else { return false }
        return Date().timeIntervalSince(r.receivedAt) < remoteStaleAfter
    }

    // MARK: polling

    func poll() {
        let ack = ackAt
        let localAlive = store.serverAlive()
        let local = store.fetch() ?? []
        let remoteThreads = remoteFresh ? (remote?.threads ?? []) : []

        var list = (remoteThreads + local).map { applyAck($0, ack) }
        list.sort { $0.updatedAt > $1.updatedAt }
        threads = list

        let haveSource = remoteFresh || localAlive

        // sounds on transitions of threads we already knew
        var newStates: [String: PetState] = [:]
        for t in list { newStates[t.id] = t.state }
        if !firstPoll && soundOn {
            var playAttention = false, playDone = false, playError = false
            for t in list where prevStates[t.id] != nil && prevStates[t.id] != t.state {
                switch t.state {
                case .attention: playAttention = true
                case .done: playDone = true
                case .error: playError = true
                default: break
                }
            }
            if playAttention { NSSound(named: "Funk")?.play() }
            else if playError { NSSound(named: "Basso")?.play() }
            else if playDone { NSSound(named: "Glass")?.play() }
        }
        prevStates = newStates
        firstPoll = false

        let attention = list.filter { $0.state == .attention }
        let errors = list.filter { $0.state == .error }
        let done = list.filter { $0.state == .done }
        let working = list.filter { $0.state == .working }

        var sections: [BoardView.Section] = []
        if !attention.isEmpty { sections.append(.init(title: "Needs you", state: .attention, items: attention)) }
        if !errors.isEmpty { sections.append(.init(title: "Error", state: .error, items: errors)) }
        if !done.isEmpty { sections.append(.init(title: "Done", state: .done, items: done)) }
        if !working.isEmpty { sections.append(.init(title: "Working", state: .working, items: working)) }
        board.sections = sections
        board.needsDisplay = true   // redraw on every poll: new data and "5M"-style ages
        board.counts = [(state: .attention, count: attention.count), (state: .error, count: errors.count),
                        (state: .done, count: done.count), (state: .working, count: working.count)]

        updateStatusItem(attention: attention.count, errors: errors.count,
                         done: done.count, working: working.count)

        if Date() < flashUntil, let f = flashNote {
            board.note = f
        } else if remoteConfigured && !remoteFresh {
            board.note = remote == nil ? "WAITING FOR SERVER..." : "SERVER SILENT \(agoShort(remote!.receivedAt).uppercased())"
        } else if !haveSource {
            board.note = "T3 NOT RUNNING"
        } else {
            board.note = nil
        }
        relayout()
    }

    func relayout() {
        let h = board.contentHeight()
        let w = ceil(BoardView.width * board.scale)
        var f = panel.frame
        guard abs(f.height - h) > 0.5 || abs(f.width - w) > 0.5 else { return }
        let top = f.maxY
        f.size = NSSize(width: w, height: h)
        f.origin.y = top - h      // keep the top edge in place; grow downward
        panel.setFrame(f, display: true)
        panel.invalidateShadow()
    }

    // MARK: menu

    func agoText(_ d: Date) -> String {
        let s = Int(Date().timeIntervalSince(d))
        if s < 60 { return "just now" }
        if s < 3600 { return "\(s / 60) min ago" }
        return "\(s / 3600) h ago"
    }

    func showMenu(at point: NSPoint) {
        _ = buildMenu().popUp(positioning: nil, at: point, in: board)
    }

    func buildMenu() -> NSMenu {
        let menu = NSMenu()

        if let host = sshHost {
            var line = "SSH \(host): "
            if let r = remote, remoteFresh {
                line += "\(r.host) · \(agoText(r.receivedAt))"
                if let err = r.error { line += err == "no-db" ? " · T3 database not found" : " · \(err)" }
            } else if let e = ssh?.lastError {
                line += e
            } else {
                line += "connecting…"
            }
            menu.addItem(withTitle: line, action: nil, keyEquivalent: "")
            let change = NSMenuItem(title: "Change SSH host…", action: #selector(setupSSH), keyEquivalent: "")
            change.target = self; menu.addItem(change)
            let off = NSMenuItem(title: "Disconnect server", action: #selector(disconnectRemote), keyEquivalent: "")
            off.target = self; menu.addItem(off)
        } else {
            let viaSSH = NSMenuItem(title: "Connect server via SSH…", action: #selector(setupSSH), keyEquivalent: "")
            viaSSH.target = self; menu.addItem(viaSSH)
        }
        menu.addItem(.separator())

        let open = NSMenuItem(title: "Open T3 Code", action: #selector(openT3), keyEquivalent: "")
        open.target = self; menu.addItem(open)
        let rebuildItem = NSMenuItem(title: "Rebuild widget", action: #selector(rebuild), keyEquivalent: "")
        rebuildItem.target = self; menu.addItem(rebuildItem)
        let auto = NSMenuItem(title: "Launch at login", action: #selector(toggleAutostart), keyEquivalent: "")
        auto.target = self; auto.state = autostartOn ? .on : .off; menu.addItem(auto)
        let overT3 = NSMenuItem(title: "Hide while T3 Code is active", action: #selector(toggleHideOverT3), keyEquivalent: "")
        overT3.target = self; overT3.state = hideOverT3 ? .on : .off; menu.addItem(overT3)
        let ack = NSMenuItem(title: "Mark all as seen", action: #selector(ackAll), keyEquivalent: "")
        ack.target = self; menu.addItem(ack)
        menu.addItem(.separator())
        let tray = NSMenuItem(title: panel.isVisible ? "Minimize to menu bar" : "Show panel",
                              action: #selector(toggleTray), keyEquivalent: "")
        tray.target = self; menu.addItem(tray)
        let sizeItem = NSMenuItem(title: "Size", action: nil, keyEquivalent: "")
        let sizeMenu = NSMenu()
        for pct in [75, 100, 125, 150, 200] {
            let it = NSMenuItem(title: "\(pct)%", action: #selector(pickScale(_:)), keyEquivalent: "")
            it.target = self
            it.representedObject = Double(pct) / 100
            it.state = abs(board.scale * 100 - CGFloat(pct)) < 1 ? .on : .off
            sizeMenu.addItem(it)
        }
        sizeMenu.addItem(.separator())
        sizeMenu.addItem(withTitle: "Or drag the bottom-right corner", action: nil, keyEquivalent: "")
        sizeItem.submenu = sizeMenu
        menu.addItem(sizeItem)
        let cmp = NSMenuItem(title: "Compact view", action: #selector(toggleCompact), keyEquivalent: "")
        cmp.target = self; cmp.state = compactOn ? .on : .off; menu.addItem(cmp)
        let themeItem = NSMenuItem(title: "Theme", action: nil, keyEquivalent: "")
        let themeMenu = NSMenu()
        let classic = NSMenuItem(title: "Classic (colored dots)", action: #selector(pickLCDTheme(_:)), keyEquivalent: "")
        classic.target = self
        classic.representedObject = "classic"
        classic.state = lcdTheme == "classic" ? .on : .off
        themeMenu.addItem(classic)
        themeMenu.addItem(.separator())
        for t in LCD.themes {
            let it = NSMenuItem(title: t.title, action: #selector(pickLCDTheme(_:)), keyEquivalent: "")
            it.target = self
            it.representedObject = t.key
            it.state = lcdTheme == t.key ? .on : .off
            themeMenu.addItem(it)
        }
        themeItem.submenu = themeMenu
        menu.addItem(themeItem)
        let bezelItem = NSMenuItem(title: "Bezel", action: nil, keyEquivalent: "")
        let bezelMenu = NSMenu()
        for b in LCD.bezels {
            let it = NSMenuItem(title: b.title, action: #selector(pickBezel(_:)), keyEquivalent: "")
            it.target = self
            it.representedObject = b.key
            it.state = bezelKey == b.key ? .on : .off
            bezelMenu.addItem(it)
        }
        bezelItem.submenu = bezelMenu
        menu.addItem(bezelItem)
        let snd = NSMenuItem(title: "Sound", action: #selector(toggleSound), keyEquivalent: "")
        snd.target = self; snd.state = soundOn ? .on : .off; menu.addItem(snd)
        menu.addItem(.separator())
        let quit = NSMenuItem(title: "Quit", action: #selector(quit), keyEquivalent: "q")
        quit.target = self; menu.addItem(quit)
        return menu
    }

    // MARK: actions

    /// Rebuilds from the source folder (recorded in Info.plist by build.sh) and relaunches; no Terminal needed.
    /// build.sh replaces this app only if the build succeeds, otherwise it posts a notification.
    @objc func rebuild() {
        let dir = Bundle.main.object(forInfoDictionaryKey: "T3BoardSourceDir") as? String
            ?? (Bundle.main.bundlePath as NSString).deletingLastPathComponent
        let script = (dir as NSString).appendingPathComponent("build.sh")
        guard FileManager.default.fileExists(atPath: script) else {
            NSApp.activate(ignoringOtherApps: true)
            let a = NSAlert()
            a.messageText = "Couldn't find build.sh in the source folder"
            a.informativeText = dir
            a.runModal()
            return
        }
        flashNote = "UPDATING..."
        flashUntil = Date().addingTimeInterval(90)
        poll()
        let p = Process()
        p.executableURL = URL(fileURLWithPath: "/bin/bash")
        // detached, so it survives this app being replaced
        p.arguments = ["-c", "nohup /bin/bash \"$0\" > /tmp/t3board-build.log 2>&1 &", script]
        p.currentDirectoryURL = URL(fileURLWithPath: dir)
        do {
            try p.run()
        } catch {
            flashNote = "UPDATE FAILED"
            flashUntil = Date().addingTimeInterval(6)
            poll()
        }
    }

    @objc func setupSSH() {
        NSApp.activate(ignoringOtherApps: true)
        let a = NSAlert()
        a.messageText = "Connect via SSH"
        a.informativeText = "The host as you type it after ssh (an alias from ~/.ssh/config or user@host). Key-based login is required, no password."
        let field = NSTextField(frame: NSRect(x: 0, y: 0, width: 260, height: 24))
        field.stringValue = sshHost ?? "server"
        a.accessoryView = field
        a.addButton(withTitle: "Connect")
        a.addButton(withTitle: "Cancel")
        a.window.initialFirstResponder = field
        guard a.runModal() == .alertFirstButtonReturn else { return }
        let host = field.stringValue.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !host.isEmpty else { return }
        sshHost = host
        remote = nil
        startBridgeIfConfigured()
        poll()
    }

    @objc func disconnectRemote() {
        NSApp.activate(ignoringOtherApps: true)
        let a = NSAlert()
        a.messageText = "Disconnect server?"
        a.informativeText = "The panel will close the SSH connection and stop showing threads from the server."
        a.addButton(withTitle: "Disconnect")
        a.addButton(withTitle: "Cancel")
        guard a.runModal() == .alertFirstButtonReturn else { return }
        ssh?.stop()
        ssh = nil
        remote = nil
        defaults.removeObject(forKey: "sshHost")
        poll()
    }

    /// Opens this exact thread in the T3 Code desktop app; falls back to just the app.
    func openThread(_ item: ThreadInfo) {
        let allowed = CharacterSet.alphanumerics.union(CharacterSet(charactersIn: "-_"))
        guard !item.env.isEmpty, !item.id.isEmpty,
              let env = item.env.addingPercentEncoding(withAllowedCharacters: allowed),
              let tid = item.id.addingPercentEncoding(withAllowedCharacters: allowed),
              let url = URL(string: "t3code://threads/\(env)/\(tid)"),
              NSWorkspace.shared.urlForApplication(toOpen: url) != nil else {
            openT3()
            return
        }
        NSWorkspace.shared.open(url)
    }

    @objc func openT3() {
        if let app = NSWorkspace.shared.runningApplications.first(where: {
            ($0.localizedName ?? "").hasPrefix("T3 Code")
        }) {
            app.activate(options: [.activateAllWindows])
            return
        }
        for path in ["/Applications/T3 Code (Beta).app", "/Applications/T3 Code.app",
                     NSHomeDirectory() + "/Applications/T3 Code (Beta).app"] {
            if FileManager.default.fileExists(atPath: path) {
                NSWorkspace.shared.open(URL(fileURLWithPath: path))
                return
            }
        }
    }

    @objc func ackAll() {
        let f = ISO8601DateFormatter()
        f.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
        ackAt = f.string(from: Date())
        poll()
    }

    @objc func toggleCompact() {
        compactOn.toggle()
        board.compact = compactOn
        relayout()
        board.needsDisplay = true
    }

    @objc func toggleSound() { soundOn.toggle() }
    @objc func quit() {
        ssh?.stop()
        NSApp.terminate(nil)
    }
}

let app = NSApplication.shared
let delegate = AppDelegate()
app.delegate = delegate
app.setActivationPolicy(.accessory)
app.run()
