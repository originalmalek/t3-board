# T3 Board

A small always-on-top macOS widget that shows the status of your [T3 Code](https://github.com/pingdotgg/t3code) threads at a glance — which agents are **working**, which are **done**, which **errored**, and which are **waiting for you** (a reply or an approval).

Stay in your browser or editor and still see when an agent needs you.

<p>
  <img src="screenshots/dark.png" alt="T3 Board, dark skin" width="420">
  <img src="screenshots/light.png" alt="T3 Board, light skin" width="420">
</p>

## Features

- **Floating status board** grouped into *Needs you / Error / Done / Working*, with subagent threads nested under their parent.
- **Local and remote sources, merged**
  - local: reads `~/.t3/userdata/statev2.sqlite` on your Mac (read-only);
  - remote: connects to a server over SSH and streams statuses from T3 Code running there. Nothing is installed on the server — `bridge.py` is piped over stdin (`ssh <host> python3 - stream`).
- **Menu bar counter**, plus an option to minimize the board to the menu bar.
- **Sounds** when a thread needs you, fails, or finishes.
- **Skins**: classic (colored dots), LCD light / dark / green, Nothing (dots), departure board, terminal (btop), e-ink, amber terminal — and bezels (Game Boy gray, Game & Watch red, dark, light, none).
- Compact view, size presets (75–200%) or drag the bottom-right corner to resize.
- Hide automatically while T3 Code is the active app.
- Launch at login (a checkbox in the menu).
- "Mark all as seen" to clear finished threads.

## Requirements

- macOS 13 or later
- Xcode Command Line Tools (`xcode-select --install`) — for `swiftc`
- For the remote mode: key-based SSH access to the server (no password prompt) and `python3` on the server

## Install

```bash
git clone https://github.com/originalmalek/t3-board.git
cd t3-board
bash build.sh
```

`build.sh` compiles the app, installs **T3 Board.app** into `/Applications` (or `~/Applications` if that isn't writable) and launches it. The new build is made aside first, so a failed build leaves the installed version untouched. Later you can rebuild from the app's own menu: **Rebuild widget**.

## Usage

Right-click the board (or click the menu bar item) to open the menu:

- **Connect server via SSH…** — enter the host as you'd type it after `ssh` (an alias from `~/.ssh/config` or `user@host`).
- **Open T3 Code**, **Rebuild widget**, **Launch at login**, **Hide while T3 Code is active**, **Mark all as seen**
- **Minimize to menu bar / Show panel**, **Size**, **Compact view**, **Theme**, **Bezel**, **Sound**, **Quit**

To check what the server side reports, run the bridge by hand:

```bash
ssh <host> python3 - test < bridge.py
```

## How it works

- `T3Board.swift` — the whole app (AppKit, single file). Reads the local T3 Code SQLite database read-only and keeps an SSH process running for the remote source.
- `bridge.py` — stdlib-only Python script run on the server. Reads T3 Code's state database read-only and prints one JSON snapshot per line on every change, plus a heartbeat every 20 s.
- `build.sh` — builds and installs the `.app` bundle.

## Credits

Fonts are bundled under their own licenses:

- [DSEG](https://github.com/keshikan/DSEG) by keshikan — SIL Open Font License 1.1 (`fonts/DSEG-LICENSE.txt`)
- [Press Start 2P](https://fonts.google.com/specimen/Press+Start+2P) by The Press Start 2P Project Authors — SIL Open Font License 1.1 (`fonts/PressStart2P-OFL.txt`)

T3 Board is an independent project and isn't affiliated with T3 Code.

## License

[MIT](LICENSE)
