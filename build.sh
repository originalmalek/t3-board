#!/bin/bash
# Builds "T3 Board.app", installs it into /Applications (or ~/Applications) and (re)launches it.
#   bash build.sh
# The new version is built aside first; the installed app is replaced only if the build succeeds.
# The panel's menu item "Rebuild widget" runs this same script. Autostart is a checkbox in the menu.
set -uo pipefail
cd "$(dirname "$0")"
SRC="$(pwd)"

NAME="T3 Board"
EXE="T3Board"
BUNDLE_ID="local.t3board"

notify() { /usr/bin/osascript -e "display notification \"$1\" with title \"$NAME\"" >/dev/null 2>&1 || true; }

if ! command -v swiftc >/dev/null 2>&1; then
  echo "swiftc not found. Install Command Line Tools:  xcode-select --install"
  notify "swiftc not found: run xcode-select --install"
  exit 1
fi

# where the app lives
if [ -w /Applications ]; then DEST_DIR="/Applications"; else DEST_DIR="$HOME/Applications"; mkdir -p "$DEST_DIR"; fi
DEST="$DEST_DIR/$NAME.app"

BUILD="$SRC/build"
NEW="$BUILD/$NAME.app"
rm -rf "$BUILD"
mkdir -p "$NEW/Contents/MacOS" "$NEW/Contents/Resources"
cp bridge.py "$NEW/Contents/Resources/bridge.py"
cp fonts/*.ttf "$NEW/Contents/Resources/"

echo "→ compiling…"
if ! swiftc -O -o "$NEW/Contents/MacOS/$EXE" T3Board.swift -framework AppKit -lsqlite3; then
  rm -rf "$BUILD"
  echo "✗ build failed — the installed version is unchanged"
  notify "Build failed — the old version keeps running. Details: /tmp/t3board-build.log"
  exit 1
fi

# app icon from icon.png (optional)
ICON_KEY=""
if [ -f icon.png ]; then
  SET="$BUILD/AppIcon.iconset"
  mkdir -p "$SET"
  for s in 16 32 128 256 512; do
    sips -z $s $s icon.png --out "$SET/icon_${s}x${s}.png" >/dev/null 2>&1
    sips -z $((s * 2)) $((s * 2)) icon.png --out "$SET/icon_${s}x${s}@2x.png" >/dev/null 2>&1
  done
  if iconutil -c icns "$SET" -o "$NEW/Contents/Resources/AppIcon.icns" 2>/dev/null; then
    ICON_KEY="<key>CFBundleIconFile</key><string>AppIcon</string>"
  fi
fi

cat > "$NEW/Contents/Info.plist" <<PLIST
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>CFBundleName</key><string>$NAME</string>
  <key>CFBundleDisplayName</key><string>$NAME</string>
  <key>CFBundleIdentifier</key><string>$BUNDLE_ID</string>
  <key>CFBundleExecutable</key><string>$EXE</string>
  <key>CFBundlePackageType</key><string>APPL</string>
  <key>CFBundleShortVersionString</key><string>1.0</string>
  $ICON_KEY
  <key>LSUIElement</key><true/>
  <key>LSMinimumSystemVersion</key><string>13.0</string>
  <key>T3BoardSourceDir</key><string>$SRC</string>
</dict>
</plist>
PLIST

codesign --force --sign - "$NEW" >/dev/null 2>&1 || true

# swap in the new build only now (T3Pet = the old name of this app)
pkill -x "$EXE" 2>/dev/null || true
pkill -x T3Pet 2>/dev/null || true
sleep 0.5
rm -rf "$DEST"
mv "$NEW" "$DEST"
rm -rf "$BUILD"
rm -f "$HOME/Library/LaunchAgents/local.t3pet.plist"   # old autostart, if it was ever enabled

# keep the autostart entry (if enabled from the menu) pointing at the installed app
AGENT="$HOME/Library/LaunchAgents/$BUNDLE_ID.plist"
if [ -f "$AGENT" ]; then
  /usr/bin/sed -i '' "s#<string>[^<]*\\.app</string>#<string>$DEST</string>#" "$AGENT"
fi

open "$DEST"
echo "✓ done: $DEST"
