#!/bin/bash
set -e

# ── VNC password (none for dev) ──────────────────
mkdir -p /root/.vnc
vncpasswd -f <<< "" > /root/.vnc/passwd 2>/dev/null || printf '\n\n' | vncpasswd /root/.vnc/passwd 2>/dev/null || true
chmod 600 /root/.vnc/passwd

# ── openbox autostart ────────────────────────────
mkdir -p /root/.config/openbox
cat > /root/.config/openbox/autostart << 'EOF'
# Collie terminal (tmux: daemon | console)
xterm -maximized -bg "#0d1117" -fg "#c9d1d9" -fa "Monospace" -fs 11 \
  -title "Collie Commander" \
  -e /scripts/start-desktop.sh &
EOF

# ── TigerVNC (display :1 = port 5901) ───────────
vncserver :1 \
  -geometry 1280x800 \
  -depth 24 \
  -localhost no \
  -SecurityTypes None \
  -xstartup /usr/bin/openbox-session \
  2>/dev/null

export DISPLAY=:1

# ── noVNC WebSocket bridge (:6080 → :5901) ───────
websockify --web=/opt/novnc 6080 localhost:5901 &

# ── Collie web dashboard ─────────────────────────
collie-commander dashboard --port 3001 &

echo ""
echo "  ┌─────────────────────────────────────────┐"
echo "  │  VNC desktop:  http://localhost:6080     │"
echo "  │  Dashboard:    http://localhost:3001     │"
echo "  │  Raw VNC:      localhost:5901            │"
echo "  └─────────────────────────────────────────┘"
echo ""

# Keep container alive
wait
