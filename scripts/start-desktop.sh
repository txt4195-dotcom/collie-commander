#!/bin/bash
# Runs inside xterm via openbox autostart.
# Two tmux panes: left = collie daemon, right = collie TUI console.

session="collie"

tmux new-session -d -s $session -x 220 -y 55

# Left pane: agent daemon
tmux send-keys -t $session "collie-commander run --config /config/collie.toml" Enter

# Right pane: TUI console (wait for daemon to start)
tmux split-window -h -t $session
tmux send-keys -t $session "sleep 2 && collie-commander console" Enter

# Focus left pane
tmux select-pane -t ${session}:0.0

exec tmux attach-session -t $session
