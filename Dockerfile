# Stage 1: Build collie-commander
FROM rust:1.82-slim AS builder

WORKDIR /build

# Cache dependencies before copying source
COPY Cargo.toml Cargo.lock ./
RUN mkdir -p src dashboard && \
    echo 'fn main(){}' > src/main.rs && \
    echo 'placeholder' > dashboard/index.html && \
    cargo build --release && \
    rm -rf src dashboard

# Build with real source
COPY src ./src
COPY dashboard ./dashboard
RUN touch src/main.rs && cargo build --release

# ─────────────────────────────────────────────
# Stage 2: Runtime with VNC desktop
# ─────────────────────────────────────────────
FROM debian:bookworm-slim

ENV DEBIAN_FRONTEND=noninteractive

# Node.js 20 via NodeSource
RUN apt-get update && apt-get install -y curl ca-certificates && \
    curl -fsSL https://deb.nodesource.com/setup_20.x | bash - && \
    apt-get install -y nodejs

# Desktop + VNC stack
RUN apt-get install -y \
    tigervnc-standalone-server \
    openbox \
    xterm \
    tmux \
    fonts-dejavu-core \
    python3-websockify \
    git \
    && rm -rf /var/lib/apt/lists/*

# noVNC (browser VNC client)
RUN git clone --depth=1 https://github.com/novnc/noVNC.git /opt/novnc && \
    ln -sf /opt/novnc/vnc.html /opt/novnc/index.html

# Claude Code CLI
RUN npm install -g @anthropic/claude-code

# collie-commander binary (also accessible to spawned Claude agents)
COPY --from=builder /build/target/release/collie-commander /usr/local/bin/collie-commander

# Startup scripts
COPY scripts/ /scripts/
RUN chmod +x /scripts/*.sh

WORKDIR /workspace

# 5901 = TigerVNC display :1
# 6080 = noVNC WebSocket (browser access)
# 3001 = collie web dashboard
EXPOSE 5901 6080 3001

CMD ["/scripts/start.sh"]
