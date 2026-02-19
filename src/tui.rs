use std::collections::{HashMap, VecDeque};
use std::io;
use std::time::Duration;

use anyhow::Result;
use bytes::Bytes;
use crossterm::event::{self, Event, KeyCode, KeyModifiers};
use crossterm::terminal::{disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen};
use crossterm::execute;
use futures::StreamExt;
use ratatui::prelude::*;
use ratatui::widgets::{Block, Borders, List, ListItem, Paragraph, Wrap};
use tokio::sync::mpsc;

use crate::nats::NatsHub;
use crate::protocol::{InputMsg, Action, OutputMsg};

const MAX_OUTPUT_LINES: usize = 1000;

struct AgentBuffer {
    lines: VecDeque<String>,
}

impl AgentBuffer {
    fn new() -> Self {
        Self {
            lines: VecDeque::new(),
        }
    }

    fn push(&mut self, text: &str) {
        // Split by newlines but also handle partial lines
        for line in text.split('\n') {
            if !line.is_empty() {
                self.lines.push_back(line.to_string());
                if self.lines.len() > MAX_OUTPUT_LINES {
                    self.lines.pop_front();
                }
            }
        }
    }
}

enum TuiEvent {
    Key(event::KeyEvent),
    Output { agent_id: String, data: String },
    AgentDiscovered(String),
    Tick,
}

pub async fn run_console(nats_url: &str) -> Result<()> {
    let hub = NatsHub::connect(nats_url).await?;

    // Discover agents from KV
    let initial_agents = hub.list_agents().await?;
    let mut agent_ids: Vec<String> = initial_agents.iter().map(|a| a.agent_id.clone()).collect();

    // Channel for TUI events
    let (tx, mut rx) = mpsc::channel::<TuiEvent>(512);

    // Subscribe to all agent outputs via core NATS wildcard
    let tx_nats = tx.clone();
    let nats_url_clone = nats_url.to_string();
    tokio::spawn(async move {
        let hub = match NatsHub::connect(&nats_url_clone).await {
            Ok(h) => h,
            Err(_) => return,
        };

        // Use core NATS subscription for real-time output
        let mut sub = match hub.client.subscribe("hub.output.*".to_string()).await {
            Ok(s) => s,
            Err(_) => return,
        };

        while let Some(msg) = sub.next().await {
            // Extract agent_id from subject "hub.output.{agent_id}"
            let agent_id = msg.subject.strip_prefix("hub.output.")
                .unwrap_or("")
                .to_string();

            if agent_id.is_empty() {
                continue;
            }

            if let Ok(output) = serde_json::from_slice::<OutputMsg>(&msg.payload) {
                let _ = tx_nats.send(TuiEvent::AgentDiscovered(agent_id.clone())).await;
                let _ = tx_nats
                    .send(TuiEvent::Output {
                        agent_id,
                        data: output.data,
                    })
                    .await;
            }
        }
    });

    // Keyboard input thread
    let tx_key = tx.clone();
    std::thread::spawn(move || {
        loop {
            if event::poll(Duration::from_millis(100)).unwrap_or(false) {
                if let Ok(Event::Key(key)) = event::read() {
                    if tx_key.blocking_send(TuiEvent::Key(key)).is_err() {
                        break;
                    }
                }
            }
        }
    });

    // Tick timer for periodic refresh
    let tx_tick = tx.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        loop {
            interval.tick().await;
            if tx_tick.send(TuiEvent::Tick).await.is_err() {
                break;
            }
        }
    });

    // Setup terminal
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    // State
    let mut buffers: HashMap<String, AgentBuffer> = HashMap::new();
    for id in &agent_ids {
        buffers.insert(id.clone(), AgentBuffer::new());
    }
    let mut active_idx: usize = 0;
    let mut input_text = String::new();

    // Event loop
    loop {
        // Draw
        let active_agent = agent_ids.get(active_idx).cloned();
        terminal.draw(|f| {
            draw_ui(f, &agent_ids, active_idx, &buffers, &active_agent, &input_text);
        })?;

        // Handle events
        match rx.recv().await {
            Some(TuiEvent::Key(key)) => {
                if key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('c') {
                    break;
                }
                match key.code {
                    KeyCode::F(n) if n >= 1 && n <= 9 => {
                        let idx = (n - 1) as usize;
                        if idx < agent_ids.len() {
                            active_idx = idx;
                        }
                    }
                    KeyCode::Enter => {
                        if !input_text.is_empty() {
                            if let Some(agent_id) = &active_agent {
                                let msg = InputMsg {
                                    id: uuid::Uuid::new_v4().to_string(),
                                    action: Action::Send,
                                    text: Some(input_text.clone()),
                                };
                                if let Ok(payload) = serde_json::to_vec(&msg) {
                                    let subject = format!("hub.input.{}", agent_id);
                                    let _ = hub
                                        .js
                                        .publish(subject, Bytes::from(payload))
                                        .await;
                                }
                            }
                            input_text.clear();
                        }
                    }
                    KeyCode::Backspace => {
                        input_text.pop();
                    }
                    KeyCode::Char(c) => {
                        input_text.push(c);
                    }
                    _ => {}
                }
            }
            Some(TuiEvent::Output { agent_id, data }) => {
                buffers
                    .entry(agent_id)
                    .or_insert_with(AgentBuffer::new)
                    .push(&data);
            }
            Some(TuiEvent::AgentDiscovered(id)) => {
                if !agent_ids.contains(&id) {
                    agent_ids.push(id.clone());
                    buffers.insert(id, AgentBuffer::new());
                }
            }
            Some(TuiEvent::Tick) => {
                // Just refresh
            }
            None => break,
        }
    }

    // Cleanup
    disable_raw_mode()?;
    execute!(terminal.backend_mut(), LeaveAlternateScreen)?;
    terminal.show_cursor()?;

    Ok(())
}

fn draw_ui(
    f: &mut Frame,
    agent_ids: &[String],
    active_idx: usize,
    buffers: &HashMap<String, AgentBuffer>,
    active_agent: &Option<String>,
    input_text: &str,
) {
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),   // Agent tabs
            Constraint::Min(10),     // Output
            Constraint::Length(3),   // Input
            Constraint::Length(1),   // Status bar
        ])
        .split(f.area());

    // Agent tabs
    let tabs: Vec<ListItem> = agent_ids
        .iter()
        .enumerate()
        .map(|(i, id)| {
            let marker = if i == active_idx { ">" } else { " " };
            let label = format!(" {} [F{}] {} ", marker, i + 1, id);
            ListItem::new(label)
        })
        .collect();

    let _tabs_widget = List::new(tabs)
        .block(Block::default().borders(Borders::ALL).title(" Agents "))
        .direction(ratatui::widgets::ListDirection::TopToBottom);

    // Render tabs horizontally as a paragraph instead
    let tab_text: String = agent_ids
        .iter()
        .enumerate()
        .map(|(i, id)| {
            if i == active_idx {
                format!(" [F{}] {} * ", i + 1, id)
            } else {
                format!(" [F{}] {} ", i + 1, id)
            }
        })
        .collect::<Vec<_>>()
        .join("|");

    let tabs_para = Paragraph::new(tab_text)
        .block(Block::default().borders(Borders::ALL).title(" Agents "));
    f.render_widget(tabs_para, chunks[0]);

    // Output area
    let title = match active_agent {
        Some(id) => format!(" {} (active) ", id),
        None => " No agents ".to_string(),
    };

    let output_lines: Vec<Line> = match active_agent {
        Some(id) => {
            buffers
                .get(id)
                .map(|buf| {
                    buf.lines
                        .iter()
                        .map(|l| Line::from(l.as_str()))
                        .collect()
                })
                .unwrap_or_default()
        }
        None => vec![Line::from("No agent selected. Press F1-F9 to switch.")],
    };

    // Auto-scroll: calculate offset to show the last lines
    let visible_height = chunks[1].height.saturating_sub(2) as usize; // minus borders
    let total = output_lines.len();
    let scroll = if total > visible_height {
        (total - visible_height) as u16
    } else {
        0
    };

    let output_widget = Paragraph::new(output_lines)
        .block(Block::default().borders(Borders::ALL).title(title))
        .wrap(Wrap { trim: false })
        .scroll((scroll, 0));
    f.render_widget(output_widget, chunks[1]);

    // Input
    let input_widget = Paragraph::new(format!("> {}", input_text))
        .block(Block::default().borders(Borders::ALL).title(" Input "));
    f.render_widget(input_widget, chunks[2]);

    // Status bar
    let status = Paragraph::new(" F1-F9: Switch | Enter: Send | Ctrl+C: Quit")
        .style(Style::default().fg(Color::DarkGray));
    f.render_widget(status, chunks[3]);
}
