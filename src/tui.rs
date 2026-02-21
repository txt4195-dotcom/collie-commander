use std::collections::{HashMap, VecDeque};
use std::io;
use std::time::Duration;

use anyhow::Result;
use crossterm::event::{self, Event, KeyCode, KeyModifiers};
use crossterm::execute;
use crossterm::terminal::{disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen};
use ratatui::prelude::*;
use ratatui::widgets::{Block, Borders, Cell, Clear, Paragraph, Row, Table, Wrap};
use tokio::sync::mpsc;
use tonic::transport::Channel;

use crate::proto::collie::{
    collie_hub_client::CollieHubClient,
    AgentFilter, BoardItem, BoardStatus, ChatMessage, CreateBoardRequest,
    UpdateBoardRequest,
};

const MAX_LINES: usize = 1000;

// ─── State types ─────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq)]
enum View { Agents, Board, BoardDetail(usize), BoardCreate, Chat }

#[derive(Clone)]
struct ChatLine { sender: String, content: String }

struct AgentBuf { lines: VecDeque<String> }
impl AgentBuf {
    fn new() -> Self { Self { lines: VecDeque::new() } }
    fn push(&mut self, data: &[u8]) {
        let text = String::from_utf8_lossy(data);
        for line in text.split('\n') {
            if !line.is_empty() {
                self.lines.push_back(line.to_string());
                if self.lines.len() > MAX_LINES { self.lines.pop_front(); }
            }
        }
    }
}

// ─── Events ──────────────────────────────────────────────────────────────────

enum Ev {
    Key(event::KeyEvent),
    AgentOutput  { agent_id: String, data: Vec<u8> },
    AgentFound   (String),
    ChatLine     (ChatLine),
    BoardItems   (Vec<BoardItem>),
    BoardUpdate  (BoardItem),
}

// ─── Entry ───────────────────────────────────────────────────────────────────

pub async fn run_console(grpc_addr: &str) -> Result<()> {
    let url    = format!("http://{}", grpc_addr);
    let chan   = Channel::from_shared(url)?.connect().await?;
    let client = CollieHubClient::new(chan);

    let (tx, mut rx) = mpsc::channel::<Ev>(512);

    // ── Background: stream agent output ──────────────────────────────────────
    {
        let mut c = client.clone();
        let tx2   = tx.clone();
        tokio::spawn(async move {
            let Ok(res) = c.stream_output(AgentFilter { agent_ids: vec![] }).await else { return };
            let mut stream = res.into_inner();
            while let Ok(Some(out)) = stream.message().await {
                let _ = tx2.send(Ev::AgentFound(out.agent_id.clone())).await;
                let _ = tx2.send(Ev::AgentOutput { agent_id: out.agent_id, data: out.data }).await;
            }
        });
    }

    // ── Background: stream chat ───────────────────────────────────────────────
    {
        let mut c = client.clone();
        let tx2   = tx.clone();
        tokio::spawn(async move {
            let Ok(res) = c.stream_chat(()).await else { return };
            let mut stream = res.into_inner();
            while let Ok(Some(msg)) = stream.message().await {
                let _ = tx2.send(Ev::ChatLine(ChatLine {
                    sender: msg.sender, content: msg.content,
                })).await;
            }
        });
    }

    // ── Background: watch board items ─────────────────────────────────────────
    {
        let mut c = client.clone();
        let tx2   = tx.clone();
        tokio::spawn(async move {
            let Ok(res) = c.watch_items(()).await else { return };
            let mut stream = res.into_inner();
            while let Ok(Some(item)) = stream.message().await {
                let _ = tx2.send(Ev::BoardUpdate(item)).await;
            }
        });
    }

    // ── Background: poll board list every 3s ─────────────────────────────────
    {
        let mut c = client.clone();
        let tx2   = tx.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(3)).await;
                if let Ok(res) = c.list_items(()).await {
                    let _ = tx2.send(Ev::BoardItems(res.into_inner().items)).await;
                }
            }
        });
    }

    // ── Background: keyboard ──────────────────────────────────────────────────
    {
        let tx2 = tx.clone();
        tokio::spawn(async move {
            loop {
                if let Ok(true) = event::poll(Duration::from_millis(50)) {
                    if let Ok(Event::Key(k)) = event::read() {
                        if tx2.send(Ev::Key(k)).await.is_err() { break; }
                    }
                }
            }
        });
    }

    // ── Terminal setup ────────────────────────────────────────────────────────
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen)?;
    let backend = ratatui::backend::CrosstermBackend::new(stdout);
    let mut term = ratatui::Terminal::new(backend)?;

    // ── State ─────────────────────────────────────────────────────────────────
    let board_init = client.clone().list_items(()).await
        .map(|r| r.into_inner().items).unwrap_or_default();

    let mut bufs:         HashMap<String, AgentBuf> = HashMap::new();
    let mut agent_ids:    Vec<String>                = vec![];
    let mut active_idx:   usize                      = 0;
    let mut agent_input = String::new();
    let mut view         = View::Agents;
    let mut board        = board_init;
    let mut board_sel    = 0usize;
    let mut create_input = String::new();
    let mut chat_lines:  VecDeque<ChatLine>          = VecDeque::new();
    let mut chat_input   = String::new();

    // ── Event loop ────────────────────────────────────────────────────────────
    loop {
        let active_agent = agent_ids.get(active_idx).cloned();
        term.draw(|f| render(f, &agent_ids, active_idx, &bufs, &active_agent,
            &agent_input, &view, &board, board_sel, &create_input,
            &chat_lines, &chat_input))?;

        let Some(ev) = rx.recv().await else { break };

        match ev {
            Ev::Key(k) => {
                if k.modifiers.contains(KeyModifiers::CONTROL) && k.code == KeyCode::Char('c') {
                    break;
                }
                handle_key(k, &mut view, &mut active_idx, &mut agent_input,
                    &mut board_sel, &mut create_input, &mut chat_input,
                    &agent_ids, &board, &mut client.clone(), &mut chat_lines).await;
            }
            Ev::AgentFound(id) => {
                if !agent_ids.contains(&id) {
                    agent_ids.push(id.clone());
                    bufs.insert(id, AgentBuf::new());
                }
            }
            Ev::AgentOutput { agent_id, data } => {
                // agent buffer
                bufs.entry(agent_id.clone()).or_insert_with(AgentBuf::new).push(&data);
                // chat timeline
                let text = String::from_utf8_lossy(&data);
                for line in text.lines() {
                    if !line.is_empty() {
                        chat_lines.push_back(ChatLine { sender: agent_id.clone(), content: line.to_string() });
                        if chat_lines.len() > MAX_LINES { chat_lines.pop_front(); }
                    }
                }
            }
            Ev::ChatLine(line) => {
                chat_lines.push_back(line);
                if chat_lines.len() > MAX_LINES { chat_lines.pop_front(); }
            }
            Ev::BoardItems(items) => {
                board = items;
                board_sel = board_sel.min(board.len().saturating_sub(1));
            }
            Ev::BoardUpdate(item) => {
                if let Some(pos) = board.iter().position(|i| i.id == item.id) {
                    board[pos] = item;
                } else {
                    board.push(item);
                }
            }
        }
    }

    disable_raw_mode()?;
    execute!(term.backend_mut(), LeaveAlternateScreen)?;
    term.show_cursor()?;
    Ok(())
}

// ─── Key handler ─────────────────────────────────────────────────────────────

async fn handle_key(
    k: event::KeyEvent,
    view: &mut View,
    active_idx: &mut usize,
    agent_input: &mut String,
    board_sel: &mut usize,
    create_input: &mut String,
    chat_input: &mut String,
    agent_ids: &[String],
    board: &[BoardItem],
    client: &mut CollieHubClient<Channel>,
    chat_lines: &mut VecDeque<ChatLine>,
) {
    use crate::proto::collie::AgentInput;
    match view {
        View::Agents => match k.code {
            KeyCode::Tab => *view = View::Chat,
            KeyCode::F(n) if n >= 1 && n <= 9 => {
                let i = (n - 1) as usize;
                if i < agent_ids.len() { *active_idx = i; }
            }
            KeyCode::Enter if !agent_input.is_empty() => {
                if let Some(id) = agent_ids.get(*active_idx) {
                    let _ = client.send_to_agent(AgentInput {
                        agent_id: id.clone(), data: format!("{}\n", agent_input).into_bytes(),
                    }).await;
                }
                agent_input.clear();
            }
            KeyCode::Backspace => { agent_input.pop(); }
            KeyCode::Char(c)   => { agent_input.push(c); }
            _ => {}
        },
        View::Chat => match k.code {
            KeyCode::Tab  => *view = View::Board,
            KeyCode::Esc  => *view = View::Agents,
            KeyCode::Enter if !chat_input.is_empty() => {
                let content = chat_input.clone();
                chat_input.clear();
                chat_lines.push_back(ChatLine { sender: "human".into(), content: content.clone() });
                if chat_lines.len() > MAX_LINES { chat_lines.pop_front(); }
                let _ = client.send_chat(ChatMessage {
                    sender: "human".into(), content,
                    ts: Some(now_ts()),
                }).await;
            }
            KeyCode::Backspace => { chat_input.pop(); }
            KeyCode::Char(c)   => { chat_input.push(c); }
            _ => {}
        },
        View::Board => match k.code {
            KeyCode::Tab | KeyCode::Esc => *view = View::Agents,
            KeyCode::Up   => { if *board_sel > 0 { *board_sel -= 1; } }
            KeyCode::Down => { if *board_sel + 1 < board.len() { *board_sel += 1; } }
            KeyCode::Enter if !board.is_empty() => *view = View::BoardDetail(*board_sel),
            KeyCode::Char('n') => { create_input.clear(); *view = View::BoardCreate; }
            _ => {}
        },
        View::BoardDetail(_) => match k.code {
            KeyCode::Esc | KeyCode::Backspace => *view = View::Board,
            KeyCode::Tab => *view = View::Agents,
            _ => {}
        },
        View::BoardCreate => match k.code {
            KeyCode::Esc => *view = View::Board,
            KeyCode::Enter if !create_input.is_empty() => {
                let _ = client.create_item(CreateBoardRequest {
                    title: create_input.clone(),
                    brief: create_input.clone(),
                    created_by: "human".into(),
                }).await;
                create_input.clear();
                *view = View::Board;
            }
            KeyCode::Backspace => { create_input.pop(); }
            KeyCode::Char(c)   => { create_input.push(c); }
            _ => {}
        },
    }
}

// ─── Rendering ────────────────────────────────────────────────────────────────

fn render(
    f: &mut Frame,
    agent_ids: &[String], active_idx: usize,
    bufs: &HashMap<String, AgentBuf>, active_agent: &Option<String>,
    agent_input: &str, view: &View,
    board: &[BoardItem], board_sel: usize,
    create_input: &str, chat_lines: &VecDeque<ChatLine>, chat_input: &str,
) {
    match view {
        View::Agents                => draw_agents(f, agent_ids, active_idx, bufs, active_agent, agent_input),
        View::Chat                  => draw_chat(f, chat_lines, chat_input),
        View::Board                 => draw_board(f, board, board_sel),
        View::BoardDetail(idx)      => draw_detail(f, board, *idx),
        View::BoardCreate           => { draw_board(f, board, board_sel); draw_create(f, create_input); }
    }
}

fn draw_agents(f: &mut Frame, ids: &[String], active: usize,
    bufs: &HashMap<String, AgentBuf>, active_agent: &Option<String>, input: &str,
) {
    let chunks = Layout::vertical([
        Constraint::Length(3), Constraint::Min(5), Constraint::Length(3), Constraint::Length(1),
    ]).split(f.area());

    let tabs = ids.iter().enumerate().map(|(i, id)| {
        if i == active { format!(" [F{}] {}* ", i+1, id) } else { format!(" [F{}] {} ", i+1, id) }
    }).collect::<Vec<_>>().join("|");
    f.render_widget(Paragraph::new(format!(" [Agents*] | [Chat] | [Board]   {}", tabs))
        .block(Block::bordered().title(" Console ")), chunks[0]);

    let lines: Vec<Line> = active_agent.as_ref()
        .and_then(|id| bufs.get(id))
        .map(|b| b.lines.iter().map(|l| Line::from(l.as_str())).collect())
        .unwrap_or_default();
    let vis    = chunks[1].height.saturating_sub(2) as usize;
    let scroll = lines.len().saturating_sub(vis) as u16;
    f.render_widget(Paragraph::new(lines)
        .block(Block::bordered().title(active_agent.as_deref().unwrap_or("no agent")))
        .wrap(Wrap { trim: false }).scroll((scroll, 0)), chunks[1]);

    f.render_widget(Paragraph::new(format!("> {}", input)).block(Block::bordered().title(" Input ")), chunks[2]);
    f.render_widget(Paragraph::new(" Tab: Chat | F1-F9: Agent | Enter: Send | Ctrl+C: Quit")
        .style(Style::default().fg(Color::DarkGray)), chunks[3]);
}

fn draw_chat(f: &mut Frame, lines: &VecDeque<ChatLine>, input: &str) {
    let chunks = Layout::vertical([
        Constraint::Length(3), Constraint::Min(5), Constraint::Length(3), Constraint::Length(1),
    ]).split(f.area());

    f.render_widget(Paragraph::new(" [Agents] | [Chat*] | [Board]  —  Group Chat")
        .block(Block::bordered().title(" Chat ")), chunks[0]);

    let vis  = chunks[1].height.saturating_sub(2) as usize;
    let skip = lines.len().saturating_sub(vis);
    let out: Vec<Line> = lines.iter().skip(skip).map(|l| {
        let color = if l.sender == "human" { Color::Green } else { Color::Cyan };
        Line::from(vec![
            Span::styled(format!("{}: ", l.sender), Style::default().fg(color).bold()),
            Span::raw(l.content.clone()),
        ])
    }).collect();
    f.render_widget(Paragraph::new(out).block(Block::bordered().title(format!(" {} messages ", lines.len()))), chunks[1]);

    f.render_widget(Paragraph::new(format!("> {}_", input)).block(Block::bordered().title(" You ")), chunks[2]);
    f.render_widget(Paragraph::new(" Enter: Send | Tab: Board | Esc: Agents | Ctrl+C: Quit")
        .style(Style::default().fg(Color::DarkGray)), chunks[3]);
}

fn status_label(s: i32) -> (&'static str, Color) {
    match BoardStatus::try_from(s).unwrap_or(BoardStatus::Open) {
        BoardStatus::Open         => ("OPEN",         Color::White),
        BoardStatus::Testing      => ("TESTING",      Color::Yellow),
        BoardStatus::Debugging    => ("DEBUGGING",    Color::Red),
        BoardStatus::Architecting => ("ARCHITECTING", Color::Blue),
        BoardStatus::Coding       => ("CODING",       Color::Cyan),
        BoardStatus::Done         => ("DONE",         Color::Green),
    }
}

fn draw_board(f: &mut Frame, board: &[BoardItem], sel: usize) {
    let chunks = Layout::vertical([
        Constraint::Length(3), Constraint::Min(5), Constraint::Length(1),
    ]).split(f.area());

    f.render_widget(Paragraph::new(" [Agents] | [Chat] | [Board*]  (Tab to Agents)")
        .block(Block::bordered().title(" Board ")), chunks[0]);

    let header = Row::new(vec![
        Cell::from(" "), Cell::from("STATUS").fg(Color::Gray),
        Cell::from("ID").fg(Color::Gray), Cell::from("TITLE").fg(Color::Gray),
        Cell::from("BY").fg(Color::Gray),
    ]).bottom_margin(1);

    let rows: Vec<Row> = board.iter().enumerate().map(|(i, item)| {
        let (label, color) = status_label(item.status);
        let marker  = if i == sel { "▶" } else { " " };
        let title   = if item.title.len() > 45 { format!("{}...", &item.title[..42]) } else { item.title.clone() };
        let style   = if i == sel { Style::default().bg(Color::DarkGray) } else { Style::default() };
        Row::new(vec![
            Cell::from(marker),
            Cell::from(label).fg(color),
            Cell::from(item.id[..8.min(item.id.len())].to_string()).fg(Color::DarkGray),
            Cell::from(title),
            Cell::from(item.created_by.clone()).fg(Color::DarkGray),
        ]).style(style)
    }).collect();

    f.render_widget(Table::new(rows, [
        Constraint::Length(2), Constraint::Length(14),
        Constraint::Length(10), Constraint::Min(30), Constraint::Length(10),
    ]).header(header).block(Block::bordered().title(format!(" {} items ", board.len()))), chunks[1]);

    f.render_widget(Paragraph::new(" ↑↓: Nav | Enter: Detail | n: New | Tab: Agents | Ctrl+C: Quit")
        .style(Style::default().fg(Color::DarkGray)), chunks[2]);
}

fn draw_detail(f: &mut Frame, board: &[BoardItem], idx: usize) {
    let Some(item) = board.get(idx) else { return };
    let (label, color) = status_label(item.status);
    let chunks = Layout::vertical([
        Constraint::Length(4), Constraint::Min(3), Constraint::Length(5),
        Constraint::Length(5), Constraint::Length(5), Constraint::Length(5), Constraint::Length(1),
    ]).split(f.area());

    f.render_widget(Paragraph::new(format!("Status: {}  |  By: {}  |  ID: {}", label, item.created_by, item.id))
        .block(Block::bordered().title(format!(" {} ", item.title)).border_style(Style::default().fg(color))), chunks[0]);

    for (i, (title, text)) in [
        ("Brief", item.brief.as_str()),
        ("Test Result", item.test_result.as_deref().unwrap_or("(pending)")),
        ("Root Cause",  item.root_cause.as_deref().unwrap_or("(pending)")),
        ("Decision",    item.decision.as_deref().unwrap_or("(pending)")),
        ("Implementation", item.implementation.as_deref().unwrap_or("(pending)")),
    ].iter().enumerate() {
        f.render_widget(Paragraph::new(*text).block(Block::bordered().title(format!(" {} ", title)))
            .wrap(Wrap { trim: false }), chunks[i + 1]);
    }

    f.render_widget(Paragraph::new(" Esc: Board | Tab: Agents | Ctrl+C: Quit")
        .style(Style::default().fg(Color::DarkGray)), chunks[6]);
}

fn draw_create(f: &mut Frame, input: &str) {
    let area = f.area();
    let w = 64_u16.min(area.width.saturating_sub(4));
    let popup = Rect::new((area.width - w) / 2, (area.height - 5) / 2, w, 5);
    f.render_widget(Clear, popup);
    f.render_widget(Paragraph::new(format!("\n > {}_", input))
        .block(Block::bordered().title(" New Item  (Enter: Create | Esc: Cancel) ")
        .border_style(Style::default().fg(Color::Yellow))), popup);
}

fn now_ts() -> prost_types::Timestamp {
    prost_types::Timestamp { seconds: chrono::Utc::now().timestamp(), nanos: 0 }
}
