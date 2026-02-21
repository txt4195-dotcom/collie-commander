use anyhow::Result;
use rusqlite::{Connection, params};
use std::path::Path;

use crate::proto::collie::BoardItem;

pub struct Db {
    conn: Connection,
}

impl Db {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let conn = Connection::open(path)?;
        let db = Self { conn };
        db.migrate()?;
        Ok(db)
    }

    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        let db = Self { conn };
        db.migrate()?;
        Ok(db)
    }

    fn migrate(&self) -> Result<()> {
        self.conn.execute_batch("
            CREATE TABLE IF NOT EXISTS board_items (
                id             TEXT PRIMARY KEY,
                title          TEXT NOT NULL,
                status         INTEGER NOT NULL DEFAULT 0,
                created_by     TEXT NOT NULL,
                created_at     TEXT NOT NULL,
                brief          TEXT NOT NULL DEFAULT '',
                test_result    TEXT,
                root_cause     TEXT,
                decision       TEXT,
                implementation TEXT
            );
        ")?;
        Ok(())
    }

    pub fn board_create(&self, item: &BoardItem) -> Result<()> {
        self.conn.execute(
            "INSERT INTO board_items
             (id, title, status, created_by, created_at, brief,
              test_result, root_cause, decision, implementation)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
            params![
                item.id,
                item.title,
                item.status,
                item.created_by,
                item.created.as_ref().map(|t| t.seconds.to_string()).unwrap_or_default(),
                item.brief,
                &item.test_result,
                &item.root_cause,
                &item.decision,
                &item.implementation,
            ],
        )?;
        Ok(())
    }

    pub fn board_update(&self, item: &BoardItem) -> Result<()> {
        self.conn.execute(
            "UPDATE board_items SET
                title=?2, status=?3, brief=?4,
                test_result=?5, root_cause=?6,
                decision=?7, implementation=?8
             WHERE id=?1",
            params![
                item.id,
                item.title,
                item.status,
                item.brief,
                &item.test_result,
                &item.root_cause,
                &item.decision,
                &item.implementation,
            ],
        )?;
        Ok(())
    }

    pub fn board_get(&self, id: &str) -> Result<Option<BoardItem>> {
        let mut stmt = self.conn.prepare(
            "SELECT id,title,status,created_by,created_at,brief,
                    test_result,root_cause,decision,implementation
             FROM board_items WHERE id=?1"
        )?;
        let mut rows = stmt.query(params![id])?;
        if let Some(row) = rows.next()? {
            Ok(Some(row_to_item(row)?))
        } else {
            Ok(None)
        }
    }

    pub fn board_list(&self) -> Result<Vec<BoardItem>> {
        let mut stmt = self.conn.prepare(
            "SELECT id,title,status,created_by,created_at,brief,
                    test_result,root_cause,decision,implementation
             FROM board_items ORDER BY created_at ASC"
        )?;
        let items = stmt.query_map([], |row| {
            Ok(row_to_item(row).unwrap())
        })?.filter_map(|r| r.ok()).collect();
        Ok(items)
    }
}

fn row_to_item(row: &rusqlite::Row) -> rusqlite::Result<BoardItem> {
    let ts_secs: i64 = row.get::<_, String>(4)?.parse().unwrap_or(0);
    Ok(BoardItem {
        id:         row.get(0)?,
        title:      row.get(1)?,
        status:     row.get(2)?,
        created_by: row.get(3)?,
        created: Some(prost_types::Timestamp { seconds: ts_secs, nanos: 0 }),
        brief:   row.get(5)?,
        test_result:    row.get(6)?,
        root_cause:     row.get(7)?,
        decision:       row.get(8)?,
        implementation: row.get(9)?,
    })
}
