use anyhow::Result;
use rusqlite::{Connection, params};
use std::path::Path;
use std::sync::Mutex;

pub struct Db {
    conn: Mutex<Connection>,
}

#[derive(Debug, Clone)]
pub struct WarningRow {
    pub id: i64,
    pub moderator_id: u64,
    pub reason: String,
    pub created_at: String,
}

impl Db {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(path)?;
        conn.execute_batch(
            "
            PRAGMA journal_mode = WAL;
            CREATE TABLE IF NOT EXISTS disabled_modules (
                guild_id INTEGER NOT NULL,
                module_name TEXT NOT NULL,
                PRIMARY KEY (guild_id, module_name)
            );
            CREATE TABLE IF NOT EXISTS kv_settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS custom_commands (
                guild_id INTEGER NOT NULL,
                trigger TEXT NOT NULL,
                response TEXT NOT NULL,
                created_by INTEGER NOT NULL,
                PRIMARY KEY (guild_id, trigger)
            );
            CREATE TABLE IF NOT EXISTS warnings (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id INTEGER NOT NULL,
                user_id INTEGER NOT NULL,
                moderator_id INTEGER NOT NULL,
                reason TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            ",
        )?;
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    pub fn is_module_enabled(&self, guild_id: u64, module: &str) -> bool {
        let conn = self.conn.lock().unwrap();
        let exists: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM disabled_modules WHERE guild_id = ?1 AND module_name = ?2",
                params![guild_id as i64, module],
                |r| r.get(0),
            )
            .unwrap_or(0);
        exists == 0
    }

    pub fn set_module_enabled(&self, guild_id: u64, module: &str, enabled: bool) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        if enabled {
            conn.execute(
                "DELETE FROM disabled_modules WHERE guild_id = ?1 AND module_name = ?2",
                params![guild_id as i64, module],
            )?;
        } else {
            conn.execute(
                "INSERT OR IGNORE INTO disabled_modules (guild_id, module_name) VALUES (?1, ?2)",
                params![guild_id as i64, module],
            )?;
        }
        Ok(())
    }

    pub fn set_custom_command(
        &self,
        guild_id: u64,
        trigger: &str,
        response: &str,
        created_by: u64,
    ) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO custom_commands (guild_id, trigger, response, created_by)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(guild_id, trigger) DO UPDATE SET
               response = excluded.response,
               created_by = excluded.created_by",
            params![
                guild_id as i64,
                trigger.to_lowercase(),
                response,
                created_by as i64
            ],
        )?;
        Ok(())
    }

    pub fn remove_custom_command(&self, guild_id: u64, trigger: &str) -> Result<bool> {
        let conn = self.conn.lock().unwrap();
        let n = conn.execute(
            "DELETE FROM custom_commands WHERE guild_id = ?1 AND trigger = ?2",
            params![guild_id as i64, trigger.to_lowercase()],
        )?;
        Ok(n > 0)
    }

    pub fn get_custom_command(&self, guild_id: u64, trigger: &str) -> Option<String> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT response FROM custom_commands WHERE guild_id = ?1 AND trigger = ?2",
            params![guild_id as i64, trigger.to_lowercase()],
            |r| r.get(0),
        )
        .ok()
    }

    pub fn list_custom_commands(&self, guild_id: u64) -> Vec<(String, String)> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = match conn.prepare(
            "SELECT trigger, response FROM custom_commands WHERE guild_id = ?1 ORDER BY trigger",
        ) {
            Ok(s) => s,
            Err(_) => return vec![],
        };
        stmt.query_map(params![guild_id as i64], |r| Ok((r.get(0)?, r.get(1)?)))
            .map(|rows| rows.filter_map(|r| r.ok()).collect())
            .unwrap_or_default()
    }

    pub fn add_warning(
        &self,
        guild_id: u64,
        user_id: u64,
        moderator_id: u64,
        reason: &str,
    ) -> Result<i64> {
        let conn = self.conn.lock().unwrap();
        let now = chrono::Utc::now().format("%Y-%m-%d %H:%M UTC").to_string();
        conn.execute(
            "INSERT INTO warnings (guild_id, user_id, moderator_id, reason, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                guild_id as i64,
                user_id as i64,
                moderator_id as i64,
                reason,
                now
            ],
        )?;
        Ok(conn.last_insert_rowid())
    }

    pub fn list_warnings(&self, guild_id: u64, user_id: u64) -> Vec<WarningRow> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = match conn.prepare(
            "SELECT id, moderator_id, reason, created_at FROM warnings
             WHERE guild_id = ?1 AND user_id = ?2 ORDER BY id DESC LIMIT 20",
        ) {
            Ok(s) => s,
            Err(_) => return vec![],
        };
        stmt.query_map(params![guild_id as i64, user_id as i64], |r| {
            Ok(WarningRow {
                id: r.get(0)?,
                moderator_id: r.get::<_, i64>(1)? as u64,
                reason: r.get(2)?,
                created_at: r.get(3)?,
            })
        })
        .map(|rows| rows.filter_map(|r| r.ok()).collect())
        .unwrap_or_default()
    }

    pub fn clear_warnings(&self, guild_id: u64, user_id: u64) -> Result<usize> {
        let conn = self.conn.lock().unwrap();
        let n = conn.execute(
            "DELETE FROM warnings WHERE guild_id = ?1 AND user_id = ?2",
            params![guild_id as i64, user_id as i64],
        )?;
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_db(name: &str) -> Db {
        let path = std::env::temp_dir().join(format!("kappabot_test_{name}_{}.db", std::process::id()));
        let _ = std::fs::remove_file(&path);
        Db::open(&path).expect("open temp db")
    }

    #[test]
    fn module_toggles_per_guild() {
        let db = temp_db("modules");
        assert!(db.is_module_enabled(1, "music"));
        db.set_module_enabled(1, "music", false).unwrap();
        assert!(!db.is_module_enabled(1, "music"));
        assert!(db.is_module_enabled(2, "music")); // other guild unaffected
        db.set_module_enabled(1, "music", true).unwrap();
        assert!(db.is_module_enabled(1, "music"));
    }

    #[test]
    fn custom_commands_crud_case_insensitive() {
        let db = temp_db("cc");
        db.set_custom_command(10, "Hello", "World!", 99).unwrap();
        assert_eq!(db.get_custom_command(10, "hello").as_deref(), Some("World!"));
        assert_eq!(db.get_custom_command(10, "HELLO").as_deref(), Some("World!"));
        assert_eq!(db.list_custom_commands(10).len(), 1);
        assert!(db.remove_custom_command(10, "hello").unwrap());
        assert_eq!(db.get_custom_command(10, "hello"), None);
    }

    #[test]
    fn warnings_add_list_clear() {
        let db = temp_db("warn");
        let id1 = db.add_warning(10, 20, 30, "spam").unwrap();
        let id2 = db.add_warning(10, 20, 30, "caps").unwrap();
        assert!(id2 > id1);
        let list = db.list_warnings(10, 20);
        assert_eq!(list.len(), 2);
        assert_eq!(list[0].reason, "caps"); // newest first
        assert_eq!(db.clear_warnings(10, 20).unwrap(), 2);
        assert!(db.list_warnings(10, 20).is_empty());
    }
}
