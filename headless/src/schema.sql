CREATE TABLE IF NOT EXISTS owner(id INTEGER PRIMARY KEY CHECK(id=1),jid TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS chats(
    id TEXT PRIMARY KEY, name TEXT, updated INTEGER NOT NULL DEFAULT 0,
    locked INTEGER NOT NULL DEFAULT 0, lock_time INTEGER NOT NULL DEFAULT 0,
    ambiguous INTEGER NOT NULL DEFAULT 0, temporary INTEGER NOT NULL DEFAULT 0, timer_time INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS messages(
    chat TEXT NOT NULL, id TEXT NOT NULL, author TEXT NOT NULL, from_me INTEGER NOT NULL,
    ts INTEGER NOT NULL, body TEXT NOT NULL, arrival INTEGER NOT NULL, image_ref BLOB, image_data BLOB,
    PRIMARY KEY(chat,id,author,from_me)
);
CREATE INDEX IF NOT EXISTS timeline ON messages(chat,ts);
CREATE INDEX IF NOT EXISTS recent ON messages(ts);
-- Zero means historical. Keep the high-water mark even when the newest message is deleted.
CREATE UNIQUE INDEX IF NOT EXISTS arrivals ON messages(arrival) WHERE arrival>0;
CREATE TABLE IF NOT EXISTS monitor(id INTEGER PRIMARY KEY CHECK(id=1),cursor INTEGER NOT NULL);
INSERT OR IGNORE INTO monitor SELECT 1,coalesce(max(arrival),0) FROM messages WHERE arrival>0;
CREATE TABLE IF NOT EXISTS sends(
    request_id TEXT PRIMARY KEY, digest TEXT NOT NULL, id TEXT NOT NULL UNIQUE, status TEXT NOT NULL, pending TEXT
);
CREATE TABLE IF NOT EXISTS outbox(
    id TEXT PRIMARY KEY, destination TEXT NOT NULL, chat TEXT, body TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0, next_at INTEGER DEFAULT (unixepoch())
);
CREATE INDEX IF NOT EXISTS queued_chat ON outbox(chat);
CREATE INDEX IF NOT EXISTS due ON outbox(destination,next_at);
-- Alias merges can discard one of two live copies. Retire its webhook too.
CREATE TRIGGER IF NOT EXISTS retire_message_event AFTER DELETE ON messages
WHEN OLD.arrival > 0 BEGIN
    DELETE FROM outbox WHERE chat = OLD.chat AND json_extract(body,'$.data.event_cursor') = OLD.arrival;
END;
CREATE TABLE IF NOT EXISTS aliases(lid TEXT PRIMARY KEY, phone TEXT UNIQUE NOT NULL);
CREATE TABLE IF NOT EXISTS removed(
    chat TEXT NOT NULL, id TEXT NOT NULL, author TEXT NOT NULL, from_me INTEGER NOT NULL,
    PRIMARY KEY(chat,id,author,from_me)
);
CREATE TABLE IF NOT EXISTS cleared(chat TEXT PRIMARY KEY, through INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS message_author ON messages(author);
CREATE INDEX IF NOT EXISTS removed_author ON removed(author);
PRAGMA user_version=3;
