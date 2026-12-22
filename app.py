import os
import sqlite3
from pathlib import Path
from contextlib import asynccontextmanager
from typing import Dict, List, Optional
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, HTMLResponse
import logging
from pydantic import BaseModel
import asyncio


# ---------------------------------------------------------------------------
# Database helpers (lazy initialisation)
# ---------------------------------------------------------------------------

DB_PATH: str = "downloads.db"
_db_initialized: bool = False


def _ensure_db(conn: sqlite3.Connection) -> None:
    """Ensure the DB schema exists in *conn*."""
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA foreign_keys=ON;")

    conn.executescript("""
        CREATE TABLE IF NOT EXISTS downloads (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            url TEXT NOT NULL,
            status TEXT NOT NULL,
            title TEXT,
            filepath TEXT,
            error TEXT,
            created_at TEXT NOT NULL
        );
    """)

    conn.executescript("""
        CREATE VIRTUAL TABLE IF NOT EXISTS downloads_fts USING fts5(
            title, url
        );
    """)
    # AFTER INSERT trigger
    conn.executescript("""
        CREATE TRIGGER IF NOT EXISTS downloads_insert_fts
            AFTER INSERT ON downloads
        BEGIN
            INSERT INTO downloads_fts(rowid, title, url)
                VALUES(new.id, new.title, new.url);
        END;
    """)

    # AFTER UPDATE trigger — delete old FTS entry by rowid, then insert new
    conn.executescript("""
        CREATE TRIGGER IF NOT EXISTS downloads_update_fts
            AFTER UPDATE ON downloads
        BEGIN
            DELETE FROM downloads_fts WHERE rowid = old.id;
            INSERT INTO downloads_fts(rowid, title, url)
                VALUES(new.id, new.title, new.url);
        END;
    """)

    # AFTER DELETE trigger — delete old FTS entry by rowid
    conn.executescript("""
        CREATE TRIGGER IF NOT EXISTS downloads_delete_fts
            AFTER DELETE ON downloads
        BEGIN
            DELETE FROM downloads_fts WHERE rowid = old.id;
        END;
    """)

@asynccontextmanager
async def _get_db() -> sqlite3.Connection:
    conn = await asyncio.get_event_loop().run_in_executor(None, lambda: sqlite3.connect(DB_PATH))
    if not _db_initialized:
        _ensure_db(conn)
        _db_initialized = True
    try:
        yield conn
    finally:
        conn.close()


class TaskRecord(BaseModel):
    task_id: int
    url: str
    status: str = "pending"


class BackgroundTaskManager:
    def __init__(self) -> None:
        self._tasks: List[TaskRecord] = []
        self._lock = asyncio.Lock()

    async def add(self, task_id: int, url: str) -> None:
        async with self._lock:
            self._tasks.append(TaskRecord(task_id=task_id, url=url))

    async def get_all(self) -> List[TaskRecord]:
        async with self._lock:
            return list(self._tasks)

    async def get_by_id(self, task_id: int) -> Optional[TaskRecord]:
        for t in self._tasks:
            if t.task_id == task_id:
                return t
        return None


manager = BackgroundTaskManager()


# ---------------------------------------------------------------------------
# Background task scheduler (asyncio-based)
# ---------------------------------------------------------------------------

logger = logging.getLogger("yt-local")


class BackgroundTaskScheduler:
    """Simple asyncio-based scheduler that runs tasks in the background."""

    def __init__(self) -> None:
        self._queue: asyncio.Queue[tuple] = asyncio.Queue()
        self._workers: list[asyncio.Task] = []
        self._lock = asyncio.Lock()

    async def submit(self, coro_func, *args, **kwargs) -> None:
        """Submit a coroutine function + args for immediate background execution."""
        task = asyncio.create_task(coro_func(*args, **kwargs))
        self._workers.append(task)
        logger.warning("Submitted worker task_id=%s", kwargs.get('task_id', args[0] if args else '?'))

    async def wait_all(self) -> None:
        """Wait for all submitted workers to complete."""
        for w in self._workers:
            try:
                await w
            except Exception as exc:
                logger.error("Background worker task failed: %s", exc)


scheduler = BackgroundTaskScheduler()


async def _lifespan_startup() -> None:
    pass


async def _lifespan_shutdown() -> None:
    await scheduler.wait_all()


@asynccontextmanager
async def lifespan(app: FastAPI) -> None:
    await _lifespan_startup()
    yield
    await _lifespan_shutdown()


app = FastAPI(title="yt-local", lifespan=lifespan)



async def _yt_worker(task_id: int) -> None:
    logger.warning("_yt_worker started for task_id=%s", task_id)
    import yt_dlp
    async with manager._lock:
        rec = await manager.get_by_id(task_id)
        if rec is None:
            logger.error("_yt_worker task_id=%s not found in manager; returning", task_id)
            return
    url = rec.url
    logger.warning("_yt_worker task_id=%s after manager._lock, url=%s", task_id, url)
    DOWNLOADS_DIR.mkdir(parents=True, exist_ok=True)
    outtmpl = "%(title)s [%(id)s].%(ext)s"
    title = "Untitled"
    filepath: Optional[str] = None
    error: Optional[str] = None
    info = None
    logger.warning("_yt_worker task_id=%s before yt-dlp", task_id)
    try:
        ydl_opts = {
            "paths": {"home": str(DOWNLOADS_DIR)},
            "outtmpl": outtmpl,
            "verbose": False,
        }
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            info = ydl.extract_info(url) if url.startswith("https") else None
            if info and "title" in info:
                title = info["title"]
    except Exception as exc:
        error = str(exc)
    logger.warning("_yt_worker task_id=%s after yt-dlp, error=%s", task_id, error)
    # Validate downloaded file exists with size > 0 inside downloads/
    if not error and info and info.get("filename"):
        candidate = DOWNLOADS_DIR / info["filename"]
        if candidate.exists() and candidate.stat().st_size > 0:
            filepath = str(candidate)
    # If validation failed, mark as failed
    if filepath is None:
        error = error or "video file not found or empty in downloads/"
    logger.warning("_yt_worker task_id=%s final error=%s, filepath=%s", task_id, error, filepath)
    conn = sqlite3.connect(DB_PATH)
    _ensure_db(conn)
    try:
        cur = conn.cursor()
        cur.execute(
            "UPDATE downloads SET status=?, title=?, filepath=?, error=? WHERE id=?",
            ("failed" if (error or filepath is None) else "done", title, filepath, error, task_id),
        )
        logger.warning("_yt_worker task_id=%s UPDATE rowcount=%s", task_id, cur.rowcount)
        conn.commit()  # persist the UPDATE
    finally:
        conn.close()



BASE_DIR = Path(__file__).resolve().parent
DOWNLOADS_DIR = BASE_DIR / "downloads"
DOWNLOADS_DIR.mkdir(parents=True, exist_ok=True)


@app.get("/", response_class=HTMLResponse, include_in_schema=False)
def index() -> FileResponse:
    return FileResponse(BASE_DIR / "index.html", media_type="text/html; charset=utf-8")


@app.get("/health")
async def health() -> Dict[str, str]:
    return {"status": "ok"}


@app.post("/download")
async def download(
    url: str,
) -> Dict[str, int]:
    conn = sqlite3.connect(DB_PATH)
    _ensure_db(conn)
    try:
        cur = conn.cursor()
        cur.execute(
            "INSERT INTO downloads (url, status, created_at) VALUES (?, ?, datetime('now'))",
            (url, "queued"),
        )
        task_id = cur.lastrowid
        conn.commit()  # persist the INSERT
        await manager.add(task_id, url)
    finally:
        conn.close()

    # schedule background worker via scheduler
    await scheduler.submit(_yt_worker, task_id)
    return {"task_id": task_id}


@app.get("/tasks")
async def tasks_list() -> List[Dict]:
    conn = sqlite3.connect(DB_PATH)
    _ensure_db(conn)
    try:
        cur = conn.cursor()
        cur.execute("SELECT id, url, status, title, filepath, error FROM downloads")
        rows = cur.fetchall()
    finally:
        conn.close()
    return [
        {"task_id": r[0], "url": r[1], "status": r[2], "title": r[3], "filepath": r[4], "error": r[5]}
        for r in rows
    ]



@app.get("/tasks/{task_id}")
async def task_detail(task_id: int) -> Dict:
    conn = sqlite3.connect(DB_PATH)
    _ensure_db(conn)
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT id, url, status, title, filepath, error FROM downloads WHERE id=?",
            (task_id,),
        )
        row = cur.fetchone()
    finally:
        conn.close()
    if row is None:
        raise HTTPException(status_code=404, detail="Task not found")
    return {
        "task_id": row[0], "url": row[1], "status": row[2],
        "title": row[3], "filepath": row[4], "error": row[5],
    }


@app.get("/search")
async def search(q: str = Query(...)) -> List[Dict]:
    conn = sqlite3.connect(DB_PATH)
    _ensure_db(conn)
    try:
        cur = conn.cursor()
        cur.execute(
            """SELECT id, url, status, title, filepath, error
               FROM downloads WHERE id IN (
                   SELECT rowid FROM downloads_fts WHERE downloads_fts MATCH ?)""",
            (q,),
        )
        rows = cur.fetchall()
    finally:
        conn.close()
    return [
        {"id": r[0], "url": r[1], "status": r[2], "title": r[3], "filepath": r[4], "error": r[5]}
        for r in rows
    ]

