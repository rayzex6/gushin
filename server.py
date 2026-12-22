
import datetime
import os
import secrets
import threading
import uuid
import sqlite3
from pathlib import Path
from flask import Flask, request, jsonify, send_file, send_from_directory
from flask_cors import CORS


from mcp.server.fastmcp import FastMCP
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.responses import JSONResponse
import uvicorn

BASE_DIR = Path(__file__).parent.resolve()
DATA_DIR = BASE_DIR / "server_data"
FILES_DIR = DATA_DIR / "files"
DB_PATH = DATA_DIR / "database.db"

DATA_DIR.mkdir(exist_ok=True)
FILES_DIR.mkdir(exist_ok=True)

GROUPS_LIST = [
    "2ОИБАС1525", "2ОИБАС1625", "2ОИБАС1725",
    "2ОИБАС1825", "2ОИБАС1925", "2ОИБАС2025",
]

app = Flask(__name__)
CORS(app)





@app.route("/")
def serve_index():
    index_file = BASE_DIR / "index.html"
    if not index_file.exists():
        return f"""
        <div style="font-family: sans-serif; padding: 20px;">
            <h2 style="color: red;">Ошибка: Файл index.html не найден!</h2>
            <p>Сервер ищет его по этому пути:<br>
            <b>{index_file}</b></p>
            <p>Пожалуйста, положите файл <code>index.html</code> в эту папку и обновите страницу.</p>
        </div>
        """, 404
    return send_from_directory(BASE_DIR, "index.html")


def get_db():
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    with get_db() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS participants (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                first_name TEXT NOT NULL,
                last_name TEXT NOT NULL,
                group_name TEXT NOT NULL,
                UNIQUE(first_name, last_name, group_name)
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS submissions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                participant_id INTEGER NOT NULL,
                practice_number INTEGER NOT NULL,
                comment TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (participant_id) REFERENCES participants(id)
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS files (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                submission_id INTEGER NOT NULL,
                original_name TEXT NOT NULL,
                extension TEXT,
                size INTEGER,
                stored_name TEXT NOT NULL,
                FOREIGN KEY (submission_id) REFERENCES submissions(id)
            )
        """)


init_db()


@app.route("/api/submissions", methods=["POST"])
def handle_submission():
    group_name = request.form.get("group_name")
    first_name = request.form.get("first_name")
    last_name = request.form.get("last_name")
    practice_number = request.form.get("practice_number")
    comment = request.form.get("comment", "")

    if not all([group_name, first_name, last_name, practice_number]):
        return jsonify({"error": "Missing fields"}), 400

    with get_db() as conn:
        row = conn.execute(
            "SELECT id FROM participants WHERE first_name=? AND last_name=? AND group_name=?",
            (first_name, last_name, group_name)
        ).fetchone()

        if row:
            participant_id = row["id"]
        else:
            cur = conn.execute(
                "INSERT INTO participants (first_name, last_name, group_name) VALUES (?, ?, ?)",
                (first_name, last_name, group_name)
            )
            participant_id = cur.lastrowid

        now = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        cur = conn.execute(
            "INSERT INTO submissions (participant_id, practice_number, comment, created_at) VALUES (?, ?, ?, ?)",
            (participant_id, int(practice_number), comment, now)
        )
        submission_id = cur.lastrowid

        uploaded_files = request.files.getlist("files")
        for f in uploaded_files:
            if not f.filename:
                continue
            ext = Path(f.filename).suffix.lower().lstrip(".")
            stored_name = f"{uuid.uuid4().hex}.{ext}" if ext else uuid.uuid4().hex
            dest = FILES_DIR / stored_name

            f.save(dest)
            size = dest.stat().st_size

            conn.execute(
                "INSERT INTO files (submission_id, original_name, extension, size, stored_name) VALUES (?, ?, ?, ?, ?)",
                (submission_id, f.filename, ext, size, stored_name)
            )
    return jsonify({"status": "ok"}), 200


@app.route("/api/groups")
def get_groups():
    with get_db() as conn:
        result = []
        for group in GROUPS_LIST:
            members = conn.execute("SELECT COUNT(*) FROM participants WHERE group_name=?", (group,)).fetchone()[0]
            files = conn.execute(
                "SELECT COUNT(f.id) FROM files f JOIN submissions s ON f.submission_id=s.id JOIN participants p ON s.participant_id=p.id WHERE p.group_name=?",
                (group,)).fetchone()[0]
            result.append({"group_name": group, "members": members, "files": files})
        return jsonify(result)


@app.route("/api/groups/<group_name>/participants")
def get_participants(group_name):
    with get_db() as conn:
        parts = conn.execute("SELECT id, first_name, last_name FROM participants WHERE group_name=? ORDER BY last_name",
                             (group_name,)).fetchall()
        res = []
        for p in parts:
            stats = conn.execute(
                "SELECT COUNT(f.id), MAX(s.created_at) FROM submissions s LEFT JOIN files f ON s.id=f.submission_id WHERE s.participant_id=?",
                (p["id"],)).fetchone()
            res.append({"id": p["id"], "first_name": p["first_name"], "last_name": p["last_name"],
                        "files_count": stats[0] or 0, "last_sub": stats[1]})
        return jsonify(res)


@app.route("/api/participants/<int:pid>")
def get_participant(pid):
    with get_db() as conn:
        p = conn.execute("SELECT * FROM participants WHERE id=?", (pid,)).fetchone()
        if not p:
            return jsonify({"error": "Not found"}), 404
        subs = conn.execute("SELECT * FROM submissions WHERE participant_id=? ORDER BY created_at DESC",
                            (pid,)).fetchall()
        subs_list = []
        total_files = 0
        for s in subs:
            files = conn.execute("SELECT id, original_name, extension, size FROM files WHERE submission_id=?",
                                 (s["id"],)).fetchall()
            flist = [dict(f) for f in files]
            total_files += len(flist)
            subs_list.append(
                {"practice_number": s["practice_number"], "created_at": s["created_at"], "comment": s["comment"],
                 "files": flist})
        return jsonify({"first_name": p["first_name"], "last_name": p["last_name"], "group_name": p["group_name"],
                        "total_files": total_files, "submissions": subs_list})


@app.route("/api/files/<int:file_id>")
def serve_file(file_id):
    with get_db() as conn:
        f = conn.execute("SELECT * FROM files WHERE id=?", (file_id,)).fetchone()
        if not f:
            return "Not found", 404
        path = FILES_DIR / f["stored_name"]
        if not path.exists():
            return "Physical file not found", 404
        return send_file(path, download_name=f["original_name"], as_attachment=True)








MCP_TOKEN = os.environ.get("MCP_TOKEN", "").strip()
if not MCP_TOKEN:
    MCP_TOKEN = secrets.token_urlsafe(32)
    print("\n" + "=" * 60)
    print("⚠  MCP_TOKEN не задан — сгенерирован случайный.")
    print(f"   Токен: {MCP_TOKEN}")
    print("   Сохраните его: он нужен для подключения DeepSeek Harness.")
    print("   Чтобы зафиксировать, задайте переменную окружения MCP_TOKEN.")
    print("=" * 60 + "\n")

mcp = FastMCP("StudyMaterials")


@mcp.tool()
def list_groups() -> list:
    with get_db() as conn:
        result = []
        for group in GROUPS_LIST:
            members = conn.execute(
                "SELECT COUNT(*) FROM participants WHERE group_name=?", (group,)
            ).fetchone()[0]
            files = conn.execute(
                "SELECT COUNT(f.id) FROM files f "
                "JOIN submissions s ON f.submission_id=s.id "
                "JOIN participants p ON s.participant_id=p.id "
                "WHERE p.group_name=?", (group,)
            ).fetchone()[0]
            result.append({
                "group_name": group,
                "members": members,
                "files": files
            })
        return result


@mcp.tool()
def list_participants(group_name: str) -> list:
    with get_db() as conn:
        parts = conn.execute(
            "SELECT id, first_name, last_name FROM participants "
            "WHERE group_name=? ORDER BY last_name", (group_name,)
        ).fetchall()
        res = []
        for p in parts:
            stats = conn.execute(
                "SELECT COUNT(f.id), MAX(s.created_at) FROM submissions s "
                "LEFT JOIN files f ON s.id=f.submission_id "
                "WHERE s.participant_id=?", (p["id"],)
            ).fetchone()
            res.append({
                "id": p["id"],
                "first_name": p["first_name"],
                "last_name": p["last_name"],
                "files_count": stats[0] or 0,
                "last_sub": stats[1]
            })
        return res


@mcp.tool()
def get_participant(participant_id: int) -> dict:
    with get_db() as conn:
        p = conn.execute(
            "SELECT * FROM participants WHERE id=?", (participant_id,)
        ).fetchone()
        if not p:
            return {"error": "participant not found"}

        subs = conn.execute(
            "SELECT * FROM submissions WHERE participant_id=? "
            "ORDER BY created_at DESC", (participant_id,)
        ).fetchall()

        subs_list = []
        total_files = 0
        for s in subs:
            files = conn.execute(
                "SELECT id, original_name, extension, size FROM files "
                "WHERE submission_id=?", (s["id"],)
            ).fetchall()
            flist = [dict(f) for f in files]
            total_files += len(flist)
            subs_list.append({
                "practice_number": s["practice_number"],
                "created_at": s["created_at"],
                "comment": s["comment"],
                "files": flist
            })

        return {
            "first_name": p["first_name"],
            "last_name": p["last_name"],
            "group_name": p["group_name"],
            "total_files": total_files,
            "submissions": subs_list
        }


@mcp.tool()
def get_file_text(file_id: int) -> str:
    with get_db() as conn:
        f = conn.execute(
            "SELECT * FROM files WHERE id=?", (file_id,)
        ).fetchone()
        if not f:
            return "файл не найден"

    path = FILES_DIR / f["stored_name"]
    if not path.exists():
        return "физический файл отсутствует"

    ext = (f["extension"] or "").lower()
    text_exts = {
        "txt", "md", "py", "json", "xml", "csv", "log",
        "ini", "yml", "yaml", "html", "css", "js"
    }

    if ext in text_exts:
        try:
            return path.read_text(encoding="utf-8", errors="replace")[:50000]
        except Exception as e:
            return f"ошибка чтения: {e}"

    return (
        f"файл типа .{ext} не является текстовым. "
        f"Скачайте его через /api/files/{file_id} для внешнего анализа."
    )



class _TokenAuthMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request, call_next):
        auth = request.headers.get("authorization", "")
        if auth != f"Bearer {MCP_TOKEN}":
            return JSONResponse(
                {"error": "unauthorized"}, status_code=401
            )
        return await call_next(request)


def _build_mcp_asgi():
    asgi = mcp.streamable_http_app()
    asgi.add_middleware(_TokenAuthMiddleware)
    return asgi


def _run_mcp_server():
    try:
        asgi = _build_mcp_asgi()
        uvicorn.run(
            asgi,
            host="0.0.0.0",
            port=8001,
            log_level="warning",
        )
    except Exception as e:
        print(f"[MCP] Ошибка запуска: {e}")


if __name__ == "__main__":

    threading.Thread(target=_run_mcp_server, daemon=True).start()

    print("\n" + "=" * 60)
    print("Flask (REST для admin.py и сайта):  http://0.0.0.0:8000")
    print("MCP   (для DeepSeek Harness):      http://0.0.0.0:8001/mcp")
    print("Если открываете на этом же ПК:     http://127.0.0.1:8000")
    print("=" * 60 + "\n")

    app.run(host="0.0.0.0", port=8000, debug=False)