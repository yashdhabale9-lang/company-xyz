#!/usr/bin/env python3
"""Telegram channel -> Google Drive backup, always-on server version (Oracle Cloud VM).

Same logic as the Colab/Kaggle notebooks and the same progress list in
My Drive/.telegram_backup_private/, so it continues where they stopped.

Settings come from ~/tgbackup/config.env (loaded by the systemd service):
  TG_API_ID, TG_API_HASH, TG_SESSION, CHANNEL
After the whole channel is saved, it sleeps CHECK_EVERY_HOURS and checks again for new posts.
"""
import asyncio, json, mimetypes, os, re, shutil, sys, time
from collections import Counter

from telethon import TelegramClient
from telethon.errors import FloodWaitError
from telethon.sessions import StringSession
from telethon.tl.types import (DocumentAttributeAudio, DocumentAttributeFilename,
                               DocumentAttributeVideo, MessageMediaDocument, MessageMediaPhoto)

# ---- settings (can be changed in config.env) ----
def env(name, default=None):
    v = os.environ.get(name, default)
    if v is None or str(v).strip() == "":
        sys.exit(f"Missing setting {name} in ~/tgbackup/config.env")
    return str(v).strip()

CHANNEL = env("CHANNEL")
DRIVE_FOLDER = env("DRIVE_FOLDER", "Telegram Backup")
FILE_TYPES = env("FILE_TYPES", "video,pdf,document,photo,audio").replace(" ", "").split(",")
MAX_FILE_SIZE_GB = float(env("MAX_FILE_SIZE_GB", "4"))
SORT_INTO_SUBFOLDERS = env("SORT_INTO_SUBFOLDERS", "yes").lower() in ("yes", "true", "1")
PARALLEL_FILES = int(env("PARALLEL_FILES", "2"))
PARTS_PER_FILE = int(env("PARTS_PER_FILE", "8"))
BIG_FILE_MB = int(env("BIG_FILE_MB", "20"))
CHECK_EVERY_HOURS = float(env("CHECK_EVERY_HOURS", "6"))

HOME = os.path.expanduser("~/tgbackup")
RCLONE = shutil.which("rclone") or "/usr/bin/rclone"
CONF = os.path.join(HOME, "rclone.conf")
REMOTE = env("RCLONE_REMOTE", "gdrive")
TMP = os.path.join(HOME, "tmp")
CHUNK = 512 * 1024
FOLDER_FOR = {"video": "Videos", "pdf": "PDFs", "document": "Documents", "photo": "Photos", "audio": "Audio"}


def log(*a):
    print(time.strftime("%Y-%m-%d %H:%M:%S"), *a, flush=True)


async def rc(*args):
    p = await asyncio.create_subprocess_exec(RCLONE, "--config", CONF, *args,
                                             stdout=asyncio.subprocess.PIPE,
                                             stderr=asyncio.subprocess.PIPE)
    out, err = await p.communicate()
    return p.returncode, out.decode(), err.decode()


def classify(msg):
    m = msg.media
    if isinstance(m, MessageMediaPhoto) and m.photo:
        size = max((getattr(s, "size", 0) or 0) for s in m.photo.sizes) if m.photo.sizes else 0
        return "photo", f"photo_{msg.id}.jpg", size
    if isinstance(m, MessageMediaDocument) and m.document:
        d = m.document
        fname, kind = None, "document"
        for a in d.attributes:
            if isinstance(a, DocumentAttributeFilename): fname = a.file_name
            if isinstance(a, DocumentAttributeVideo): kind = "video"
            if isinstance(a, DocumentAttributeAudio): kind = "audio"
        mime = d.mime_type or ""
        if mime == "application/pdf" or (fname or "").lower().endswith(".pdf"): kind = "pdf"
        elif mime.startswith("video/"): kind = "video"
        elif mime.startswith("audio/"): kind = "audio"
        if mime.startswith("image/") and kind == "document" and fname is None: kind = "photo"
        if not fname:
            ext = mimetypes.guess_extension(mime) or ".bin"
            fname = f"{kind}_{msg.id}{ext}"
        return kind, fname, d.size or 0
    return None


def safe_name(msg_id, fname):
    fname = re.sub(r'[\\/:*?"<>|\x00-\x1f]', "_", fname).strip() or "file"
    stem, ext = os.path.splitext(fname)
    return f"{msg_id}_{stem[:150]}{ext}"


async def one_pass(client, entity):
    """Scan the channel and save every file not saved yet. Returns number of failures."""
    items, skipped_big = [], 0
    async for msg in client.iter_messages(entity, reverse=True):
        info = classify(msg) if msg.media else None
        if not info or info[0] not in FILE_TYPES: continue
        if info[2] > MAX_FILE_SIZE_GB * 1024**3:
            skipped_big += 1; continue
        items.append((msg, *info))
    log("Found:", dict(Counter(k for _, k, _, _ in items)),
        f"total {sum(s for *_, s in items)/1024**3:.2f} GB",
        f"(skipped {skipped_big} files over {MAX_FILE_SIZE_GB} GB)" if skipped_big else "")

    # progress list shared with Colab/Kaggle
    log_remote = f"{REMOTE}:.telegram_backup_private/done_{entity.id}.json"
    log_local = os.path.join(HOME, f"done_{entity.id}.json")
    code, out, _ = await rc("cat", log_remote)
    done = set(json.loads(out)) if code == 0 and out.strip() else set()
    if os.path.exists(log_local):           # local copy survives a Drive hiccup
        try: done |= set(json.load(open(log_local)))
        except Exception: pass

    todo = [it for it in items if it[0].id not in done]
    log(f"{len(items) - len(todo)} already saved, {len(todo)} to go")
    if not todo:
        return 0

    code, out, _ = await rc("lsjson", "-R", "--files-only", f"{REMOTE}:{DRIVE_FOLDER}")
    in_drive = {f["Path"]: f["Size"] for f in json.loads(out)} if code == 0 and out.strip() else {}

    lock = asyncio.Lock()
    async def save_log():
        async with lock:
            tmp = log_local + ".tmp"
            with open(tmp, "w") as f: json.dump(sorted(done), f)
            os.replace(tmp, log_local)
            await rc("copyto", log_local, log_remote)

    async def split_download(msg, path, size):
        total = (size + CHUNK - 1) // CHUNK
        per = (total + PARTS_PER_FILE - 1) // PARTS_PER_FILE
        with open(path, "wb") as f: f.truncate(size)
        async def part(start):
            n = min(per, total - start)
            if n <= 0: return
            with open(path, "r+b") as f:
                f.seek(start * CHUNK)
                async for piece in client.iter_download(msg.media, offset=start * CHUNK, limit=n,
                                                        request_size=CHUNK, chunk_size=CHUNK,
                                                        file_size=size):
                    f.write(piece)
        await asyncio.gather(*(part(p * per) for p in range(PARTS_PER_FILE)))
        if os.path.getsize(path) != size: raise IOError("size mismatch")

    sem = asyncio.Semaphore(PARALLEL_FILES)
    stats = {"ok": 0, "failed": 0}

    async def grab(i, msg, kind, fname, size):
        async with sem:
            rel = (f"{FOLDER_FOR[kind]}/" if SORT_INTO_SUBFOLDERS else "") + safe_name(msg.id, fname)
            if in_drive.get(rel) == size:
                done.add(msg.id); await save_log(); return
            for attempt in range(1, 4):
                local = os.path.join(TMP, os.path.basename(rel))
                try:
                    t = time.time()
                    if kind != "photo" and size > BIG_FILE_MB * 1024**2:
                        await split_download(msg, local, size)
                    else:
                        local = await client.download_media(msg, file=local)
                    code, _, err = await rc("moveto", local, f"{REMOTE}:{DRIVE_FOLDER}/{rel}",
                                            "--drive-chunk-size", "64M", "--retries", "5")
                    if code != 0: raise IOError("Drive upload failed: " + err[-300:])
                    done.add(msg.id); await save_log(); stats["ok"] += 1
                    log(f"✓ [{i}/{len(todo)}] {rel}  {size/1024**2:.1f} MB in {time.time()-t:.0f}s")
                    return
                except FloodWaitError as e:
                    log(f"Telegram asked us to wait {e.seconds}s")
                    await asyncio.sleep(e.seconds + 5)
                except Exception as e:
                    log(f"attempt {attempt} failed for {fname}: {e}")
                    await asyncio.sleep(10 * attempt)
                    try: msg = await client.get_messages(entity, ids=msg.id)
                    except Exception: pass
                finally:
                    if local and os.path.exists(local) and msg.id not in done:
                        try: os.remove(local)
                        except Exception: pass
            stats["failed"] += 1
            log(f"✗ gave up on {fname} for now; will retry next round")

    await asyncio.gather(*(grab(i, *it) for i, it in enumerate(todo, 1)))
    log(f"Round done. Saved {stats['ok']}, failed {stats['failed']}, total backed up {len(done)}.")
    return stats["failed"]


async def main():
    os.makedirs(TMP, exist_ok=True)
    if not os.path.exists(CONF):
        sys.exit(f"rclone settings not found at {CONF}")
    code, _, err = await rc("mkdir", f"{REMOTE}:{DRIVE_FOLDER}")
    if code != 0:
        sys.exit("Can't reach Google Drive with rclone: " + err[-300:])

    client = TelegramClient(StringSession(env("TG_SESSION")), int(env("TG_API_ID")), env("TG_API_HASH"),
                            flood_sleep_threshold=60, connection_retries=10, retry_delay=5)
    await client.connect()
    if not await client.is_user_authorized():
        sys.exit("TG_SESSION is not valid any more. Make a new one (see SETUP_ORACLE.md, Step 1).")
    me = await client.get_me()
    log("Logged in as:", me.first_name)
    try:
        import cryptg  # noqa: F401
        log("Fast decryption: ON")
    except ImportError:
        log("Fast decryption: OFF (works, just a bit slower)")

    name = CHANNEL.replace("https://t.me/", "").replace("t.me/", "").lstrip("@").split("/")[0]
    entity = await client.get_entity(name)
    log("Channel:", getattr(entity, "title", name))

    while True:
        failed = await one_pass(client, entity)
        wait = 0.5 if failed else CHECK_EVERY_HOURS
        log(f"Sleeping {wait} hours, then checking for new posts...")
        await asyncio.sleep(wait * 3600)


if __name__ == "__main__":
    asyncio.run(main())
print("yash dada")