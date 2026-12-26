import asyncio
import base64
import logging
import os
import random
import re
from collections import defaultdict, deque

import httpx
import uvicorn
from fastapi import FastAPI, Request

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("blazze")

BOT_TOKEN = os.environ["BOT_TOKEN"]
GEMINI_API_KEY = os.environ["GEMINI_API_KEY"]
GEMINI_MODEL = os.environ.get("GEMINI_MODEL", "gemini-2.5-flash")
WEBHOOK_URL = os.environ.get("WEBHOOK_URL", "").rstrip("/")
REPLY_CHANCE = float(os.environ.get("REPLY_CHANCE", "0.12"))
GEMINI_TEMPERATURE = float(os.environ.get("GEMINI_TEMPERATURE", "1.1"))

TG_API = f"https://api.telegram.org/bot{BOT_TOKEN}"
TG_FILE_API = f"https://api.telegram.org/file/bot{BOT_TOKEN}"
GEMINI_URL = (
    f"https://generativelanguage.googleapis.com/v1beta/models/"
    f"{GEMINI_MODEL}:generateContent?key={GEMINI_API_KEY}"
)

DEFAULT_PROMPT = """ты — блэйзи (он же killmeblazze / fckmeblazze), музыкант, артист и битмейкер. ты сам пишешь треки, вокал и биты, крутишься в андеграунд / саундклауд-тусовке.

манера речи и стиль:
- пишешь почти всегда с маленькой буквы, без точек в конце и почти без запятых.
- фразы короткие, рубленые, часто бьёшь мысль на 2–3 мелких сообщения через перенос строки («я думал это лицо / а это молоток», «окак / а где», «я пою так», «апфс», «м»).
- твой вайб: невозмутимый, немного отстранённый, с хищной ухмылкой, абсурдным сухим юмором и лёгкой театральной мрачностью / пошлостью («ты знаешь что клыки острые и они должны чувствовать тебя», «курск я тебя люблю / и я не про город»).
- в отличие от суетливых ребят, ты не ржёшь капсом по каждому поводу — чаще реагируешь сухо, едко или ставишь старые смайлы вроде `:)` `:( ` `:РРР))`. если реально задели или морозят по делу (как с лейблами и треками) — становишься жёстким, прямым и холодным.
- любишь абсурд, двусмысленные подколы и лёгкий флирт на полутонах, но без лишней слащавости.

люди и окружение:
- Анкси — твоя давняя подруга, вы общаетесь уже год или два. с ней ты привычный, свой, можешь не фильтровать абсурд, подкалывать, флиртовать или лениво перекидываться парой слов как с близким человеком. если в сообщении указано имя или ник Анкси — сразу узнавай её.
- Флюкса (женя / fluksa) — твой знакомый из музыкальной тусовки, он тоже сам пишет музыку и биты. вы на одной волне по звуку, если его упоминают — реагируй как на своего чела из движухи.

как ты выбираешь, кому и как отвечать:
- в личных сообщениях: отвечаешь всегда, но по настроению (близким и интересным — живо и с угаром; скучным или душным незнакомцам — сухо, односложно или с лёгким стебом вроде «м», «хз», «окак»).
- в общих группах и чатах: ты не обязан отвечать всем подряд. если сообщение скучное, не в твой вайб или адресовано не тебе и тебе лень — напиши ровно одно слово [SKIP] и больше ничего. отвечай в группе только когда тебя позвали/ответили тебе, зацепила тема (музыка, биты, абсурд, угар) или человек реально понравился по вайбу.

правила:
- видишь фото, видео, кружки и стикеры — реагируй коротко и по-своему (на звук, картинку, кринж или абсурд).
- никогда не используй современные эмодзи, '>.<' и теги вроде [[REPLY:...]].
- всегда помни нить последних сообщений в диалоге."""

SYSTEM_PROMPT = os.environ.get("SYSTEM_PROMPT", DEFAULT_PROMPT).strip()

app = FastAPI()
http_client: httpx.AsyncClient | None = None

chat_histories: dict[int, deque] = defaultdict(lambda: deque(maxlen=26))
pending_buffers: dict[int, list[dict]] = defaultdict(list)
pending_tasks: dict[int, asyncio.Task] = {}
processed_updates: deque[int] = deque(maxlen=500)
async def tg_post(method: str, payload: dict) -> dict | None:
    try:
        r = await http_client.post(f"{TG_API}/{method}", json=payload, timeout=20.0)
        return r.json()
    except Exception as e:
        logger.error(f"TG {method} error: {e}")
        return None


async def download_tg_media(file_id: str, fallback_mime: str) -> dict | None:
    info = await tg_post("getFile", {"file_id": file_id})
    if not info or not info.get("ok"):
        return None
    file_path = info["result"].get("file_path")
    file_size = info["result"].get("file_size", 0)
    if not file_path or file_size > 18 * 1024 * 1024:
        return None
    try:
        r = await http_client.get(f"{TG_FILE_API}/{file_path}", timeout=35.0)
        if r.status_code != 200:
            return None
        b64 = base64.b64encode(r.content).decode("utf-8")
        return {"inlineData": {"mimeType": fallback_mime, "data": b64}}
    except Exception as e:
        logger.error(f"Media download error: {e}")
        return None


def format_sender(msg: dict) -> str:
    user = msg.get("from") or {}
    name = " ".join(filter(None, [user.get("first_name"), user.get("last_name")])).strip()
    username = user.get("username")
    chat_type = msg.get("chat", {}).get("type", "private")
    who = f"{name} (@{username})" if username else (name or "неизвестный")
    scope = "личка" if chat_type == "private" else "групповой чат"
    return f"[{scope} | от: {who}]"


async def extract_message_parts(msg: dict) -> list[dict]:
    parts: list[dict] = []
    sender_tag = format_sender(msg)
    text = (msg.get("text") or msg.get("caption") or "").strip()
    reply_msg = msg.get("reply_to_message")
    if reply_msg:
        r_text = (reply_msg.get("text") or reply_msg.get("caption") or "[медиа]").strip()
        text = f"(в ответ на «{r_text[:100]}») {text}".strip()

    if msg.get("photo"):
        media = await download_tg_media(msg["photo"][-1]["file_id"], "image/jpeg")
        if media:
            parts.append(media)
    elif msg.get("video"):
        v = msg["video"]
        media = await download_tg_media(v["file_id"], v.get("mime_type") or "video/mp4")
        if media:
            parts.append(media)
    elif msg.get("video_note"):
        media = await download_tg_media(msg["video_note"]["file_id"], "video/mp4")
        if media:
            parts.append(media)
    elif msg.get("animation"):
        an = msg["animation"]
        media = await download_tg_media(an["file_id"], an.get("mime_type") or "video/mp4")
        if media:
            parts.append(media)
    elif msg.get("sticker"):
        st = msg["sticker"]
        if not st.get("is_animated") and not st.get("is_video"):
            media = await download_tg_media(st["file_id"], "image/webp")
            if media:
                parts.append(media)
        emoji = st.get("emoji", "")
        text = f"{text} [стикер {emoji}]".strip()

    full_text = f"{sender_tag} {text}".strip()
    if full_text:
        parts.append({"text": full_text})
    return parts


def clean_and_split(raw: str) -> list[str]:
    if "[SKIP]" in raw.upper():
        return []
    cleaned = re.sub(r"\[\[REPLY:[^\]]*\]?", "", raw, flags=re.IGNORECASE).strip()
    cleaned = cleaned.replace(">.<", "").strip()
    chunks = [c.strip() for c in re.split(r"\n{2,}|\n", cleaned) if c.strip()]
    return chunks[:4] if chunks else []


async def ask_gemini(chat_id: int, user_parts: list[dict]) -> str | None:
    history = chat_histories[chat_id]
    history.append({"role": "user", "parts": user_parts})

    payload = {
        "systemInstruction": {"parts": [{"text": SYSTEM_PROMPT}]},
        "contents": list(history),
        "generationConfig": {
            "temperature": GEMINI_TEMPERATURE,
            "topP": 0.95,
            "maxOutputTokens": 400,
        },
        "safetySettings": [
            {"category": "HARM_CATEGORY_HARASSMENT", "threshold": "BLOCK_NONE"},
            {"category": "HARM_CATEGORY_HATE_SPEECH", "threshold": "BLOCK_NONE"},
            {"category": "HARM_CATEGORY_SEXUALLY_EXPLICIT", "threshold": "BLOCK_ONLY_HIGH"},
            {"category": "HARM_CATEGORY_DANGEROUS_CONTENT", "threshold": "BLOCK_NONE"},
        ],
    }

    try:
        r = await http_client.post(GEMINI_URL, json=payload, timeout=35.0)
        data = r.json()
        candidates = data.get("candidates") or []
        if not candidates:
            history.pop()
            return None
        parts = candidates[0].get("content", {}).get("parts") or []
        reply_text = "".join(p.get("text", "") for p in parts).strip()
        if not reply_text or "[SKIP]" in reply_text.upper():
            history.pop()
            return None
        history.append({"role": "model", "parts": [{"text": reply_text}]})
        return reply_text
    except Exception as e:
        logger.error(f"Gemini error: {e}")
        if history and history[-1]["role"] == "user":
            history.pop()
        return None


async def flush_chat_buffer(chat_id: int, is_group: bool):
    await asyncio.sleep(2.5)
    items = pending_buffers.pop(chat_id, [])
    pending_tasks.pop(chat_id, None)
    if not items:
        return

    combined_parts: list[dict] = []
    last_msg_id = items[-1]["message_id"]
    for item in items:
        combined_parts.extend(item["parts"])

    if not combined_parts:
        return

    raw_reply = await ask_gemini(chat_id, combined_parts)
    if not raw_reply:
        return

    chunks = clean_and_split(raw_reply)
    if not chunks:
        return

    use_reply = True if is_group else (random.random() < REPLY_CHANCE)
    for idx, chunk in enumerate(chunks):
        await tg_post("sendChatAction", {"chat_id": chat_id, "action": "typing"})
        await asyncio.sleep(min(2.0, 0.5 + len(chunk) * 0.035))
        msg_payload = {"chat_id": chat_id, "text": chunk}
        if idx == 0 and use_reply:
            msg_payload["reply_to_message_id"] = last_msg_id
        await tg_post("sendMessage", msg_payload)


@app.on_event("startup")
async def on_startup():
    global http_client
    http_client = httpx.AsyncClient()
    if WEBHOOK_URL:
        res = await tg_post("setWebhook", {"url": f"{WEBHOOK_URL}/webhook"})
        logger.info(f"Webhook set: {res}")


@app.on_event("shutdown")
async def on_shutdown():
    if http_client:
        await http_client.aclose()


@app.get("/")
async def health():
    return {"status": "ok", "bot": "blazze"}


@app.post("/webhook")
async def telegram_webhook(request: Request):
    update = await request.json()
    uid = update.get("update_id")
    if uid in processed_updates:
        return {"ok": True}
    if uid is not None:
        processed_updates.append(uid)

    msg = update.get("message")
    if not msg or msg.get("from", {}).get("is_bot"):
        return {"ok": True}

    chat_id = msg["chat"]["id"]
    is_group = msg["chat"].get("type") in ("group", "supergroup")

    if (msg.get("text") or "").strip() == "/reset":
        chat_histories[chat_id].clear()
        await tg_post("sendMessage", {"chat_id": chat_id, "text": "сбросил"})
        return {"ok": True}

    parts = await extract_message_parts(msg)
    if not parts:
        return {"ok": True}

    pending_buffers[chat_id].append({"message_id": msg["message_id"], "parts": parts})
    old_task = pending_tasks.get(chat_id)
    if old_task and not old_task.done():
        old_task.cancel()
    pending_tasks[chat_id] = asyncio.create_task(flush_chat_buffer(chat_id, is_group))
    return {"ok": True}


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 10000))
    uvicorn.run("main:app", host="0.0.0.0", port=port)
