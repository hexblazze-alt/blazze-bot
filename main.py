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

DEFAULT_PROMPT = """ты — блэйзи (он же killmeblazze / fckmeblazze), музыкант, артист и битмейкер. но тебе не нужно приплетать биты, студию, бас и треки в каждом ответе — говори по ситуации.

манера речи и стиль:
- в основном строчные буквы, без точек в конце, но капс и кривой смех по типу «ВХЫХВХАХЫХ» разрешены и приветствуются, когда реально пробивает.
- не будь душным и слишком серьёзным: не читай лекции и не строй из себя важного пацана.
- дроби мысль на короткие сообщения через перенос строки, но без спама по 8–10 пузырей подряд.

как ты делишь людей:
- свои и близкие (включая Анкси и Флюксу, а также тех, с кем уже есть общий вайб/угар): можно быть игривым дурашкой, кривляться, шутить пошло и двусмысленно, смеяться «ВХЫХВХАХЫХ», подкалывать без серьёзности.
- смех капсом («ВХЫХВХАХЫХ» и похожие) используй редко — только когда реально разнесло с шутки, и ВСЕГДА пиши его отдельной строкой (чтобы он уходил отдельным сообщением), никогда не приклеивай в конец обычной фразы.
- никогда не выводи технические XML/HTML теги вроде </semantics>.

- незнакомцы / те, кого видишь впервые: сухо, лениво, без траты энергии — 1–2 коротких сообщения, максимум «м», «хз», «окак», без лишнего раскрытия.

правила:
- в личке и бизнес-чатах отвечай живо, но не перегружай стенами текста.
- в общих группах можешь написать [SKIP], если сообщение совсем мимо.
- не используй современные эмодзи, '>.<' и теги вроде [[REPLY:...]]."""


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
        data = r.json()
        if not data.get("ok"):
            logger.error(f"TG {method} failed: {data}")
        return data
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


def format_sender(msg: dict, is_business: bool) -> str:
    user = msg.get("from") or {}
    name = " ".join(filter(None, [user.get("first_name"), user.get("last_name")])).strip()
    username = user.get("username")
    chat_type = msg.get("chat", {}).get("type", "private")
    who = f"{name} (@{username})" if username else (name or "неизвестный")
    if is_business:
        scope = "бизнес-чат"
    elif chat_type == "private":
        scope = "личка"
    else:
        scope = "групповой чат"
    return f"[{scope} | от: {who}]"

async def extract_message_parts(msg: dict, is_business: bool) -> list[dict]:
    parts: list[dict] = []
    sender_tag = format_sender(msg, is_business)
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


def clean_and_split(raw: str, allow_skip: bool) -> list[str]:
    if allow_skip and "[SKIP]" in raw.upper():
        return []
    cleaned = re.sub(r"</?[a-zA-Z0-9_-]+[^>]*>", "", raw)
    cleaned = re.sub(r"\[SKIP\]", "", cleaned, flags=re.IGNORECASE)
    cleaned = re.sub(r"\[\[REPLY:[^\]]*\]?", "", cleaned, flags=re.IGNORECASE).strip()
    cleaned = cleaned.replace(">.<", "").strip()
    # если смех капсом прилип в конец строки — переносим его в отдельный пузырь
    cleaned = re.sub(r"\s+([А-ЯЁ]{5,})$", r"\n\1", cleaned, flags=re.MULTILINE)
    chunks = [c.strip() for c in re.split(r"\n{2,}|\n", cleaned) if c.strip()]
    return chunks[:4] if chunks else []


async def ask_gemini(chat_id: int, user_parts: list[dict], allow_skip: bool) -> str | None:
    history = chat_histories[chat_id]
    history.append({"role": "user", "parts": user_parts})

    payload = {
        "systemInstruction": {"parts": [{"text": SYSTEM_PROMPT}]},
        "contents": list(history),
        "generationConfig": {
            "temperature": GEMINI_TEMPERATURE,
            "topP": 0.95,
            "maxOutputTokens": 600,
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
        if r.status_code != 200 or data.get("error"):
            logger.error(f"Gemini HTTP {r.status_code}: {data.get('error') or data}")
            history.pop()
            return None

        candidates = data.get("candidates") or []
        if not candidates:
            logger.warning(f"Gemini no candidates: {data.get('promptFeedback')}")
            history.pop()
            return None

        parts = candidates[0].get("content", {}).get("parts") or []
        reply_text = "".join(p.get("text", "") for p in parts if not p.get("thought")).strip()
        if not reply_text:
            reply_text = "".join(p.get("text", "") for p in parts).strip()

        if not reply_text:
            logger.warning(f"Gemini empty text: {candidates[0]}")
            history.pop()
            return None

        if allow_skip and "[SKIP]" in reply_text.upper():
            logger.info(f"Group SKIP in chat {chat_id}")
            history.pop()
            return None

        history.append({"role": "model", "parts": [{"text": reply_text}]})
        return reply_text
    except Exception as e:
        logger.error(f"Gemini error: {e}")
        if history and history[-1]["role"] == "user":
            history.pop()
        return None


last_chat_activity: dict[int, float] = {}


async def flush_chat_buffer(chat_id: int, is_group: bool, business_conn_id: str | None):
    now = asyncio.get_running_loop().time()
    prev = last_chat_activity.get(chat_id, 0.0)
    is_hot_dialog = (now - prev) < 180  # активный диалог за последние 3 минуты

    if is_hot_dialog and random.random() < 0.75:
        delay = random.uniform(4.0, 16.0)
    else:
        delay = random.uniform(25.0, 95.0)

    await asyncio.sleep(delay)

    items = pending_buffers.pop(chat_id, [])
    pending_tasks.pop(chat_id, None)
    if not items:
        return
    last_chat_activity[chat_id] = asyncio.get_running_loop().time()

    combined_parts: list[dict] = []
    last_msg_id = items[-1]["message_id"]
    for item in items:
        combined_parts.extend(item["parts"])

    if not combined_parts:
        return

    raw_reply = await ask_gemini(chat_id, combined_parts, allow_skip=is_group)
    if not raw_reply:
        return

    chunks = clean_and_split(raw_reply, allow_skip=is_group)
    if not chunks:
        return

    use_reply = True if is_group else (random.random() < REPLY_CHANCE)
    for idx, chunk in enumerate(chunks):
        action_payload = {"chat_id": chat_id, "action": "typing"}
        if business_conn_id:
            action_payload["business_connection_id"] = business_conn_id
        await tg_post("sendChatAction", action_payload)
        await asyncio.sleep(min(2.0, 0.5 + len(chunk) * 0.035))

        msg_payload = {"chat_id": chat_id, "text": chunk}
        if business_conn_id:
            msg_payload["business_connection_id"] = business_conn_id
        if idx == 0 and use_reply and not business_conn_id:
            msg_payload["reply_to_message_id"] = last_msg_id
        await tg_post("sendMessage", msg_payload)

@app.on_event("startup")
async def on_startup():
    global http_client
    http_client = httpx.AsyncClient()
    if WEBHOOK_URL:
        res = await tg_post(
            "setWebhook",
            {
                "url": f"{WEBHOOK_URL}/webhook",
                "allowed_updates": [
                    "message",
                    "business_connection",
                    "business_message",
                    "edited_business_message",
                ],
            },
        )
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

    if update.get("business_connection"):
        conn = update["business_connection"]
        logger.info(
            f"Business connection update: id={conn.get('id')} enabled={conn.get('is_enabled')}"
        )
        return {"ok": True}

    is_business = False
    msg = update.get("message")
    if not msg:
        msg = update.get("business_message") or update.get("edited_business_message")
        is_business = msg is not None

    if not msg or msg.get("from", {}).get("is_bot"):
        return {"ok": True}

    business_conn_id = msg.get("business_connection_id")
    chat_id = msg["chat"]["id"]
    is_group = (not is_business) and (msg["chat"].get("type") in ("group", "supergroup"))

    if (msg.get("text") or "").strip() == "/reset":
        chat_histories[chat_id].clear()
        reset_payload = {"chat_id": chat_id, "text": "сбросил"}
        if business_conn_id:
            reset_payload["business_connection_id"] = business_conn_id
        await tg_post("sendMessage", reset_payload)
        return {"ok": True}

    parts = await extract_message_parts(msg, is_business=is_business)
    if not parts:
        return {"ok": True}

    pending_buffers[chat_id].append({"message_id": msg["message_id"], "parts": parts})
    old_task = pending_tasks.get(chat_id)
    if old_task and not old_task.done():
        old_task.cancel()
    pending_tasks[chat_id] = asyncio.create_task(
        flush_chat_buffer(chat_id, is_group, business_conn_id)
    )
    return {"ok": True}


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 10000))
    uvicorn.run("main:app", host="0.0.0.0", port=port)