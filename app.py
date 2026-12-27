import asyncio
import logging
import os
import sqlite3
from contextlib import asynccontextmanager
from pathlib import Path

from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, ConfigDict, Field
from starlette.middleware.trustedhost import TrustedHostMiddleware

import database as db
from agent import DEFAULT_PROMPT, VoiceSalesAgent
from audio_devices import list_devices

ROOT = Path(__file__).resolve().parent
load_dotenv(ROOT / ".env")
ORIGINS = {"http://localhost:8000", "http://127.0.0.1:8000"}
log = logging.getLogger("uvicorn.error")


class Settings(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")
    input_device_index: int = Field(ge=0)
    output_device_index: int = Field(ge=0)
    agent_name: str = Field(min_length=1, max_length=80)
    system_prompt: str = Field(min_length=1, max_length=12000)
    voice_id: str = Field(min_length=1, max_length=200)
    greeting: str = Field(min_length=1, max_length=600)


class Notes(BaseModel):
    notes: str = Field(max_length=5000)


class Session:
    def __init__(self):
        self.lock = asyncio.Lock()
        self.clients = set()
        self.agent = self.job = self.id = None
        self.events = []
        self.status = "idle"

    def publish(self, event):
        for queue in self.clients.copy():
            if queue.full():
                self.clients.discard(queue)
                while not queue.empty():
                    queue.get_nowait()
                queue.put_nowait(None)
            else:
                queue.put_nowait(event)

    def state(self, status):
        self.status = status
        self.publish(dict(type="state", status=status, id=self.id))

    async def receive(self, event):
        if self.status == "stopping":
            return
        if event["type"] == "ready":
            if self.status == "starting":
                self.state("live")
            return
        if event["type"] == "error":
            self.state("stopping")
        elif self.status != "live":
            return
        event["at"] = db.now()
        self.events.append(event)
        self.publish(event)
        await db.save(self.id, self.events)

    async def run(self):
        try:
            await self.agent.run()
        except sqlite3.Error:
            log.exception("Call checkpoint failed")
            self.publish(dict(type="error", text="Could not update calls.db. Check disk space and write access."))
        except Exception as exc:
            log.exception("Session failed")
            if not any(e["type"] == "error" for e in self.events):
                self.publish(dict(type="error", text=f"Voice session ended unexpectedly ({type(exc).__name__}). Check the server log."))
        finally:
            try:
                await db.save(self.id, self.events, ended=True)
            except Exception:
                log.exception("Call could not be saved")
                self.publish(dict(type="error", text="Call save failed. Check disk space and calls.db."))
            self.agent = None
            self.state("idle")

    async def stop(self):
        async with self.lock:
            if self.agent:
                self.state("stopping")
                await self.agent.stop()
                await self.job


session = Session()


@asynccontextmanager
async def lifespan(app):
    await db.setup()
    try:
        yield
    finally:
        await session.stop()


app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None)
app.add_middleware(TrustedHostMiddleware, allowed_hosts=["localhost", "127.0.0.1"])


@app.middleware("http")
async def local_only(request: Request, call_next):
    if request.headers.get("origin") not in ORIGINS | {None}:
        return JSONResponse({"detail": "Local access only"}, status_code=403)
    if request.method in ("POST", "PATCH") and request.headers.get("content-type", "").split(";")[0] != "application/json":
        return JSONResponse({"detail": "JSON required"}, status_code=415)
    response = await call_next(request)
    response.headers["Cache-Control"] = "no-store"
    response.headers["X-Frame-Options"] = "DENY"
    return response


@app.get("/")
async def dashboard():
    return FileResponse(ROOT / "templates" / "index.html")


@app.get("/api/defaults")
async def defaults():
    return dict(agent_name="Krishna", greeting="Hello, I'm {name}, an AI sales assistant. Is now a good time for a quick question?",
                system_prompt=DEFAULT_PROMPT, voice_id=os.getenv("CARTESIA_VOICE_ID", ""))


@app.get("/api/devices")
async def devices():
    try:
        return await asyncio.wait_for(asyncio.to_thread(list_devices), 8)
    except Exception:
        raise HTTPException(503, "Cannot access audio devices. Check PyAudio, Windows microphone access and your headset.")


@app.post("/api/start")
async def start(settings: Settings):
    async with session.lock:
        if session.agent:
            raise HTTPException(409, "A call is already active.")
        missing = [k for k in ("DEEPGRAM_API_KEY", "OPENROUTER_API_KEY", "CARTESIA_API_KEY")
                   if not os.getenv(k, "").strip()]
        if missing:
            raise HTTPException(400, "Set " + ", ".join(missing) + " in .env and restart the server.")
        key = os.environ["CARTESIA_API_KEY"].strip()
        if key.casefold() in {"cartesia", "your_key", "your-key", "your key", "your_api",
                              "test_key", "xxxxxxxx", "your_api_key", "your_cartesia_api_key",
                              "<your api key here>"} or key == settings.voice_id:
            raise HTTPException(400, "Replace CARTESIA_API_KEY in .env with the secret key from Cartesia’s API Keys page. Keep the voice ID separate, then restart the server.")
        available = await devices()
        for key, index in [("inputs", settings.input_device_index), ("outputs", settings.output_device_index)]:
            if not any(d["index"] == index for d in available[key]):
                raise HTTPException(400, f"Device missing from {key}. Refresh devices and select again.")
        session.id = await db.begin()
        session.events = []
        session.agent = VoiceSalesAgent(**settings.model_dump(), callback=session.receive)
        session.state("starting")
        session.job = asyncio.create_task(session.run())
        return {"id": session.id}


@app.post("/api/stop")
async def stop():
    await session.stop()
    return {"status": "idle"}


@app.get("/api/calls")
async def calls(before: int = 2**63-1):
    return await db.history(before)


@app.get("/api/calls/{call_id}")
async def detail(call_id: int):
    rows = await db.history(None, call_id)
    if not rows:
        raise HTTPException(404, "Call not found")
    return rows[0]


@app.patch("/api/calls/{call_id}")
async def annotate(call_id: int, body: Notes):
    if not await db.notes(call_id, body.notes):
        raise HTTPException(404, "Call not found")
    return {"saved": True}


@app.websocket("/ws/logs")
async def logs(ws: WebSocket):
    if ws.headers.get("origin") not in ORIGINS:
        await ws.close(code=1008)
        return
    await ws.accept()
    queue = asyncio.Queue(256)
    session.clients.add(queue)

    async def send():
        await ws.send_json(dict(type="snapshot", status=session.status, id=session.id, events=session.events))
        while (event := await queue.get()) is not None:
            await ws.send_json(event)
        await ws.close(code=1013)

    async def listen():
        while True:
            await ws.receive_text()

    tasks = [asyncio.create_task(fn()) for fn in (send, listen)]
    try:
        await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    except WebSocketDisconnect:
        pass
    finally:
        session.clients.discard(queue)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="127.0.0.1", port=8000)
