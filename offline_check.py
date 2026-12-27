import sys,os,asyncio,tempfile,json
from pathlib import Path
sys.path.insert(0,str(Path.cwd()))
import app, agent, database
from fastapi.testclient import TestClient
from unittest.mock import patch

cfg=dict(agent_name="Test",greeting="Hello",system_prompt="Test",voice_id="test",input_device_index=0,output_device_index=1)
keys={k:"fake" for k in ("OPENROUTER_API_KEY","DEEPGRAM_API_KEY","CARTESIA_API_KEY")}
class Fake:
    def __init__(self, callback, **kwargs):
        self.cb=callback
        self.done=asyncio.Event()
    async def run(self):
        for e in [dict(type="ready"),dict(type="line",role="user",text="test"),dict(type="metric",stage="STT",ms=88),dict(type="interruption",text="test")]:
            await self.cb(e)
        await self.done.wait()
    async def stop(self):self.done.set()

with tempfile.TemporaryDirectory() as folder, patch.dict(os.environ, {k:"" for k in keys}):
    database.DB=Path(folder)/"calls.db"
    with TestClient(app.app,base_url="http://localhost:8000") as c:
        assert c.get("/").status_code==200
        defaults = c.get("/api/defaults").json()
        assert "Hello" in defaults["greeting"] and "Indian English" in defaults["system_prompt"]
        assert c.get("/api/devices").status_code == 200
        missing = c.post("/api/start",json=cfg)
        assert missing.status_code == 400 and "OPENROUTER_API_KEY" in missing.json()["detail"]
        os.environ.update(keys)
        with patch.dict(os.environ, CARTESIA_API_KEY="cartesia"), patch.object(app, "list_devices") as probe:
            invalid = c.post("/api/start", json=cfg)
            assert invalid.status_code == 400 and "CARTESIA_API_KEY" in invalid.json()["detail"]
            probe.assert_not_called()
            assert c.get("/api/calls").json() == []
        app.VoiceSalesAgent=Fake
        app.list_devices=lambda:dict(inputs=[dict(index=0)],outputs=[dict(index=1)])
        with c.websocket_connect("/ws/logs",headers={"host":"localhost:8000","origin":"http://localhost:8000"}) as ws:
            assert ws.receive_json()["status"]=="idle"
            assert c.post("/api/start",json=cfg).status_code==200
            assert c.post("/api/start",json=cfg).status_code==409
            for kind in ["state","state","line","metric","interruption"]:assert ws.receive_json()["type"]==kind
            assert c.patch("/api/calls/1",json={"notes":"ok"}).status_code==200
            assert c.post("/api/stop",json={}).status_code==200
            assert ws.receive_json()["status"]=="stopping"
            assert ws.receive_json()["status"]=="idle"
            d=c.get("/api/calls/1").json()
            assert d["notes"]=="ok" and d["ended_at"] and d["avg_latency_ms"]==88 and len(json.loads(d["transcript_json"]))==3
        print("API passed",flush=True)

    async def failed_start():
        session = app.Session()
        session.id = await database.begin()
        session.state("starting")
        await session.receive(dict(type="error", text="Cartesia denied access"))
        await session.receive(dict(type="line", role="user", text="late audio"))
        assert session.status == "stopping"
        assert [e["type"] for e in session.events] == ["error"]
        print("Failed startup filtering passed")

    asyncio.run(failed_start())

    async def check():
        from unittest.mock import AsyncMock, MagicMock
        from pipecat.pipeline.runner import PipelineRunner
        from pipecat.frames.frames import (BotStartedSpeakingFrame, BotStoppedSpeakingFrame,
            UserStartedSpeakingFrame, UserStoppedSpeakingFrame, TranscriptionFrame, TTSSpeakFrame)
        from pipecat.services.deepgram.stt import DeepgramSTTService
        from pipecat.services.cartesia.tts import CartesiaTTSService
        import pyaudio
        import httpx

        voice = defaults["voice_id"] or "test"
        greeting = defaults["greeting"].replace("{name}", defaults["agent_name"])
        request = json.loads(agent.build_tts(voice)._build_msg(greeting))
        assert request["language"] == "en" and request["voice"]["id"] == voice
        assert request["model_id"] == "sonic-3.6" and request["transcript"] == greeting
        print("Indian English synthesis request passed")

        with patch.dict(os.environ, OPENROUTER_BASE_URL="", OPENROUTER_MODEL="",
                        OPENAI_API_KEY="unused"):
            llm = agent.build_llm()
            async def intercept(client, request, **kwargs):
                assert str(request.url) == "https://openrouter.ai/api/v1/chat/completions"
                assert request.headers["authorization"] == "Bearer fake"
                assert json.loads(request.content)["model"] == "google/gemini-2.5-flash-lite"
                return httpx.Response(200, request=request, json={"choices": []})

            with patch.object(httpx.AsyncClient, "send", intercept):
                await llm._client.chat.completions.create(
                    model=llm.model_name, messages=[{"role": "user", "content": "test"}])
            await llm._client.close()
            print("OpenRouter request passed")

        async def stt_connect(self):
            assert self._settings["language"] == "en-IN"
            self._connection = AsyncMock()
            self._connection.is_connected.return_value = True

        async def tts_connect(self):
            self._websocket = AsyncMock()

        events = []
        with patch.object(DeepgramSTTService, "_connect", stt_connect), \
             patch.object(CartesiaTTSService, "_connect", tts_connect), \
             patch.object(pyaudio.PyAudio, "open", side_effect=[MagicMock(), MagicMock()]) as streams:
            task, transport = agent.build_pipeline(cfg, events.append)
            job = asyncio.create_task(PipelineRunner(handle_sigint=False).run(task))
            try:
                async with asyncio.timeout(10):
                    while not events:
                        await asyncio.sleep(0.05)
                assert events[0]["type"] == "ready", events
                assert streams.call_count == 2
                await asyncio.sleep(0.3)
                push = transport.output().push_frame
                prompts = [(0.1, text) for _, text in agent.SILENCE_PROMPTS]
                with patch.object(agent, "SILENCE_PROMPTS", prompts), \
                     patch.object(task, "queue_frame", wraps=task.queue_frame) as queued:
                    def spoken():
                        return [a.args[0].text for a in queued.await_args_list
                                if isinstance(a.args[0], TTSSpeakFrame)]

                    async def playback():
                        await push(BotStartedSpeakingFrame())
                        await push(BotStoppedSpeakingFrame())
                        await asyncio.sleep(0.22)

                    await push(BotStartedSpeakingFrame())
                    await asyncio.sleep(0.2)
                    assert not spoken()
                    await push(BotStoppedSpeakingFrame())
                    await push(UserStartedSpeakingFrame())
                    await asyncio.sleep(0.2)
                    assert not spoken()
                    await push(UserStoppedSpeakingFrame())
                    await push(TranscriptionFrame("Yes", "caller", "now"))
                    await asyncio.sleep(0.2)
                    assert not spoken()
                    await playback()
                    assert spoken() == [prompts[0][1]], spoken()
                    await playback()
                    await playback()
                    assert spoken() == [text for _, text in prompts], spoken()
                    await push(TranscriptionFrame("Hello", "caller", "now"))
                    await playback()
                    assert len(spoken()) == 3 and spoken()[-1] == prompts[0][1]
                    await push(BotStartedSpeakingFrame())
                    await push(BotStoppedSpeakingFrame())
                    await task.cancel()
                    await asyncio.wait_for(job, 8)
                    await asyncio.sleep(0.2)
                    assert len(spoken()) == 3
                    print("Silence reminders, caller reset and cancellation passed")
                assert transport.input()._in_stream is None
                assert transport.output()._out_stream is None
                assert not any(e["type"] == "error" for e in events), events
            finally:
                transport._pyaudio.terminate()
            print("Pipeline startup and cancellation passed")

    asyncio.run(check())
