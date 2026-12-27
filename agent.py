"""The Windows child owns PortAudio, provider connections and the Pipecat loop."""
import asyncio
import multiprocessing as mp
import os
import signal
from collections import deque

DEFAULT_PROMPT = """You are an AI sales assistant. Speak in warm, conversational Indian English.
Use one or two short sentences per turn. Ask one question at a time. No markdown,
bullets or emojis. Say numbers naturally in words. Be transparent that you are AI.
Ask permission to continue, learn the lead's needs, role and timeline, then offer a
demo and confirm their preferred date, time, time zone and contact method for follow-up.
Never claim an appointment is booked or invent product details. If interrupted,
yield immediately and politely address what they said. Respect refusals and opt-outs."""


SILENCE_PROMPTS = (
    (6, "Hello, can you hear me?"),
    (10, "Are you still there? If now isn't a good time, we can speak later."),
)


def build_llm():
    from pipecat.services.openrouter.llm import OpenRouterLLMService

    return OpenRouterLLMService(
        api_key=os.environ["OPENROUTER_API_KEY"].strip(),
        base_url=os.getenv("OPENROUTER_BASE_URL", "").strip() or "https://openrouter.ai/api/v1",
        model=os.getenv("OPENROUTER_MODEL", "").strip() or "google/gemini-2.5-flash-lite",
    )


def build_tts(voice_id):
    from pipecat.services.cartesia.tts import CartesiaTTSService
    from pipecat.transcriptions.language import Language

    return CartesiaTTSService(
        api_key=os.environ["CARTESIA_API_KEY"].strip(), voice_id=voice_id,
        model="sonic-3.6", params=CartesiaTTSService.InputParams(language=Language.EN),
    )


def build_pipeline(config, emit):
    from pipecat.audio.vad.silero import SileroVADAnalyzer
    from pipecat.audio.vad.vad_analyzer import VADParams
    from pipecat.frames.frames import (BotStartedSpeakingFrame, BotStoppedSpeakingFrame,
        InterruptionFrame, MetricsFrame, TTSSpeakFrame, UserStartedSpeakingFrame,
        UserStoppedSpeakingFrame, TranscriptionFrame, CancelFrame, EndFrame)
    from pipecat.metrics.metrics import TTFBMetricsData
    from pipecat.observers.base_observer import BaseObserver
    from pipecat.pipeline.pipeline import Pipeline
    from pipecat.pipeline.task import PipelineParams, PipelineTask
    from pipecat.processors.aggregators.openai_llm_context import OpenAILLMContext
    from pipecat.processors.transcript_processor import TranscriptProcessor
    from pipecat.services.deepgram.stt import DeepgramSTTService, LiveOptions
    from pipecat.transports.local.audio import LocalAudioTransport, LocalAudioTransportParams

    stt = DeepgramSTTService(api_key=os.environ["DEEPGRAM_API_KEY"],
        live_options=LiveOptions(model="nova-3", language="en-IN", interim_results=True,
                                 smart_format=True, punctuate=True))
    llm = build_llm()
    tts = build_tts(config["voice_id"])

    @tts.event_handler("on_connection_error")
    async def cartesia_error(service, error):
        # Only forward known status categories. Raw errors may contain a signed URL.
        reason = str(error).lower()
        if "401" in reason or "403" in reason:
            message = "Cartesia denied access. Check CARTESIA_API_KEY and account permissions, then restart the server."
        elif "429" in reason:
            message = "Cartesia rate limit reached. Check concurrent sessions and account limits."
        else:
            message = "Cartesia connection failed. Check network access to api.cartesia.ai and the API key."
        emit(dict(type="error", text=message))
    stages = {stt.name: "STT", llm.name: "LLM", tts.name: "TTS"}
    context = OpenAILLMContext([{"role": "system", "content":
        f"Your name is {config['agent_name']}.\n{config['system_prompt']}"}])
    agg = llm.create_context_aggregator(context)
    transport = LocalAudioTransport(LocalAudioTransportParams(
        audio_in_enabled=True, audio_out_enabled=True, audio_in_passthrough=True,
        input_device_index=config["input_device_index"],
        output_device_index=config["output_device_index"],
        vad_analyzer=SileroVADAnalyzer(params=VADParams(start_secs=0.15, stop_secs=0.45))))
    transcript = TranscriptProcessor()

    @transcript.event_handler("on_transcript_update")
    async def updated(processor, frame):
        for message in frame.messages:
            emit(dict(type="line", role=message.role, text=message.content))

    class Events(BaseObserver):
        def __init__(self):
            super().__init__()
            self.seen = deque(maxlen=128)
            self.speaking = False
            self.caller_speaking = False
            self.waiting_for_caller = False
            self.attempt = 0
            self.timer = None
            self.closed = False

        def disarm(self):
            if self.timer is not None:
                self.timer.cancel()
                self.timer = None

        def arm(self):
            self.disarm()
            if (self.closed or self.speaking or self.caller_speaking
                    or not self.waiting_for_caller or self.attempt >= len(SILENCE_PROMPTS)):
                return
            delay, text = SILENCE_PROMPTS[self.attempt]
            self.timer = asyncio.create_task(self.remind(delay, text))

        async def remind(self, delay, text):
            await asyncio.sleep(delay)
            self.timer = None
            self.attempt += 1
            # Wait for actual playback to finish before timing another check-in.
            self.waiting_for_caller = False
            await task.queue_frame(TTSSpeakFrame(text))

        def close(self):
            self.closed = True
            self.disarm()

        async def on_push_frame(self, data):
            frame = data.frame
            if not isinstance(frame, (MetricsFrame, BotStartedSpeakingFrame,
                                      BotStoppedSpeakingFrame, InterruptionFrame,
                                      UserStartedSpeakingFrame, UserStoppedSpeakingFrame,
                                      TranscriptionFrame, CancelFrame, EndFrame)):
                return
            if frame.id in self.seen:
                return
            self.seen.append(frame.id)
            if isinstance(frame, MetricsFrame):
                for m in frame.data:
                    if isinstance(m, TTFBMetricsData) and m.value > 0 and m.processor in stages:
                        emit(dict(type="metric", stage=stages[m.processor], ms=round(m.value*1000)))
            elif isinstance(frame, (CancelFrame, EndFrame)):
                self.close()
            elif isinstance(frame, UserStartedSpeakingFrame):
                self.caller_speaking = True
                self.disarm()
            elif isinstance(frame, UserStoppedSpeakingFrame):
                self.caller_speaking = False
                self.arm()
            elif isinstance(frame, TranscriptionFrame) and frame.text.strip():
                # A reply is being processed. Never prompt over a slow LLM response.
                self.disarm()
                self.attempt = 0
                self.waiting_for_caller = False
            elif isinstance(frame, BotStartedSpeakingFrame):
                self.disarm()
                self.speaking = True
                self.waiting_for_caller = True
            elif isinstance(frame, BotStoppedSpeakingFrame):
                self.speaking = False
                self.arm()
            elif isinstance(frame, InterruptionFrame) and self.speaking:
                self.speaking = False
                self.disarm()
                emit(dict(type="interruption", text="Caller interrupted the agent"))

    pipeline = Pipeline([transport.input(), stt, transcript.user(), agg.user(), llm,
                         tts, transport.output(), transcript.assistant(), agg.assistant()])
    events = Events()
    task = PipelineTask(pipeline, observers=[events], params=PipelineParams(
        allow_interruptions=True, enable_metrics=True, audio_in_sample_rate=16000,
        audio_out_sample_rate=16000))

    @task.event_handler("on_pipeline_finished")
    async def finished(task, frame):
        events.close()

    @task.event_handler("on_pipeline_started")
    async def started(task, frame):
        # In this Pipecat version provider start() can return after a failed handshake.
        if not stt._connection or not await stt._connection.is_connected():
            emit(dict(type="error", text="Deepgram could not connect. Check DEEPGRAM_API_KEY, network and account access."))
            return
        if tts._websocket is None:
            emit(dict(type="error", text="Cartesia could not connect. Check CARTESIA_API_KEY and network access."))
            return
        if not transport.input()._in_stream or not transport.output()._out_stream:
            emit(dict(type="error", text="Audio device unavailable. Close other apps and try a 16 kHz mono MME device."))
            return
        emit(dict(type="ready"))
        greeting = config["greeting"].replace("{name}", config["agent_name"])
        await task.queue_frame(TTSSpeakFrame(greeting))

    @task.event_handler("on_pipeline_error")
    async def error(task, frame):
        source = getattr(frame, "processor", None)
        stage = stages.get(getattr(source, "name", ""), "Audio or provider")
        emit(dict(type="error", text=f"{stage} failure. Check keys, model, voice ID, network and device access."))

    return task, transport


async def _session(pipe, config):
    from loguru import logger
    from pipecat.pipeline.runner import PipelineRunner

    # Avoid logging provider URLs, generated speech and transcripts to the console.
    logger.remove()

    def audio_error(message):
        exc = message.record["exception"]
        if exc and isinstance(exc.value, OSError) and any(
                word in str(exc.value).lower() for word in ("paerror", "device", "sample rate", "channel", "-99")):
            pipe.send(dict(type="error", text="Audio device busy or unsupported. Close other audio apps, check microphone permissions and try MME."))

    logger.add(audio_error, level="ERROR", diagnose=False)
    task, transport = build_pipeline(config, pipe.send)
    runner = PipelineRunner(handle_sigint=False)

    async def watch():
        while not pipe.poll():
            await asyncio.sleep(0.05)
        await task.cancel()

    watcher = asyncio.create_task(watch())
    try:
        await runner.run(task)
    finally:
        watcher.cancel()
        await asyncio.gather(watcher, return_exceptions=True)
        # LocalAudioTransport 0.0.92 closes streams but retains the PortAudio host.
        transport._pyaudio.terminate()


def _worker(pipe, config):
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    try:
        asyncio.run(_session(pipe, config))
    except (ImportError, ModuleNotFoundError) as exc:
        pipe.send(dict(type="error", text=f"Cannot load {exc.name}. Reinstall requirements and check Windows runtime libraries."))
    except Exception as exc:
        pipe.send(dict(type="error", text=f"Session failed ({type(exc).__name__}). Check device availability, provider configuration and network."))
    finally:
        pipe.close()


class VoiceSalesAgent:
    def __init__(self, *, input_device_index, output_device_index, system_prompt,
                 voice_id, agent_name, greeting, callback):
        self.config = dict(input_device_index=input_device_index, output_device_index=output_device_index,
                           system_prompt=system_prompt, voice_id=voice_id, agent_name=agent_name, greeting=greeting)
        self.callback = callback
        self.stopping = asyncio.Event()
        self.done = asyncio.Event()

    async def stop(self):
        self.stopping.set()
        await self.done.wait()

    async def run(self):
        ctx = mp.get_context("spawn")
        parent, child = ctx.Pipe()
        proc = ctx.Process(target=_worker, args=(child, self.config), daemon=True)
        clock = asyncio.get_running_loop().time
        deadline = clock() + 75
        ready = sent = False
        try:
            proc.start()
            child.close()
            while True:
                if self.stopping.is_set() and not sent:
                    sent = True
                    deadline = clock() + 4
                    try:
                        parent.send("stop")
                    except OSError:
                        break
                if clock() > deadline:
                    if not sent:
                        await self.callback(dict(type="error", text="Startup timed out. Close other audio apps, try MME devices and check network access."))
                        self.stopping.set()
                    break
                # On Windows a closing pipe may fail during poll as well as recv.
                try:
                    event = parent.recv() if parent.poll() else None
                except (EOFError, OSError):
                    break
                if event is not None:
                    if sent:
                        continue
                    if event["type"] == "ready":
                        ready = True
                        if sent:
                            continue
                        deadline = float("inf")
                    elif event["type"] == "error":
                        self.stopping.set()
                    await self.callback(event)
                elif not proc.is_alive():
                    break
                else:
                    await asyncio.sleep(0.025)
            if not self.stopping.is_set() and (not ready or proc.exitcode):
                await self.callback(dict(type="error", text="Audio worker exited. Check device access and 16 kHz mono support."))
        finally:
            parent.close()
            child.close()
            if proc.pid:
                await asyncio.to_thread(proc.join, 0.4)
                if proc.is_alive():
                    proc.kill()
                    await asyncio.to_thread(proc.join, 1)
            self.done.set()
