# Relay voice sales agent

A single-user Windows console for one call at a time. The dashboard, audio routing and SQLite storage run locally. Deepgram receives microphone audio, the configured chat provider receives conversation text, and Cartesia receives text to speak. These services require internet access and may incur charges. Test with a consenting participant. Disclose the AI and transcription before collecting information.

## PowerShell setup

Use 64-bit Python 3.11 or 3.12. The example uses 3.12. From this project folder, run

```powershell
Set-Location 'D:\RSL\Development Projects\AI Voice Agent'
if (!(Test-Path .\.venv\Scripts\python.exe)) { py -3.12 -m venv .venv }
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m pip check
if (!(Test-Path .env)) { Copy-Item .env.example .env }
notepad .env
```

Fill in the Deepgram and Cartesia keys, a Cartesia voice ID and your [OpenRouter key](https://openrouter.ai/settings/keys) in `OPENROUTER_API_KEY`. Choose a voice suited to Indian English. Keep `OPENROUTER_BASE_URL=https://openrouter.ai/api/v1`. The default is [Gemini 2.5 Flash Lite](https://openrouter.ai/google/gemini-2.5-flash-lite). To switch models, set `OPENROUTER_MODEL` to a streaming chat model's full OpenRouter ID. OpenRouter and its selected model provider receive conversation text. No separate OpenAI account or key is required. Save the file, then run

```powershell
.\.venv\Scripts\python.exe app.py
```

Open [localhost:8000](http://localhost:8000). Keep one server process on loopback. Anyone with access to this local dashboard can read calls and operate audio. Restart after editing the environment. The commands use the virtual environment directly, so PowerShell script activation is optional.

## Indian English calls

The default voice is Cartesia Krishna (Indian English). Deepgram Nova-3 uses `en-IN` for transcription. Cartesia Sonic 3.6 speaks the English greeting, replies and silence reminders in Krishna’s voice. Restart the server and refresh the dashboard to load new defaults.

## First test

1. In Windows Sound settings, confirm your microphone level moves and play a test tone in your headphones. Allow desktop microphone access under Privacy & security. Avoid speakers that feed the agent's voice back into the microphone.
2. Select the microphone as input and headphones as output. Try MME first if several host APIs list the same hardware. The dropdown shows the device's default rate. The app opens both directions at 16 kHz mono. Use a compatible shared-mode endpoint if opening fails.
3. Customize the prompt with verified product details, pricing and qualification questions. The greeting replaces `{name}` with the agent name. Click **Start call**, wait for the greeting, then speak over it to test Can we interruption. First startup can take a minute. The agent requests a demo time for manual follow-up. No calendar or dialer is connected.
4. Click **Stop call** before unplugging devices. Closing the tab leaves the call running. Use **Save notes** before starting another call. Open **Call history** to review or edit a lead. Ctrl+C stops the server and requests cancellation. A stuck audio worker is terminated after a short grace period.

### If the caller stays silent

After the greeting or a reply finishes playing, the agent waits six seconds before asking “Hello, can you hear me?” If there is still no answer ten seconds after that prompt finishes, it checks in once more. It then waits quietly. Caller speech pauses the timer and a transcribed reply resets the two attempts. Use **Stop call** to end the local session. The app cannot hang up the phone.

## Personal phone call

Place the call manually. The audio path must carry the remote person's voice to a PC recording endpoint and PC playback to the phone's microphone path.

- **Bluetooth** — Pair the phone or headset, then run `mmsys.cpl`. Check both Recording and Playback during a test call. Look for Hands-Free, Headset or AG Audio endpoints. Recent drivers may show one combined name. Select the recording endpoint whose meter follows the remote caller and the playback endpoint routed to the call's outgoing audio. A headset paired only to the PC normally exposes its own mic and earpiece. Pairing a phone alone does not guarantee a two-way call bridge. If your calling app exposes device selectors, use two separate virtual audio cables, routing its speaker to agent input and agent output to its microphone.
- **Wired** — Use a CTIA TRRS headset breakout on the phone or a headset-compatible USB adapter. Connect the phone headphone output to PC line-in. Feed PC playback through a suitable attenuating, isolated line-to-mic adapter to the phone mic contact. A passive headphone duplicator cannot do this. Start at low volume. A USB audio interface can supply missing line inputs or outputs. Disable “Listen to this device” and direct monitoring to prevent feedback.

Refresh after connecting hardware. Verify both directions independently with the other participant. Close apps holding an endpoint exclusively if it is busy.

## Storage and checks

The app creates `calls.db` alongside the code. It stores UTC timestamps, final transcript turns, interruption and error events, service timings and manually saved notes in plaintext. Protect the file and `.env` with Windows account permissions. No raw audio is saved by the application. Dashboard settings reset on reload. Each metric is the latest positive Pipecat time to first byte. The history average pools these samples across services and does not measure total conversational delay. A session left open by a crash is marked ended at the next server start.

```powershell
.\.venv\Scripts\python.exe -m py_compile app.py agent.py database.py audio_devices.py offline_check.py
.\.venv\Scripts\python.exe offline_check.py
```

The offline check uses a temporary database, enumerates audio devices, and mocks provider connections and audio streams. Live credentials, physical routing, actual latency and interruption quality require a separate call test.
