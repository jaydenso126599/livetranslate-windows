"""雲端串流日文辨識。

完整實作：AssemblyAI Streaming v3（預設 assemblyai-stt-3-7-realtime，
官方定位係 live captions／notetakers，支援日文；可用環境變數改模型）。
Deepgram Nova-3 只保留接口說明，見 asr.py，唔會假裝已接通。

介面約定：
- 音訊係 16kHz mono PCM s16le bytes，由 audio_queue（queue.Queue）逐 chunk 入，
  None 代表音訊結束。
- on_event(kind, ja_text, meta) 逐個 partial/final 呼叫；kind 係 "partial"/"final"。
- stop_event set 咗之後要送 Terminate 俾 AssemblyAI 先好斷線，
  因為串流按 WebSocket 連接時間收費，唔斷線會一路計錢。
"""
import asyncio
import json
import os
import queue
import time
import urllib.parse

import websockets


class CloudASRNotConfigured(Exception):
    pass


def assemblyai_url(keyterms, model=None):
    model = model or os.environ.get(
        "ASSEMBLYAI_SPEECH_MODEL", "assemblyai-stt-3-7-realtime")
    params = {
        "sample_rate": "16000",
        "encoding": "pcm_s16le",
        "speech_model": model,
        "mode": os.environ.get("ASSEMBLYAI_MODE", "balanced"),
        "include_partial_turns": "true",
        # Cut end-of-turn wait so finals land sooner (same tuning as
        # the iPad/Android apps).
        "max_turn_silence": "1200",
        "min_end_of_turn_silence_when_confident": "160",
        "end_of_turn_confidence_threshold": "0.4",
    }
    # language_codes 只適用 Universal 系列；3.7 Realtime 本身多語言自動偵測，
    # 傳咗唔支援嘅參數有機會被拒，所以按模型決定。
    if model.startswith("universal"):
        params["language_codes"] = json.dumps(["ja"])
    terms = [t.strip() for t in keyterms if t and t.strip()][:100]
    if terms:
        params["keyterms_prompt"] = json.dumps(terms, ensure_ascii=False)
    base = os.environ.get(
        "ASSEMBLYAI_WS_URL", "wss://streaming.assemblyai.com/v3/ws")
    return base + "?" + urllib.parse.urlencode(params)


async def run_assemblyai(audio_queue, stop_event, on_event, keyterms=(),
                         api_key=None):
    """跑一節 AssemblyAI 串流，直到音訊結束、stop 或連接出錯。"""
    key = api_key if api_key is not None else os.environ.get("ASSEMBLYAI_API_KEY", "")
    if not key:
        raise CloudASRNotConfigured(
            "ASSEMBLYAI_API_KEY 未設定：要 Jayden 自己申請 AssemblyAI 帳戶，"
            "將 key 填入 .env（見 CLOUD.md），程式唔會代申請")
    url = assemblyai_url(keyterms)
    headers = {"Authorization": key}  # AssemblyAI 唔用 Bearer 前綴
    session_start = None
    async with websockets.connect(url, additional_headers=headers,
                                  max_size=2 ** 22) as ws:
        async def sender():
            nonlocal session_start
            while not stop_event.is_set():
                try:
                    chunk = await asyncio.to_thread(audio_queue.get, True, 0.25)
                except queue.Empty:
                    continue
                if chunk is None:
                    break
                if session_start is None:
                    session_start = time.time()
                await ws.send(chunk)
            # 無論正常結束定中途 stop，都要 Terminate 先斷，停收費
            try:
                await ws.send(json.dumps({"type": "Terminate"}))
            except Exception:
                pass

        # Continuous narration may never pause long enough for the
        # service to end a turn; force an endpoint periodically.
        state = {"last_final": time.time(), "partial": ""}

        async def endpoint_watchdog():
            while not stop_event.is_set():
                await asyncio.sleep(0.5)
                partial = state["partial"]
                if not partial:
                    continue
                waited = time.time() - state["last_final"]
                punct = partial.rstrip().endswith(("。", "！", "？", "…"))
                if (waited > 2.5 and punct and len(partial) >= 8) or (
                        waited > 4 and len(partial) >= 18):
                    try:
                        await ws.send(json.dumps({"type": "ForceEndpoint"}))
                    except Exception:
                        return
                    state["last_final"] = time.time()

        async def receiver():
            async for raw in ws:
                try:
                    msg = json.loads(raw)
                except (TypeError, ValueError):
                    continue
                mtype = msg.get("type")
                if mtype == "Turn":
                    text = (msg.get("transcript") or "").strip()
                    if not text:
                        continue
                    kind = "final" if msg.get("end_of_turn") else "partial"
                    if kind == "final":
                        state["last_final"] = time.time()
                        state["partial"] = ""
                    else:
                        state["partial"] = text
                    meta = {"turn_order": msg.get("turn_order")}
                    words = msg.get("words") or []
                    if session_start and words:
                        end_ms = words[-1].get("end")
                        if isinstance(end_ms, (int, float)):
                            meta["latency_s"] = round(
                                time.time() - (session_start + end_ms / 1000), 2)
                    on_event(kind, text, meta)
                elif mtype in ("Error", "error"):
                    raise RuntimeError(
                        f"AssemblyAI 回報錯誤：{msg.get('error') or msg}")
                # Begin / SpeechStarted / Termination / Heartbeat 唔使出字幕

        send_task = asyncio.create_task(sender())
        recv_task = asyncio.create_task(receiver())
        watch_task = asyncio.create_task(endpoint_watchdog())
        done, pending = await asyncio.wait(
            {send_task, recv_task}, return_when=asyncio.FIRST_COMPLETED)
        # sender 完（已送 Terminate）就等 receiver 收埋最後 final/Termination，
        # 但唔好無限等；receiver 先完（連接斷）就停 sender。
        if send_task in done and recv_task in pending:
            try:
                await asyncio.wait_for(recv_task, timeout=5)
            except (asyncio.TimeoutError, Exception):
                recv_task.cancel()
        else:
            send_task.cancel()
        watch_task.cancel()
        for task in done:
            exc = task.exception()
            if exc and not isinstance(exc, asyncio.CancelledError):
                raise exc


async def run_mock_cloud(audio_queue, stop_event, on_event, keyterms=()):
    """離線 mock：唔使 key，模擬雲端 partial/final 事件俾 smoke test 用。

    收到約 1 秒音訊出 partial、約 2 秒出 final，之後循環。
    呢個只證明 pipeline 通，唔代表真雲端延遲或準確度。
    """
    chunks = 0
    while not stop_event.is_set():
        try:
            chunk = await asyncio.to_thread(audio_queue.get, True, 0.25)
        except queue.Empty:
            continue
        if chunk is None:
            break
        chunks += 1
        if chunks == 4:  # 4 x 0.25 秒
            on_event("partial", "こんにちは、AZKiです", {"mock": True})
        elif chunks >= 8:
            on_event("final", "こんにちは、AZKiです。今日は雑談配信です。",
                     {"mock": True, "latency_s": 0.0})
            chunks = 0
