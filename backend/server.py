"""VTuber 直播即時翻譯後端（本地 / 雲端兩條路線共用）。

流程：貼 YouTube 直播 link -> yt-dlp 拎音訊串流 URL -> ffmpeg 轉 16kHz mono PCM
-> 辨識（本地 faster-whisper 分段，或 AssemblyAI 雲端串流 partial/final）
-> final 先用 DeepL 譯繁中（partial 直通日文，慳字數同延遲）
-> WebSocket 推去前端字幕浮層。

前端同 WebSocket 用同一個 port（預設 8000，路徑 / 同 /ws），
方便 iPad 經同 Wi-Fi、Tailscale 或 Cloudflare Tunnel 連入，
唔使開兩個 port，HTTPS 隧道亦唔會有 mixed-content 問題。

用法：python backend/server.py（設定讀 .env，見 CLOUD.md / README.md）
注意：雲端 VM IP 捉 YouTube 音訊可能會撞 bot 檢查（見 FEASIBILITY.md），
建議屋企 PC 行後端捉聲，辨識/翻譯先上雲端。
"""
import asyncio
import hmac
import json
import os
import base64
import queue
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path

import numpy as np
import websockets
from websockets.datastructures import Headers
from websockets.http11 import Response

from asr import make_asr
from cloud_asr import run_assemblyai, run_mock_cloud
from translate import make_translator

FROZEN = getattr(sys, "frozen", False)
ROOT = (Path(sys.executable).resolve().parent if FROZEN
        else Path(__file__).resolve().parent.parent)

# 前端頁面內嵌：唔使依賴 frontend 資料夾，單一 server.py 就行到。
FRONTEND_HTML = '<!DOCTYPE html>\n<html lang="zh-Hant">\n<head>\n<meta charset="utf-8">\n<meta name="viewport" content="width=device-width, initial-scale=1">\n<title>VTuber 直播即時翻譯</title>\n<link rel="manifest" href="/manifest.json">\n<link rel="apple-touch-icon" href="/icon-192.png">\n<meta name="theme-color" content="#111111">\n<meta name="mobile-web-app-capable" content="yes">\n<meta name="apple-mobile-web-app-capable" content="yes">\n<meta name="apple-mobile-web-app-status-bar-style" content="black-translucent">\n<meta name="apple-mobile-web-app-title" content="直播翻譯">\n<style>\n  body { margin:0; font-family:system-ui,sans-serif; background:#111; color:#eee; }\n  header { display:flex; gap:.5rem; padding:.6rem; flex-wrap:wrap; align-items:center; }\n  input[type=url] { flex:1; min-width:220px; padding:.55rem; font-size:1rem; border-radius:.4rem; border:1px solid #444; background:#222; color:#eee; }\n  button { padding:.55rem 1rem; font-size:1rem; border-radius:.4rem; border:0; background:#e33; color:#fff; }\n  #stage { position:relative; width:min(100%, calc((100vh - 118px) * 16 / 9)); aspect-ratio:16/9; background:#000; margin:0 auto; }\n  #player { position:absolute; inset:0; }\n  #stage iframe { position:absolute; inset:0; width:100%; height:100%; border:0; }\n  #subs { position:absolute; left:0; right:0; bottom:4%; text-align:center; pointer-events:none; padding:0 4%; }\n  #zh { display:inline-block; font-size:clamp(24px,4.6vw,48px); font-weight:700; line-height:1.35;\n        background:rgba(0,0,0,.72); padding:.15em .5em; border-radius:.3em; }\n  #zh.partial { opacity:.65; font-weight:400; }\n  #ja { font-size:clamp(16px,2.4vw,24px); opacity:.85; text-shadow:0 1px 3px #000; margin-top:.3rem; }\n  #bar { display:flex; gap:1rem; padding:.6rem; align-items:center; flex-wrap:wrap; font-size:.9rem; }\n  #history { padding:0 .8rem 1rem; opacity:.75; font-size:.95rem; line-height:1.6; }\n  .mode-btn { background:#333; padding:.4rem .8rem; font-size:.9rem; }\n  .mode-btn.active { background:#e33; }\n  @media (max-width: 700px) {\n    header { flex-direction:column; align-items:stretch; }\n    input[type=url] { min-width:0; }\n    #stage { width:100%; }\n    #zh { font-size:26px; }\n    #ja { font-size:16px; }\n    #bar { flex-direction:column; align-items:flex-start; gap:.5rem; }\n  }\n</style>\n</head>\n<body>\n<header>\n  <input id="url" type="url" placeholder="貼 YouTube 直播 link（例如 AZKi 直播）">\n  <button id="go">開始翻譯</button>\n</header>\n<div id="setup" style="display:none; padding:.8rem; background:#1c1c1c; border-bottom:1px solid #333;">\n  <div style="margin-bottom:.5rem;">第一次用：登入你嘅帳戶，key 會自動同步落嚟，之後一鍵就用到。</div>\n  <input id="suEmail" type="email" placeholder="電郵" style="padding:.5rem; margin:.2rem; background:#222; color:#eee; border:1px solid #444; border-radius:.4rem;">\n  <input id="suPass" type="password" placeholder="登入密碼" style="padding:.5rem; margin:.2rem; background:#222; color:#eee; border:1px solid #444; border-radius:.4rem;">\n  <input id="suPhrase" type="password" placeholder="備份密碼" style="padding:.5rem; margin:.2rem; background:#222; color:#eee; border:1px solid #444; border-radius:.4rem;">\n  <button id="suLogin">登入同步</button>\n  <div style="margin:.6rem 0 .3rem; opacity:.8;">或者直接貼 key：</div>\n  <input id="suAk" type="password" placeholder="AssemblyAI key" style="padding:.5rem; margin:.2rem; background:#222; color:#eee; border:1px solid #444; border-radius:.4rem;">\n  <input id="suDk" type="password" placeholder="DeepL key" style="padding:.5rem; margin:.2rem; background:#222; color:#eee; border:1px solid #444; border-radius:.4rem;">\n  <button id="suKeys">儲存 key</button>\n  <div id="suMsg" style="margin-top:.4rem;"></div>\n</div>\n<div id="stage">\n  <div id="player"></div>\n  <div id="subs"><span id="zh"></span><div id="ja"></div></div>\n</div>\n<div id="bar">\n  <span id="status">未連接</span>\n  <label>字幕延遲微調 <input id="offset" type="range" min="0" max="6" step="0.5" value="0"> <span id="offsetVal">0</span> 秒</label>\n  <label><input id="showJa" type="checkbox" checked> 顯示日文原文</label>\n  <button id="micBtn" class="mode-btn">開始咪高峰翻譯</button>\n  <span>模式：\n    <button class="mode-btn active" data-mode="auto">自動</button>\n    <button class="mode-btn" data-mode="live">直播模式</button>\n    <button class="mode-btn" data-mode="vod">影片模式</button>\n  </span>\n</div>\n<div id="history"></div>\n<script>\nconst $ = id => document.getElementById(id);\nlet ws;\nfunction videoId(url) {\n  const m = url.match(/(?:v=|youtu\\.be\\/|live\\/|embed\\/)([\\w-]{11})/);\n  return m ? m[1] : null;\n}\nfunction show(msg) {\n  const delay = parseFloat($(\'offset\').value) * 1000;\n  setTimeout(() => {\n    if (msg.type === \'partial\' || msg.type === \'final\') {\n      // partial 只更新細行日文，唔好蓋走大行已譯好嘅中文；\n      // 大行永遠留俾最新一句 final 中文。\n      if (msg.type === \'final\' || !$(\'zh\').textContent) {\n        $(\'zh\').textContent = msg.zh;\n        $(\'zh\').className = msg.type;\n      }\n      $(\'ja\').textContent = $(\'showJa\').checked ? msg.ja : \'\';\n      if (msg.type === \'final\') {\n        const div = document.createElement(\'div\');\n        div.textContent = msg.zh;\n        $(\'history\').prepend(div);\n        while ($(\'history\').children.length > 8) $(\'history\').lastChild.remove();\n      }\n    } else if (msg.type === \'setup_status\') {\n      $(\'setup\').style.display = msg.keys_present ? \'none\' : \'block\';\n    } else if (msg.type === \'setup_result\') {\n      $(\'suMsg\').textContent = msg.text;\n      if (msg.ok) { $(\'setup\').style.display = \'none\'; $(\'status\').textContent = msg.text; }\n    } else {\n      $(\'status\').textContent = msg.text;\n    }\n  }, delay);\n}\n$(\'offset\').oninput = () => $(\'offsetVal\').textContent = $(\'offset\').value;\nlet modeOverride = \'auto\';\ndocument.querySelectorAll(\'.mode-btn\').forEach(btn => {\n  btn.onclick = () => {\n    modeOverride = btn.dataset.mode;\n    document.querySelectorAll(\'.mode-btn\').forEach(b =>\n      b.classList.toggle(\'active\', b === btn));\n    $(\'status\').textContent = modeOverride === \'auto\'\n      ? \'模式：自動偵測（下次開始生效）\'\n      : `模式：手動${modeOverride === \'live\' ? \'直播\' : \'影片\'}模式（下次開始生效）`;\n  };\n});\nfunction startSeconds(url) {\n  // link 入面嘅 t=123 / t=1m30s / start=123，影片模式會由嗰度開始捉聲\n  const m = url.match(/[?&#](?:t|start)=([0-9hms]+)/);\n  if (!m) return 0;\n  if (/^\\d+$/.test(m[1])) return parseInt(m[1], 10);\n  let s = 0;\n  for (const part of m[1].matchAll(/(\\d+)([hms])/g)) {\n    s += parseInt(part[1], 10) * {h:3600, m:60, s:1}[part[2]];\n  }\n  return s;\n}\nlet running = false;\nfunction setGoState(state) {\n  const btn = $(\'go\');\n  if (state === \'running\') {\n    running = true;\n    btn.textContent = \'結束翻譯\';\n    btn.style.background = \'#555\';\n    btn.disabled = false;\n  } else if (state === \'ended\') {\n    running = false;\n    btn.textContent = \'已結束\';\n    btn.style.background = \'#2a7\';\n    btn.disabled = true;\n    setTimeout(() => setGoState(\'idle\'), 1500);\n  } else {\n    running = false;\n    btn.textContent = \'開始翻譯\';\n    btn.style.background = \'#e33\';\n    btn.disabled = false;\n  }\n}\n$(\'go\').onclick = () => {\n  const token = new URLSearchParams(location.search).get(\'token\') || \'\';\n  if (running) {\n    if (ws && ws.readyState === 1) ws.send(JSON.stringify({type:\'stop\', token}));\n    $(\'status\').textContent = \'已結束翻譯\';\n    setGoState(\'ended\');\n    return;\n  }\n  const url = $(\'url\').value.trim();\n  const id = videoId(url);\n  if (!id) { $(\'status\').textContent = \'認唔到呢條 YouTube link\'; return; }\n  const start_time = startSeconds(url);\n  $(\'player\').innerHTML =\n    `<iframe src="https://www.youtube.com/embed/${id}?autoplay=1&start=${start_time}" allow="autoplay; encrypted-media" allowfullscreen></iframe>`;\n  setGoState(\'running\');\n  if (!ws || ws.readyState > 1) {\n    const proto = location.protocol === \'https:\' ? \'wss:\' : \'ws:\';\n    ws = new WebSocket(`${proto}//${location.host}/ws`);\n    ws.onmessage = e => show(JSON.parse(e.data));\n    ws.onopen = () => { $(\'status\').textContent = \'已連接後端，偵測緊直播定影片…\';\n                        ws.send(JSON.stringify({type:\'start\', url, token, start_time, mode: modeOverride})); };\n    ws.onclose = () => { $(\'status\').textContent = \'後端連接已斷\'; setGoState(\'idle\'); };\n  } else {\n    ws.send(JSON.stringify({type:\'start\', url, token, start_time, mode: modeOverride}));\n  }\n};\n\n\nfunction setupWs() {\n  if (!ws || ws.readyState > 1) {\n    const proto = location.protocol === \'https:\' ? \'wss:\' : \'ws:\';\n    ws = new WebSocket(`${proto}//${location.host}/ws`);\n    ws.binaryType = \'arraybuffer\';\n    ws.onmessage = e => show(JSON.parse(e.data));\n    ws.onopen = () => ws.send(JSON.stringify({type:\'setup_status\'}));\n  } else if (ws.readyState === 1) {\n    ws.send(JSON.stringify({type:\'setup_status\'}));\n  }\n}\nsetupWs();\n$(\'suLogin\').onclick = () => {\n  $(\'suMsg\').textContent = \'同步緊…\';\n  const send = () => ws.send(JSON.stringify({type:\'setup_login\',\n    email:$(\'suEmail\').value.trim(), password:$(\'suPass\').value,\n    passphrase:$(\'suPhrase\').value}));\n  if (ws && ws.readyState === 1) send();\n  else { setupWs(); ws.addEventListener(\'open\', send, {once:true}); }\n};\n$(\'suKeys\').onclick = () => {\n  const send = () => ws.send(JSON.stringify({type:\'setup_keys\',\n    assemblyai_key:$(\'suAk\').value.trim(), deepl_key:$(\'suDk\').value.trim()}));\n  if (ws && ws.readyState === 1) send();\n  else { setupWs(); ws.addEventListener(\'open\', send, {once:true}); }\n};\n\\nlet micStream = null, micCtx = null, micNode = null;\nfunction ensureWs(onReady) {\n  const token = new URLSearchParams(location.search).get(\'token\') || \'\';\n  if (!ws || ws.readyState > 1) {\n    const proto = location.protocol === \'https:\' ? \'wss:\' : \'ws:\';\n    ws = new WebSocket(`${proto}//${location.host}/ws`);\n    ws.binaryType = \'arraybuffer\';\n    ws.onmessage = e => show(JSON.parse(e.data));\n    ws.onopen = () => onReady(token);\n    ws.onclose = () => { $(\'status\').textContent = \'後端連接已斷\'; setGoState(\'idle\'); stopMic(false); };\n  } else if (ws.readyState === 1) {\n    onReady(token);\n  }\n}\nasync function startMic() {\n  try {\n    micStream = await navigator.mediaDevices.getUserMedia({audio: {\n      echoCancellation: false, noiseSuppression: false, autoGainControl: true}});\n  } catch (e) {\n    $(\'status\').textContent = \'開唔到咪高峰：要俾瀏覽器權限，而且要用 https 或 localhost 開呢頁\';\n    return;\n  }\n  ensureWs(token => {\n    ws.send(JSON.stringify({type:\'mic_start\', token}));\n    micCtx = new (window.AudioContext || window.webkitAudioContext)();\n    const srcNode = micCtx.createMediaStreamSource(micStream);\n    micNode = micCtx.createScriptProcessor(4096, 1, 1);\n    const inRate = micCtx.sampleRate;\n    micNode.onaudioprocess = e => {\n      if (!ws || ws.readyState !== 1) return;\n      const input = e.inputBuffer.getChannelData(0);\n      const ratio = inRate / 16000;\n      const outLen = Math.floor(input.length / ratio);\n      const pcm = new Int16Array(outLen);\n      for (let i = 0; i < outLen; i++) {\n        const v = Math.max(-1, Math.min(1, input[Math.floor(i * ratio)]));\n        pcm[i] = v * 32767;\n      }\n      ws.send(pcm.buffer);\n    };\n    srcNode.connect(micNode);\n    micNode.connect(micCtx.destination);\n    $(\'micBtn\').textContent = \'結束咪高峰翻譯\';\n    $(\'micBtn\').classList.add(\'active\');\n    $(\'status\').textContent = \'咪高峰模式收音中…用喇叭播直播，唔好用耳機\';\n  });\n}\nfunction stopMic(sendStop = true) {\n  if (micNode) { micNode.disconnect(); micNode = null; }\n  if (micCtx) { micCtx.close(); micCtx = null; }\n  if (micStream) { micStream.getTracks().forEach(t => t.stop()); micStream = null; }\n  $(\'micBtn\').textContent = \'開始咪高峰翻譯\';\n  $(\'micBtn\').classList.remove(\'active\');\n  if (sendStop && ws && ws.readyState === 1) {\n    const token = new URLSearchParams(location.search).get(\'token\') || \'\';\n    ws.send(JSON.stringify({type:\'stop\', token}));\n    $(\'status\').textContent = \'已結束咪高峰翻譯\';\n  }\n}\n$(\'micBtn\').onclick = () => micStream ? stopMic(true) : startMic();\n  if (\'serviceWorker\' in navigator) navigator.serviceWorker.register(\'/sw.js\').catch(() => {});\n</script>\n</body>\n</html>\n'
ICON_192_B64 = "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"
ICON_512_B64 = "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WCwGuVwuCILe3t50OnXxxRd5ntfoogFAbUQTwX/60+1PPPFkoVAcHh7IZrs8zxNCuHnjP831AIgwkxCSmQuFgrV2dHQ03ufAATjI95OpVEoI4XleNODX6BI1HgJgP9HYQOx3gAJwkLUWM78PoBZ/iEuiXw4MAgOAC5ybBgoAABEEAACAoxAAAACOQgAAADgKAQAA4CgEAACAoxAAAACOQgAAADgKAQAA4CgEAACAoxAAAACOQgAAADgKAQAA4CgEAACAoxAAAACOQgAAADgKAQAA4CgEAACAoxAAAACOQgAAADgKAQAA4CgEAACAoxAAAACOQgAAADgKAQAA4CgEAACAoxAAAACOQgAAADgKAQAA4CgEAACAoxAAAACOQgAAADgKAQAA4CgEAACAoxAAAACOQgAAADgKAQAA4CgEAACAoxAAAACOQgAAADgKAQAA4CgEAACAoxAAAACOQgAAADgKAQAA4CgEAACAoxAAAACOQgAAADgKAQAA4CgEAACAoxAAAACOQgAAADgKAQAA4CgEAACAoxAAAACOQgAAADgKAQAA4CgEAACAoxAAAACOQgAAADgKAQAA4CgEAACAoxAAAACOQgAAADgKAQAA4CgEAACAoxAAAACOQgAAADjq/wNIKBq0vnKFUAAAAABJRU5ErkJggg=="
_gloss_base = Path(getattr(sys, "_MEIPASS", Path(__file__).parent))
GLOSSARY = json.loads((_gloss_base / "glossary.json").read_text(encoding="utf-8"))
SAMPLE_RATE = 16000
FRAME = SAMPLE_RATE // 4  # 0.25 秒一格
CLOUD_PROVIDERS = {"assemblyai", "mock-cloud"}


def load_env():
    """讀專案根目錄 .env（唔覆蓋已設定嘅環境變數，唔使裝 python-dotenv）。"""
    env_file = ROOT / ".env"
    if not env_file.exists():
        return
    for line in env_file.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


load_env()
PROVIDER = os.environ.get("ASR_PROVIDER", "faster-whisper")
clients = set()
loop = None
jobs = queue.Queue(maxsize=8)          # 本地分段辨識
final_jobs = queue.Queue(maxsize=32)   # final 翻譯（順序處理，唔阻辨識接收）


class Pipeline:
    """一節直播翻譯；新 start 會停舊嗰節，避免兩條串流一齊計雲端錢。"""

    def __init__(self, generation):
        self.generation = generation
        self.stop = threading.Event()
        self.audio_queue = queue.Queue(maxsize=40)  # 雲端 PCM，約 10 秒緩衝
        self.proc = None

    def shutdown(self):
        self.stop.set()
        if self.proc is not None:
            try:
                self.proc.kill()
            except Exception:
                pass
        try:
            self.audio_queue.put_nowait(None)
        except queue.Full:
            pass


current_pipeline = None
pipeline_lock = threading.Lock()
generation_counter = 0


def broadcast(msg: dict):
    if loop is None:
        return
    data = json.dumps(msg, ensure_ascii=False)
    for ws in list(clients):
        asyncio.run_coroutine_threadsafe(ws.send(data), loop)


def get_audio_url(youtube_url: str) -> str:
    """用 yt-dlp 拎最低畫質串流 URL（直播冇獨立音訊軌，拎最細嗰條慳頻寬）。"""
    import shutil
    import sys
    exe_dir = Path(sys.executable).parent
    candidates = [shutil.which("yt-dlp"), str(exe_dir / "yt-dlp.exe"),
                  str(exe_dir / "yt-dlp")]
    ytdlp = next((c for c in candidates if c and Path(c).exists()), "yt-dlp")
    cmd = [ytdlp, "--no-playlist", "-f", "91/92/worst/bestaudio", "-g", youtube_url]
    if shutil.which("node"):
        cmd[1:1] = ["--js-runtimes", "node"]
    out = subprocess.run(cmd, capture_output=True, text=True, timeout=90)
    if out.returncode != 0:
        raise RuntimeError(f"yt-dlp 拎唔到串流：{out.stderr.strip()[-300:]}")
    return out.stdout.strip().splitlines()[0]


def detect_mode(youtube_url: str) -> str:
    """智能切換：問 yt-dlp 條 link 而家係直播、影片定未開播。

    回傳 "live" / "vod" / "upcoming"。查唔到就當影片處理，
    因為影片模式（-re 限速）用喺直播只係慢少少，唔會走位；
    相反直播模式用喺影片就會字幕越走越前。
    """
    import shutil
    import sys
    exe_dir = Path(sys.executable).parent
    candidates = [shutil.which("yt-dlp"), str(exe_dir / "yt-dlp.exe"),
                  str(exe_dir / "yt-dlp")]
    ytdlp = next((c for c in candidates if c and Path(c).exists()), "yt-dlp")
    cmd = [ytdlp, "--no-playlist",
           "--print", "%(is_live)s|%(live_status)s", youtube_url]
    if shutil.which("node"):
        cmd[1:1] = ["--js-runtimes", "node"]
    try:
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
        info = out.stdout.strip().splitlines()[-1] if out.stdout.strip() else ""
    except Exception:
        return "vod"
    is_live, _, live_status = info.partition("|")
    if live_status.strip() in ("is_upcoming", "is_premiere"):
        return "upcoming"
    if is_live.strip().lower() == "true" or live_status.strip() == "is_live":
        return "live"
    return "vod"  # 普通影片、已結束直播回放（was_live / post_live）都係影片模式


def capture_thread(pipe: Pipeline, youtube_url: str, start_time: int = 0, mode_override: str = "auto"):
    try:
        mode = mode_override if mode_override in ("live", "vod") else detect_mode(youtube_url)
        if mode == "upcoming":
            raise RuntimeError("呢條係未開播嘅直播／首播，未有音訊可以翻譯，開播之後再撳開始")
        stream_url = get_audio_url(youtube_url)
        label = "直播" if mode == "live" else "影片"
        broadcast({"type": "status",
                   "text": f"偵測到係{label}，自動用{label}模式，開始翻譯…"})
    except Exception as e:  # bot 檢查、link 錯、未開播都會喺呢度爆
        broadcast({"type": "error", "text": str(e)})
        pipe.stop.set()
        return
    if PROVIDER in CLOUD_PROVIDERS:
        threading.Thread(target=cloud_thread, args=(pipe,), daemon=True).start()
    _ff_dir = Path(sys.executable).parent
    _ffmpeg = next((c for c in [shutil.which("ffmpeg"),
                    str(_ff_dir / "ffmpeg.exe"), str(_ff_dir / "ffmpeg")]
                    if c and Path(c).exists()), "ffmpeg")
    ffmpeg_cmd = [_ffmpeg, "-v", "error"]
    if mode == "vod":
        # 影片模式：-re 用原生速度讀音訊，冇佢字幕會越走越前；
        # link 有 t= 時間點就由嗰度開始捉，同畫面對齊。
        ffmpeg_cmd.append("-re")
        if start_time > 0:
            ffmpeg_cmd += ["-ss", str(start_time)]
    # 直播模式唔加 -re：串流本身已經係即時，追 live edge 最緊要。
    ffmpeg_cmd += ["-i", stream_url, "-vn", "-ac", "1",
                   "-ar", str(SAMPLE_RATE), "-f", "s16le", "-"]
    proc = subprocess.Popen(ffmpeg_cmd, stdout=subprocess.PIPE)
    pipe.proc = proc
    segment, silence, since_partial = [], 0.0, 0.0
    try:
        while not pipe.stop.is_set():
            raw = proc.stdout.read(FRAME * 2)
            if not raw:
                break
            if PROVIDER in CLOUD_PROVIDERS:
                try:
                    pipe.audio_queue.put(raw, timeout=1)
                except queue.Full:
                    pass  # 雲端追唔上就丟 chunk，唔好越積越遲
                continue
            frame = np.frombuffer(raw, dtype=np.int16).astype(np.float32) / 32768.0
            loud = float(np.sqrt(np.mean(frame ** 2))) > 0.01
            if loud:
                segment.append(frame)
                silence, since_partial = 0.0, since_partial + 0.25
                if since_partial >= 1.5:
                    _enqueue(pipe, "partial", segment)
                    since_partial = 0.0
            elif segment:
                silence += 0.25
                segment.append(frame)
                if silence >= 0.7:
                    _enqueue(pipe, "final", segment)
                    segment, silence, since_partial = [], 0.0, 0.0
            if segment and len(segment) * 0.25 >= 7.0:
                _enqueue(pipe, "final", segment)
                segment, silence, since_partial = [], 0.0, 0.0
    finally:
        try:
            proc.kill()
        except Exception:
            pass
        try:
            pipe.audio_queue.put_nowait(None)
        except queue.Full:
            pass
        broadcast({"type": "status", "text": "音訊串流已結束"})


def _enqueue(pipe, kind, segment):
    audio = np.concatenate(segment)
    try:
        jobs.put_nowait((pipe.generation, kind, audio, time.time()))
    except queue.Full:
        pass


def cloud_thread(pipe: Pipeline):
    keyterms = [t for t in GLOSSARY.get("initial_prompt", "").split("、") if t]

    def on_event(kind, ja, meta):
        if pipe.stop.is_set() and kind == "partial":
            return
        if kind == "partial":
            # partial 直通日文：跟節奏用，唔使 DeepL 字數
            broadcast({"type": "partial", "ja": ja, "zh": ja,
                       "latency_s": meta.get("latency_s")})
        else:
            try:
                final_jobs.put_nowait((pipe.generation, ja, meta, time.time()))
            except queue.Full:
                broadcast({"type": "error", "text": "翻譯隊列塞車，丟棄一句 final"})

    runner = run_mock_cloud if PROVIDER == "mock-cloud" else run_assemblyai
    try:
        while not pipe.stop.is_set():
            asyncio.run(runner(pipe.audio_queue, pipe.stop, on_event, keyterms))
            if pipe.stop.is_set():
                break
            # AssemblyAI session 最長約 3 小時，正常斷線就自動重連，
            # 咁睇 3-4 小時直播唔使人手重開。
            broadcast({"type": "status", "text": "雲端 session 到時限，自動重連緊…"})
            time.sleep(1)
    except Exception as e:
        broadcast({"type": "error", "text": f"雲端辨識出錯：{e}"})


def translator_thread():
    translator = make_translator(GLOSSARY.get("replace", {}))
    while True:
        generation, ja, meta, t0 = final_jobs.get()
        try:
            zh = translator.translate(ja)
        except Exception as e:
            broadcast({"type": "error", "text": f"翻譯出錯：{e}（日文原文照出）"})
            zh = ja
        broadcast({"type": "final", "ja": ja, "zh": zh,
                   "latency_s": meta.get("latency_s")})


def local_worker_thread():
    asr = make_asr(GLOSSARY.get("initial_prompt", ""))
    while True:
        generation, kind, audio, t0 = jobs.get()
        if kind == "partial" and jobs.qsize() > 2:
            continue
        try:
            ja = asr.transcribe(audio)
        except Exception as e:
            broadcast({"type": "error", "text": f"辨識出錯：{e}"})
            continue
        if not ja:
            continue
        if kind == "partial":
            broadcast({"type": "partial", "ja": ja, "zh": ja,
                       "latency_s": round(time.time() - t0, 2)})
        else:
            final_jobs.put((generation, ja,
                            {"latency_s": round(time.time() - t0, 2)}, time.time()))


def start_pipeline(url, start_time=0, mode_override="auto"):
    global current_pipeline, generation_counter
    with pipeline_lock:
        if current_pipeline is not None:
            current_pipeline.shutdown()
        generation_counter += 1
        pipe = Pipeline(generation_counter)
        current_pipeline = pipe
    threading.Thread(target=capture_thread, args=(pipe, url, start_time, mode_override), daemon=True).start()


def start_mic_pipeline():
    """咪高峰模式：音訊由瀏覽器咪高峰經 WebSocket binary 入嚟，
    直接餵雲端辨識，唔使 yt-dlp 捉聲。呢個係邁向唔使電腦嘅第一步：
    之後將呢條 relay 搬上雲端，手機/iPad 就完全唔使靠屋企部機。"""
    global current_pipeline, generation_counter
    with pipeline_lock:
        if current_pipeline is not None:
            current_pipeline.shutdown()
        generation_counter += 1
        pipe = Pipeline(generation_counter)
        current_pipeline = pipe
    if PROVIDER in CLOUD_PROVIDERS:
        threading.Thread(target=cloud_thread, args=(pipe,), daemon=True).start()
        broadcast({"type": "status", "text": "咪高峰模式：收緊咪高峰聲，開始翻譯…"})
    else:
        broadcast({"type": "error", "text": "咪高峰模式要雲端辨識（assemblyai），本地模式未支援"})


def stop_pipeline():
    with pipeline_lock:
        if current_pipeline is not None:
            current_pipeline.shutdown()


def token_ok(msg) -> bool:
    expected = os.environ.get("ACCESS_TOKEN", "")
    if not expected:
        return True
    return hmac.compare_digest(str(msg.get("token", "")), expected)



SUPABASE_URL = "https://mewfzkxlycmophaecwlm.supabase.co"
SUPABASE_PUBLISHABLE_KEY = "sb_publishable_Ivq_kAvC2AzC0tqQhQmcBQ_ki8cU0Ow"


def keys_present():
    return bool(os.environ.get("ASSEMBLYAI_API_KEY")) and bool(
        os.environ.get("DEEPL_API_KEY"))


def _supabase_request(path, body=None, access_token=None, method="POST"):
    import urllib.request
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(SUPABASE_URL + path, data=data, method=method)
    req.add_header("apikey", SUPABASE_PUBLISHABLE_KEY)
    req.add_header("Authorization",
                   "Bearer " + (access_token or SUPABASE_PUBLISHABLE_KEY))
    if data:
        req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req, timeout=20) as resp:
        return json.loads(resp.read().decode())


def _decrypt_backup(envelope_json, passphrase):
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    from cryptography.hazmat.primitives.kdf.pbkdf2 import PBKDF2HMAC
    env = json.loads(envelope_json)
    kdf = PBKDF2HMAC(algorithm=hashes.SHA256(), length=32,
                     salt=base64.b64decode(env["salt"]),
                     iterations=int(env.get("iterations", 120000)))
    key = kdf.derive(passphrase.encode())
    pt = AESGCM(key).decrypt(base64.b64decode(env["iv"]),
                             base64.b64decode(env["ciphertext"]), None)
    return json.loads(pt.decode())


def _save_keys(assemblyai_key, deepl_key):
    os.environ["ASSEMBLYAI_API_KEY"] = assemblyai_key
    os.environ["DEEPL_API_KEY"] = deepl_key
    os.environ.setdefault("ASR_PROVIDER", "assemblyai")
    os.environ.setdefault("TRANSLATOR", "deepl")
    lines = [
        "ASR_PROVIDER=assemblyai",
        "TRANSLATOR=deepl",
        f"ASSEMBLYAI_API_KEY={assemblyai_key}",
        f"DEEPL_API_KEY={deepl_key}",
    ]
    (ROOT / ".env").write_text("\n".join(lines) + "\n", encoding="utf-8")


def do_setup_login(email, password, passphrase):
    session = _supabase_request(
        "/auth/v1/token?grant_type=password",
        {"email": email, "password": password})
    token = session.get("access_token")
    user_id = (session.get("user") or {}).get("id")
    if not token or not user_id:
        raise RuntimeError("登入失敗，請檢查電郵同密碼")
    rows = _supabase_request(
        f"/rest/v1/backups?select=payload&user_id=eq.{user_id}",
        access_token=token, method="GET")
    if not rows:
        raise RuntimeError("搵唔到雲端備份：先喺手機 app 登入同步一次")
    payload = _decrypt_backup(rows[0]["payload"], passphrase)
    ak = payload.get("assemblyai_key") or ""
    dk = payload.get("deepl_key") or ""
    if not ak or not dk:
        raise RuntimeError("備份入面冇齊兩個 key")
    _save_keys(ak, dk)


async def ws_handler(ws):
    clients.add(ws)
    try:
        async for raw in ws:
            if isinstance(raw, bytes):
                # 咪高峰 PCM chunk（16kHz mono s16le）
                pipe = current_pipeline
                if pipe is not None and not pipe.stop.is_set():
                    try:
                        pipe.audio_queue.put_nowait(raw)
                    except queue.Full:
                        pass
                continue
            try:
                msg = json.loads(raw)
            except ValueError:
                continue
            if msg.get("type") in ("start", "stop", "mic_start") and not token_ok(msg):
                await ws.send(json.dumps(
                    {"type": "error", "text": "ACCESS_TOKEN 唔啱，唔俾開始翻譯"},
                    ensure_ascii=False))
                continue
            if msg.get("type") == "setup_status":
                await ws.send(json.dumps(
                    {"type": "setup_status", "keys_present": keys_present()},
                    ensure_ascii=False))
            elif msg.get("type") == "setup_login":
                try:
                    await asyncio.to_thread(
                        do_setup_login, str(msg.get("email") or ""),
                        str(msg.get("password") or ""),
                        str(msg.get("passphrase") or ""))
                    await ws.send(json.dumps(
                        {"type": "setup_result", "ok": True,
                         "text": "同步成功，key 已儲存，之後一鍵就用到"},
                        ensure_ascii=False))
                except Exception as e:
                    await ws.send(json.dumps(
                        {"type": "setup_result", "ok": False,
                         "text": f"同步失敗：{e}"}, ensure_ascii=False))
            elif msg.get("type") == "setup_keys":
                ak = str(msg.get("assemblyai_key") or "").strip()
                dk = str(msg.get("deepl_key") or "").strip()
                if ak and dk:
                    _save_keys(ak, dk)
                    await ws.send(json.dumps(
                        {"type": "setup_result", "ok": True,
                         "text": "key 已儲存，之後一鍵就用到"},
                        ensure_ascii=False))
                else:
                    await ws.send(json.dumps(
                        {"type": "setup_result", "ok": False,
                         "text": "兩個 key 都要填"}, ensure_ascii=False))
            elif msg.get("type") == "start" and msg.get("url"):
                start_pipeline(msg["url"], int(msg.get("start_time") or 0), str(msg.get("mode") or "auto"))
            elif msg.get("type") == "mic_start":
                start_mic_pipeline()
            elif msg.get("type") == "stop":
                stop_pipeline()
                broadcast({"type": "status", "text": "已停止翻譯（雲端 session 已終止）"})
    finally:
        clients.discard(ws)


def process_request(connection, request):
    path = request.path.split("?")[0]
    if path == "/ws":
        return None  # 交俾 WebSocket handler
    if path in ("/", "/index.html"):
        body = FRONTEND_HTML.encode("utf-8")
        return Response(200, "OK",
                        Headers({"Content-Type": "text/html; charset=utf-8",
                                 "Content-Length": str(len(body))}), body)
    if path == "/manifest.json":
        body = json.dumps({
            "name": "VTuber 直播即時翻譯", "short_name": "直播翻譯",
            "start_url": "/", "display": "standalone",
            "background_color": "#111111", "theme_color": "#111111",
            "icons": [
                {"src": "/icon-192.png", "sizes": "192x192", "type": "image/png"},
                {"src": "/icon-512.png", "sizes": "512x512", "type": "image/png"},
            ]}, ensure_ascii=False).encode("utf-8")
        return Response(200, "OK",
                        Headers({"Content-Type": "application/manifest+json",
                                 "Content-Length": str(len(body))}), body)
    if path in ("/icon-192.png", "/icon-512.png"):
        body = base64.b64decode(ICON_192_B64 if "192" in path else ICON_512_B64)
        return Response(200, "OK",
                        Headers({"Content-Type": "image/png",
                                 "Content-Length": str(len(body))}), body)
    if path == "/sw.js":
        body = (b"self.addEventListener('fetch',e=>{e.respondWith(fetch(e.request))});")
        return Response(200, "OK",
                        Headers({"Content-Type": "application/javascript",
                                 "Content-Length": str(len(body))}), body)
    if path == "/healthz":
        body = b"ok"
        return Response(200, "OK",
                        Headers({"Content-Type": "text/plain",
                                 "Content-Length": str(len(body))}), body)
    body = b"not found"
    return Response(404, "Not Found",
                    Headers({"Content-Type": "text/plain",
                             "Content-Length": str(len(body))}), body)


def validate_config():
    if PROVIDER == "assemblyai" and not os.environ.get("ASSEMBLYAI_API_KEY"):
        raise SystemExit(
            "ASSEMBLYAI_API_KEY 未設定：要 Jayden 自己申請 AssemblyAI 帳戶，"
            "將 key 填入 .env 先行到雲端版（見 CLOUD.md）")
    if PROVIDER == "deepgram":
        raise SystemExit(
            "Deepgram 接口保留未接：雲端版請用 ASR_PROVIDER=assemblyai（見 CLOUD.md）")
    if os.environ.get("TRANSLATOR") == "deepl" and not os.environ.get("DEEPL_API_KEY"):
        raise SystemExit(
            "DEEPL_API_KEY 未設定：要 Jayden 自己申請 DeepL API 帳戶，"
            "將 key 填入 .env（見 CLOUD.md）")


def main():
    if FROZEN:
        os.environ.setdefault("ASR_PROVIDER", "assemblyai")
        os.environ.setdefault("TRANSLATOR", "deepl")
        if not keys_present():
            print("未有 key：開頁面用電郵登入同步，或者直接貼 key")
    else:
        validate_config()
    threading.Thread(target=translator_thread, daemon=True).start()
    if PROVIDER not in CLOUD_PROVIDERS:
        threading.Thread(target=local_worker_thread, daemon=True).start()
    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "8000"))
    print(f"前端 http://localhost:{port}  字幕 ws://localhost:{port}/ws"
          f"  辨識={PROVIDER} 翻譯={os.environ.get('TRANSLATOR', 'passthrough')}")
    try:
        import socket
        _s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        _s.connect(("8.8.8.8", 80))
        _lan = _s.getsockname()[0]
        _s.close()
        print(f"手機/iPad（同一個 Wi-Fi）：http://{_lan}:{port}"
              "  開咗之後「加入主畫面」就變成 app")
    except Exception:
        pass

    async def run():
        global loop
        loop = asyncio.get_running_loop()
        async with websockets.serve(ws_handler, host, port,
                                    process_request=process_request):
            await asyncio.Future()

    asyncio.run(run())


if __name__ == "__main__":
    if FROZEN:
        import webbrowser
        threading.Timer(1.5, lambda: webbrowser.open(
            f"http://localhost:{os.environ.get('PORT', '8000')}")).start()
        try:
            main()
        except SystemExit as e:
            print(e)
            input("撳 Enter 關閉…")
    else:
        main()
