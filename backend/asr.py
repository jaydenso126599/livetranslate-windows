"""日文串流語音辨識接口。

設計：音訊以 16kHz mono float32 numpy array 分段入嚟，
transcribe() 回傳日文文字。partial（暫定）同 final（準確）用同一接口，
分別只係入嘅音訊長度同呼叫頻率，方便之後換雲端串流 API。
"""
import os


class ASRNotConfigured(Exception):
    pass


class FasterWhisperASR:
    """本地 faster-whisper（免費、唔使帳戶；速度視乎 CPU 同模型大小）。"""

    def __init__(self, model=None, initial_prompt=""):
        from faster_whisper import WhisperModel  # lazy import，冇裝都唔會即刻死

        self.model = WhisperModel(
            model or os.environ.get("WHISPER_MODEL", "small"),
            device="cpu",
            compute_type="int8",
            cpu_threads=os.cpu_count() or 4,
        )
        self.initial_prompt = initial_prompt

    def transcribe(self, audio) -> str:
        segments, _ = self.model.transcribe(
            audio,
            language="ja",
            beam_size=1,  # 低延遲優先；準確度唔夠先加 beam
            vad_filter=False,  # 分段嗰陣已經做咗 VAD
            initial_prompt=self.initial_prompt or None,
            condition_on_previous_text=False,
        )
        return "".join(s.text for s in segments).strip()


class DeepgramASR:
    """雲端串流辨識保留接口（未接；完整實作揀咗 AssemblyAI，見 cloud_asr.py）。

    之後要接嘅話：WebSocket 連 wss://api.deepgram.com/v1/listen
    ?model=nova-3&language=ja&encoding=linear16&sample_rate=16000&channels=1
    &interim_results=true&endpointing=300&smart_format=true，
    header Authorization: Token <key>，逐 chunk 送 PCM；
    is_final/speech_final 分 partial/final，keyterm 參數塞 AZKi 專有名詞。
    需要 Jayden 自己申請帳戶拎 DEEPGRAM_API_KEY，程式唔會代申請。
    """

    def __init__(self, initial_prompt=""):
        if not os.environ.get("DEEPGRAM_API_KEY"):
            raise ASRNotConfigured("DEEPGRAM_API_KEY 未設定（要 Jayden 自己申請 Deepgram 帳戶）")
        raise NotImplementedError(
            "Deepgram 串流未接：雲端路線預設用 AssemblyAI（ASR_PROVIDER=assemblyai），"
            "見 CLOUD.md")


class AssemblyAIASR:
    """分段接口唔適用：AssemblyAI 係串流，實作喺 cloud_asr.py，
    server.py 喺 ASR_PROVIDER=assemblyai 時會行串流 pipeline。"""

    def __init__(self, initial_prompt=""):
        if not os.environ.get("ASSEMBLYAI_API_KEY"):
            raise ASRNotConfigured("ASSEMBLYAI_API_KEY 未設定（要 Jayden 自己申請 AssemblyAI 帳戶）")
        raise NotImplementedError("AssemblyAI 要用串流 pipeline，見 cloud_asr.py / CLOUD.md")


class DummyASR:
    """測試用：唔做辨識，證明捉音訊->分段->推送條 pipeline 通。"""

    def transcribe(self, audio) -> str:
        return f"（測試字幕，{len(audio) / 16000:.1f} 秒音訊）"


def make_asr(initial_prompt=""):
    provider = os.environ.get("ASR_PROVIDER", "faster-whisper")
    if provider == "dummy":
        return DummyASR()
    if provider == "deepgram":
        return DeepgramASR(initial_prompt)
    if provider == "assemblyai":
        return AssemblyAIASR(initial_prompt)
    return FasterWhisperASR(initial_prompt=initial_prompt)
