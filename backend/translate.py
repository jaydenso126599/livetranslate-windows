"""日文 -> 繁體中文翻譯接口（可替換）。

雲端路線：只譯 final（準確版），partial 直通日文。
取捨：partial 每秒改幾次，全部譯會用多約 3 倍 DeepL 字數、
又加延遲同閃爍；partial 嘅作用係俾 Jayden 跟節奏，
final 先出繁中準確版，先符合「準確字幕約 3 秒」目標。
"""
import json
import os
import urllib.error
import urllib.request


class TranslatorNotConfigured(Exception):
    pass


class PassthroughTranslator:
    """直通日文：本地示範／partial 用，證明 pipeline 通。"""

    def translate(self, ja_text: str) -> str:
        return ja_text


class DeepLTranslator:
    """DeepL API（要 Jayden 自己申請帳戶拎 key，程式唔代申請）。

    key 以 :fx 結尾係舊 API Free 版，用 api-free endpoint；否則用 api.deepl.com。
    注意：DeepL 官方支援頁指 API Free 已唔再俾新用戶購買，
    新用戶可能係 Developer 計劃（總額 100 萬字、唔重置）；
    申請前要喺官網確認自己揀緊邊個計劃，見 CLOUD.md。
    """

    def __init__(self, replace_map=None):
        self.key = os.environ.get("DEEPL_API_KEY", "")
        if not self.key:
            raise TranslatorNotConfigured(
                "DEEPL_API_KEY 未設定：要 Jayden 自己申請 DeepL API 帳戶，"
                "將 key 填入 .env（見 CLOUD.md）")
        self.host = "api-free.deepl.com" if self.key.endswith(":fx") else "api.deepl.com"
        self.replace_map = replace_map or {}
        self.timeout = float(os.environ.get("DEEPL_TIMEOUT_S", "5"))

    def translate(self, ja_text: str) -> str:
        body = json.dumps(
            {"text": [ja_text], "source_lang": "JA", "target_lang": "ZH-HANT"}
        ).encode()
        req = urllib.request.Request(
            f"https://{self.host}/v2/translate",
            data=body,
            headers={
                "Authorization": f"DeepL-Auth-Key {self.key}",
                "Content-Type": "application/json",
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                out = json.loads(resp.read())["translations"][0]["text"]
        except urllib.error.HTTPError as e:
            hints = {
                403: "key 同 endpoint 唔夾（:fx key 要用 api-free）或 key 無效",
                456: "DeepL 字數額度用完",
                429: "DeepL 請求太密，稍後再試",
                529: "DeepL 暫時忙，稍後再試",
            }
            raise RuntimeError(
                f"DeepL 翻譯失敗 HTTP {e.code}：{hints.get(e.code, '未知錯誤')}") from e
        except (urllib.error.URLError, TimeoutError) as e:
            raise RuntimeError(f"DeepL 連接失敗：{e}") from e
        for src, dst in self.replace_map.items():
            out = out.replace(src, dst)
        return out


def make_translator(replace_map=None):
    kind = os.environ.get("TRANSLATOR", "passthrough")
    if kind == "deepl":
        return DeepLTranslator(replace_map)
    return PassthroughTranslator()
