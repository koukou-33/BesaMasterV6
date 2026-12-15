"""内部 OpenAI 兼容 API 客户端：支持结构化 JSON-mode 降级重试、超时控制与离线确定性回退。"""

from __future__ import annotations

import json
import re
import time
import urllib.error
import urllib.request
from typing import Any

from ..config import AppSettings
from ..logging_ctx import record_llm_call_usage


def _extract_usage_tokens(body: Any) -> tuple[int, int]:
    """从 OpenAI 兼容响应体安全提取 `(prompt_tokens, completion_tokens)`，缺失或异常格式时优雅回退 0。"""
    if not isinstance(body, dict):
        return 0, 0
    usage = body.get("usage")
    if isinstance(usage, dict):
        raw_in = usage.get("prompt_tokens", usage.get("input_tokens", 0))
        raw_out = usage.get("completion_tokens", usage.get("output_tokens", 0))
    elif usage is not None:
        raw_in = getattr(usage, "prompt_tokens", getattr(usage, "input_tokens", 0))
        raw_out = getattr(usage, "completion_tokens", getattr(usage, "output_tokens", 0))
    else:
        return 0, 0
    try:
        tokens_in = max(0, int(raw_in or 0))
    except (TypeError, ValueError):
        tokens_in = 0
    try:
        tokens_out = max(0, int(raw_out or 0))
    except (TypeError, ValueError):
        tokens_out = 0
    return tokens_in, tokens_out


class InternalLLMClient:
    """零重依赖 OpenAI 兼容 HTTP 客户端；未配置 API Key 时自动工作于离线确定性模式。"""

    def __init__(self, settings: AppSettings) -> None:
        self.settings = settings

    @property
    def is_live(self) -> bool:
        return bool(self.settings.llm_base_url and self.settings.llm_api_key)

    def chat_json(
        self,
        *,
        system_prompt: str,
        user_prompt: str,
        temperature: float = 0.0,
        max_retries: int = 2,
    ) -> dict[str, Any] | None:
        """调用内网 OpenAI 兼容 `/chat/completions` 接口并强制解析 JSON，支持自动重试与降级。"""
        if not self.is_live:
            return None

        url = self.settings.llm_base_url.rstrip("/") + "/chat/completions"
        headers = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {self.settings.llm_api_key}",
        }
        payload = {
            "model": self.settings.llm_model,
            "temperature": temperature,
            "response_format": {"type": "json_object"},
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
        }

        last_err: Exception | None = None
        for attempt in range(max_retries + 1):
            req = urllib.request.Request(
                url,
                data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
                headers=headers,
                method="POST",
            )
            try:
                with urllib.request.urlopen(req, timeout=self.settings.llm_timeout_s) as resp:
                    body = json.loads(resp.read().decode("utf-8"))
                tokens_in, tokens_out = _extract_usage_tokens(body)
                record_llm_call_usage(tokens_in, tokens_out)
                content = body["choices"][0]["message"]["content"]
                return _extract_json_dict(content)
            except Exception as exc:
                last_err = exc
                # 某些内网兼容接口不支持 response_format，第 1 次失败后移除并回退纯提示 JSON
                if attempt == 0 and "response_format" in payload:
                    payload.pop("response_format", None)
                time.sleep(min(2.0, 0.4 * (attempt + 1)))

        raise RuntimeError(f"内网模型 API 调用失败: {last_err}")


def _extract_json_dict(text: str) -> dict[str, Any]:
    s = (text or "").strip()
    m = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", s, flags=re.DOTALL)
    if m:
        s = m.group(1)
    return json.loads(s)
