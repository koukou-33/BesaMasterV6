"""企业内网 LLM 配置与传输安全回归测试：

1. `.env` 中 `LLM_CA_BUNDLE` 自动加载至 `AppSettings.llm_ca_bundle`（环境变量优先于 `.env`）；
2. `client.py` 使用 `ssl.create_default_context`（默认 / `cafile` / `capath`）构建 `ssl.SSLContext` 并传入 `httpx.Client(verify=...)`；
3. 所有发往 LLM 的 `httpx.Client` 显式声明 `trust_env=False`，彻底绕过 `HTTP_PROXY`/`HTTPS_PROXY`/`ALL_PROXY`；
4. `httpx.HTTPStatusError` 完整兼容原生工具降级与 `reasoning_content` 防误降级护栏。
"""

from __future__ import annotations

import json
import ssl
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any

import httpx
import pytest

from srs_agent.config import AppSettings, _load_dotenv_if_present, load_settings
from srs_agent.llm.client import InternalLLMClient, _build_llm_ssl_context


def test_config_llm_ca_bundle_reads_env_and_dotenv(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """AppSettings.llm_ca_bundle 必须读取 LLM_CA_BUNDLE，并支持从 .env 自动补缺且环境变量优先。"""
    import os

    monkeypatch.setattr(os, "environ", os.environ.copy())
    os.environ.pop("LLM_CA_BUNDLE", None)
    os.environ.pop("SRS_LLM_CA_BUNDLE", None)

    dotenv_p = tmp_path / ".env"
    ca_file = tmp_path / "corp_root_ca.pem"
    ca_file.write_text("dummy-pem", encoding="utf-8")
    dotenv_p.write_text(f'LLM_CA_BUNDLE="{ca_file}"\n', encoding="utf-8")

    monkeypatch.chdir(tmp_path)
    cfg = load_settings(workspace_dir=tmp_path / "ws")
    assert cfg.llm_ca_bundle == str(ca_file)

    # 进程环境变量必须优先于 .env
    other_ca = tmp_path / "override_ca.pem"
    os.environ["LLM_CA_BUNDLE"] = str(other_ca)
    _load_dotenv_if_present((tmp_path,))
    cfg2 = AppSettings()
    assert cfg2.llm_ca_bundle == str(other_ca)


def test_build_llm_ssl_context_uses_create_default_context(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """_build_llm_ssl_context 必须调用 ssl.create_default_context 并正确区分默认 / cafile / capath / 不存在路径。"""
    calls: list[dict[str, Any]] = []
    real_create = ssl.create_default_context

    def _spy_create(*args: Any, **kwargs: Any) -> ssl.SSLContext:
        calls.append({"args": args, "kwargs": dict(kwargs)})
        # 使用真实默认 SSLContext 避免假 PEM 解析报错，同时精准校验入参
        return real_create()

    monkeypatch.setattr(ssl, "create_default_context", _spy_create)

    # 1) 空配置 -> 默认信任库
    ctx_default = _build_llm_ssl_context("")
    assert isinstance(ctx_default, ssl.SSLContext)
    assert calls[-1]["kwargs"] == {}

    # 2) 企业根证书文件 -> cafile
    ca_file = tmp_path / "corp-root.pem"
    ca_file.write_text("-----BEGIN CERTIFICATE-----\nDUMMY\n-----END CERTIFICATE-----\n", encoding="utf-8")
    ctx_file = _build_llm_ssl_context(str(ca_file))
    assert isinstance(ctx_file, ssl.SSLContext)
    assert calls[-1]["kwargs"] == {"cafile": str(ca_file)}

    # 3) 证书目录 -> capath
    ca_dir = tmp_path / "certs_dir"
    ca_dir.mkdir()
    ctx_dir = _build_llm_ssl_context(str(ca_dir))
    assert isinstance(ctx_dir, ssl.SSLContext)
    assert calls[-1]["kwargs"] == {"capath": str(ca_dir)}

    # 4) 不存在路径 -> 立即抛 FileNotFoundError（不静默降级也不重试）
    missing = tmp_path / "does_not_exist.pem"
    with pytest.raises(FileNotFoundError, match="LLM_CA_BUNDLE"):
        _build_llm_ssl_context(str(missing))


def test_httpx_client_explicit_trust_env_false_bypasses_system_proxy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """即便环境中设置了不可达企业系统代理，InternalLLMClient 仍通过 trust_env=False 直连内网 LLM。"""
    # 启动本地回环模拟内网 OpenAI 兼容服务端
    received_bodies: list[dict[str, Any]] = []

    class _Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length).decode("utf-8")
            received_bodies.append(json.loads(raw))
            resp = json.dumps(
                {
                    "choices": [{"message": {"content": '{"status": "ok"}'}}],
                    "usage": {"prompt_tokens": 10, "completion_tokens": 5},
                }
            ).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(resp)))
            self.end_headers()
            self.wfile.write(resp)

        def log_message(self, format: str, *args: Any) -> None:
            return None

    server = HTTPServer(("127.0.0.1", 0), _Handler)
    port = server.server_address[1]
    th = threading.Thread(target=server.serve_forever, daemon=True)
    th.start()

    try:
        # 注入不可达代理端口；若未显式 trust_env=False，httpx 将尝试连接 127.0.0.1:1 导致失败
        monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:1")
        monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:1")
        monkeypatch.setenv("ALL_PROXY", "http://127.0.0.1:1")
        monkeypatch.delenv("NO_PROXY", raising=False)
        monkeypatch.delenv("no_proxy", raising=False)

        init_calls: list[dict[str, Any]] = []
        real_httpx_client = httpx.Client

        def _spy_httpx_client(*args: Any, **kwargs: Any) -> httpx.Client:
            init_calls.append(dict(kwargs))
            return real_httpx_client(*args, **kwargs)

        monkeypatch.setattr(httpx, "Client", _spy_httpx_client)

        cfg = AppSettings(
            workspace_dir=tmp_path / "ws",
            llm_base_url=f"http://127.0.0.1:{port}/v1",
            llm_api_key="sk-intranet-test",
            llm_model="qwen2.5-72b-instruct",
            llm_ca_bundle="",
        )
        client = InternalLLMClient(cfg)
        out = client.chat_json(system_prompt="sys", user_prompt="ping", max_retries=0)
        assert out == {"status": "ok"}
        assert len(received_bodies) == 1
        assert len(init_calls) == 1
        assert init_calls[0]["trust_env"] is False
        assert isinstance(init_calls[0]["verify"], ssl.SSLContext)
    finally:
        server.shutdown()
        server.server_close()


def test_httpx_status_error_tools_downgrade_and_reasoning_guard(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """httpx.HTTPStatusError 400/501 准确区分 tools 不支持降级与 reasoning_content 协议报错防误降级。"""
    req = httpx.Request("POST", "https://intranet-llm.corp/v1/chat/completions")

    # 1) 不支持 tools -> 自动粘性降级 json_codeact
    cfg1 = AppSettings(
        workspace_dir=tmp_path / "ws1",
        llm_base_url="https://intranet-llm.corp/v1",
        llm_api_key="sk-test",
        llm_model="qwen2.5-72b-instruct",
    )
    c1 = InternalLLMClient(cfg1)
    call_n = 0

    def _post_downgrade(url: str, headers: dict[str, str], payload: dict[str, Any], timeout_s: float | None = None) -> dict[str, Any]:
        nonlocal call_n
        call_n += 1
        if call_n == 1:
            resp = httpx.Response(400, text='{"error":{"message":"tools parameter is not supported"}}', request=req)
            raise httpx.HTTPStatusError("Bad Request", request=req, response=resp)
        return {
            "choices": [{"message": {"content": '{"thought":"ok","tool_calls":[],"final_text":"done"}'}}],
            "usage": {"prompt_tokens": 20, "completion_tokens": 10},
        }

    c1._post_json = _post_downgrade  # type: ignore[method-assign]
    r1 = c1.chat_messages(
        [{"role": "user", "content": "hi"}],
        tools=[{"type": "function", "function": {"name": "run_sql", "parameters": {"type": "object"}}}],
        max_retries=0,
    )
    assert r1 is not None
    assert r1.protocol_used == "json_codeact"
    assert r1.content == "done"

    # 2) reasoning_content 缺失 400 -> 严禁误降级为 json_codeact
    cfg2 = AppSettings(
        workspace_dir=tmp_path / "ws2",
        llm_base_url="https://intranet-llm.corp/v1",
        llm_api_key="sk-test",
        llm_model="deepseek-reasoner",
    )
    c2 = InternalLLMClient(cfg2)

    def _post_missing_rc(url: str, headers: dict[str, str], payload: dict[str, Any], timeout_s: float | None = None) -> dict[str, Any]:
        resp = httpx.Response(
            400,
            text='{"error":{"message":"Missing reasoning_content field in the assistant message"}}',
            request=req,
        )
        raise httpx.HTTPStatusError("Bad Request", request=req, response=resp)

    c2._post_json = _post_missing_rc  # type: ignore[method-assign]
    with pytest.raises(RuntimeError, match="native_tools"):
        c2.chat_messages(
            [{"role": "user", "content": "hi"}],
            tools=[{"type": "function", "function": {"name": "run_sql", "parameters": {"type": "object"}}}],
            max_retries=0,
        )
    assert c2._preferred_protocol == "native_tools"
