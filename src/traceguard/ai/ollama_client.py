"""Local-only Ollama REST client with concurrency control, validation, & error handling."""

from __future__ import annotations

import json
import threading
from typing import Any
from urllib.parse import urlparse

import requests

from traceguard.ai.models import OllamaStatus
from traceguard.config.models import OllamaSettings


class OllamaServiceError(RuntimeError):
    """Base error raised for local Ollama service or response issues."""


class OllamaUnavailableError(OllamaServiceError):
    """Raised when Ollama is not reachable on localhost."""


class OllamaModelNotInstalledError(OllamaServiceError):
    """Raised when a configured LLM or embedding model is missing locally."""


class OllamaResponseError(OllamaServiceError):
    """Raised when Ollama returns malformed, empty, or unexpected payloads."""


def _model_matches(installed_name: str, target_name: str) -> bool:
    inst = installed_name.strip().lower()
    tgt = target_name.strip().lower()
    if inst == tgt:
        return True
    if ":" not in tgt and inst == f"{tgt}:latest":
        return True
    if ":" not in inst and f"{inst}:latest" == tgt:
        return True
    return inst.split(":", 1)[0] == tgt.split(":", 1)[0] and (
        ":" not in tgt or inst.endswith(f":{tgt.split(':', 1)[1]}")
    )


class OllamaClient:
    """Single-request-at-a-time localhost client for Ollama chat and embeddings."""

    def __init__(self, settings: OllamaSettings) -> None:
        parsed = urlparse(settings.base_url.strip())
        if parsed.scheme not in {"http", "https"} or parsed.hostname not in {
            "127.0.0.1",
            "localhost",
            "::1",
        }:
            raise ValueError("OllamaClient only permits localhost endpoints (127.0.0.1/localhost).")
        self.settings = settings
        self.base_url = settings.base_url.rstrip("/")
        self._lock = threading.Semaphore(settings.max_concurrency)
        self._session = requests.Session()
        # Disable proxy environment variables so 127.0.0.1 is queried directly on Windows.
        self._session.trust_env = False

    def list_models(self) -> list[str]:
        """Return locally installed Ollama model names via ``GET /api/tags``."""
        try:
            resp = self._session.get(
                f"{self.base_url}/api/tags",
                timeout=min(self.settings.request_timeout_seconds, 10),
            )
        except requests.RequestException as exc:
            raise OllamaUnavailableError(
                f"Local Ollama service is not reachable at {self.base_url}: {exc}. "
                "Start Ollama locally (e.g. `ollama serve`) without exposing it externally."
            ) from exc

        if resp.status_code != 200:
            raise OllamaUnavailableError(
                f"Ollama /api/tags returned HTTP {resp.status_code}: {resp.text[:200]}"
            )
        try:
            payload = resp.json()
        except ValueError as exc:
            raise OllamaResponseError(
                f"Malformed JSON returned by Ollama /api/tags: {resp.text[:200]}"
            ) from exc

        models = payload.get("models")
        if not isinstance(models, list):
            raise OllamaResponseError("Ollama /api/tags payload missing 'models' list.")
        return [str(m.get("name")) for m in models if isinstance(m, dict) and m.get("name")]

    def check_status(self) -> OllamaStatus:
        """Return structured Ollama availability and installed-model status."""
        llm = self.settings.llm_model
        emb = self.settings.embedding_model
        try:
            installed = self.list_models()
        except OllamaServiceError as exc:
            return OllamaStatus(
                available=False,
                base_url=self.base_url,
                configured_llm_model=llm,
                configured_embedding_model=emb,
                status_message=str(exc),
                manual_install_hint=(
                    "Install Ollama from https://ollama.com/download/windows, start it on "
                    "127.0.0.1:11434, and pull required local models manually:\n"
                    f"  ollama pull {llm}\n"
                    f"  ollama pull {emb}"
                ),
            )

        llm_ok = any(_model_matches(m, llm) for m in installed)
        emb_ok = any(_model_matches(m, emb) for m in installed)
        missing_cmds: list[str] = []
        if not llm_ok:
            missing_cmds.append(f"ollama pull {llm}")
        if not emb_ok:
            missing_cmds.append(f"ollama pull {emb}")

        msg = (
            f"Ollama reachable at {self.base_url}; both configured models are installed."
            if (llm_ok and emb_ok)
            else f"Ollama reachable at {self.base_url}, but missing configured local model(s)."
        )
        return OllamaStatus(
            available=True,
            base_url=self.base_url,
            configured_llm_model=llm,
            configured_embedding_model=emb,
            installed_models=installed,
            llm_installed=llm_ok,
            embedding_installed=emb_ok,
            status_message=msg,
            manual_install_hint=(
                "Run manually in PowerShell:\n  " + "\n  ".join(missing_cmds)
                if missing_cmds
                else None
            ),
        )

    def ensure_model_installed(self, model_name: str) -> None:
        """Verify ``model_name`` exists locally, raising explicit pull instructions if absent."""
        installed = self.list_models()
        if not any(_model_matches(m, model_name) for m in installed):
            raise OllamaModelNotInstalledError(
                f"Configured local model '{model_name}' is not installed in Ollama. "
                f"Installed models: {installed}. Install manually via:\n"
                f"  ollama pull {model_name}"
            )

    def embed_texts(
        self,
        texts: list[str],
        *,
        model: str | None = None,
        verify_model: bool = True,
    ) -> list[list[float]]:
        """Generate embedding vectors via local ``/api/embed`` (single request at a time)."""
        if not texts:
            return []
        target_model = model or self.settings.embedding_model
        if verify_model:
            self.ensure_model_installed(target_model)

        max_chars = self.settings.max_embedding_input_chars
        bounded_inputs = [t[:max_chars] if len(t) > max_chars else t for t in texts]

        with self._lock:
            try:
                resp = self._session.post(
                    f"{self.base_url}/api/embed",
                    json={"model": target_model, "input": bounded_inputs},
                    timeout=self.settings.request_timeout_seconds,
                )
            except requests.RequestException as exc:
                raise OllamaUnavailableError(
                    f"Ollama embedding request failed at {self.base_url}: {exc}"
                ) from exc

        if resp.status_code != 200:
            raise OllamaResponseError(
                f"Ollama /api/embed returned HTTP {resp.status_code}: {resp.text[:300]}"
            )
        try:
            payload = resp.json()
        except ValueError as exc:
            raise OllamaResponseError(
                f"Malformed JSON from Ollama /api/embed: {resp.text[:200]}"
            ) from exc

        embeddings = payload.get("embeddings")
        if (
            not isinstance(embeddings, list)
            or len(embeddings) != len(bounded_inputs)
            or not all(isinstance(v, list) and len(v) > 0 for v in embeddings)
        ):
            raise OllamaResponseError(
                "Malformed embeddings structure returned by Ollama /api/embed."
            )
        return [[float(x) for x in vec] for vec in embeddings]

    def _post_chat(
        self,
        messages: list[dict[str, str]],
        *,
        model: str | None = None,
        json_schema: dict[str, Any] | str | None = None,
        verify_model: bool = True,
    ) -> tuple[str, dict[str, Any]]:
        """Execute ``/api/chat`` and return ``(content, ollama_timing_telemetry)``."""
        target_model = model or self.settings.llm_model
        if verify_model:
            self.ensure_model_installed(target_model)

        body: dict[str, Any] = {
            "model": target_model,
            "messages": messages,
            "stream": False,
            "options": {
                "temperature": self.settings.temperature,
                "num_ctx": self.settings.max_context_tokens,
                "num_predict": self.settings.max_output_tokens,
            },
        }
        if self.settings.disable_thinking:
            body["think"] = False
        if json_schema is not None:
            body["format"] = json_schema

        with self._lock:
            try:
                resp = self._session.post(
                    f"{self.base_url}/api/chat",
                    json=body,
                    timeout=self.settings.request_timeout_seconds,
                )
            except requests.RequestException as exc:
                raise OllamaUnavailableError(
                    f"Ollama chat request failed at {self.base_url}: {exc}"
                ) from exc

        if resp.status_code != 200:
            raise OllamaResponseError(
                f"Ollama /api/chat returned HTTP {resp.status_code}: {resp.text[:300]}"
            )
        try:
            payload = resp.json()
        except ValueError as exc:
            raise OllamaResponseError(
                f"Malformed JSON from Ollama /api/chat: {resp.text[:200]}"
            ) from exc

        message = payload.get("message")
        if not isinstance(message, dict) or not isinstance(message.get("content"), str):
            raise OllamaResponseError(
                f"Malformed /api/chat response missing message.content: "
                f"{json.dumps(payload)[:250]}"
            )
        content = message["content"].strip()
        if not content:
            raise OllamaResponseError("Ollama returned empty message content.")

        eval_ns = float(payload.get("eval_duration") or 0.0)
        eval_count = payload.get("eval_count")
        tps: float | None = None
        if isinstance(eval_count, int) and eval_count > 0 and eval_ns > 0:
            tps = round(eval_count / (eval_ns / 1e9), 2)

        telemetry = {
            "prompt_tokens_actual": payload.get("prompt_eval_count"),
            "generated_token_count": eval_count,
            "llm_load_ms": (
                round(float(payload["load_duration"]) / 1e6, 2)
                if payload.get("load_duration") is not None
                else None
            ),
            "prompt_eval_ms": (
                round(float(payload["prompt_eval_duration"]) / 1e6, 2)
                if payload.get("prompt_eval_duration") is not None
                else None
            ),
            "token_eval_ms": round(eval_ns / 1e6, 2) if eval_ns > 0 else None,
            "tokens_per_second": tps,
        }
        return content, telemetry

    def chat(
        self,
        messages: list[dict[str, str]],
        *,
        model: str | None = None,
        json_schema: dict[str, Any] | str | None = None,
        verify_model: bool = True,
    ) -> str:
        """Run a sequential local chat completion via ``/api/chat``."""
        content, _ = self._post_chat(
            messages,
            model=model,
            json_schema=json_schema,
            verify_model=verify_model,
        )
        return content

    def chat_with_metrics(
        self,
        messages: list[dict[str, str]],
        *,
        model: str | None = None,
        json_schema: dict[str, Any] | str | None = None,
        verify_model: bool = True,
    ) -> tuple[str, dict[str, Any]]:
        """Run chat completion and return both text and Ollama token/timing metrics."""
        if type(self).chat is not OllamaClient.chat:
            content = self.chat(
                messages,
                model=model,
                json_schema=json_schema,
                verify_model=verify_model,
            )
            return content, {}
        return self._post_chat(
            messages,
            model=model,
            json_schema=json_schema,
            verify_model=verify_model,
        )
