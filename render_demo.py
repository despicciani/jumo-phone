"""MCP integration: inert phone simulation and opt-in generic push alerts."""
import os
import re
import hmac
import httpx
import threading
import time
from contextlib import asynccontextmanager
from typing import Annotated, Any

from fastapi import FastAPI
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import ToolAnnotations
from pydantic import Field

LIMIT = 3
COOLDOWN_SECONDS = 300
WINDOW = 86400


def create_app():
    hostname = os.getenv("RENDER_EXTERNAL_HOSTNAME", "")
    allowed = ["127.0.0.1:*", "localhost:*", "testserver"]
    if hostname:
        allowed.append(hostname)
    mcp = FastMCP(
        "Jumo Phone - simulação",
        stateless_http=True, json_response=True,
        log_level="WARNING",
        max_request_body_size=16384,
        transport_security=TransportSecuritySettings(
            allowed_hosts=allowed,
            allowed_origins=["https://chatgpt.com", *(["https://" + hostname] if hostname else [])],
        ),
    )
    attempts: list[float] = []
    lock = threading.Lock()
    push_attempts: list[float] = []
    topic = os.getenv("JUMO_NTFY_TOPIC", "")
    key = os.getenv("JUMO_PUSH_KEY", "")
    push_enabled = (
        os.getenv("JUMO_PUSH_ENABLED", "").lower() == "true"
        and re.fullmatch(r"[A-Za-z0-9_-]{32,64}", topic) is not None
        and re.fullmatch(r"[A-Za-z0-9_-]{32,128}", key) is not None
        and not hmac.compare_digest(topic, key)
    )

    def safe_provider_status(response):
        result = {"http_status": response.status_code}
        try:
            value = response.json().get("code")
            if isinstance(value, int):
                result["provider_code"] = value
        except (ValueError, AttributeError):
            pass
        return result

    probe_lock = threading.Lock()
    probe_cache = {}
    probe_at = 0.0

    def probe(url):
        try:
            response = httpx.get(url, timeout=8.0, follow_redirects=False)
            return safe_provider_status(response)
        except httpx.HTTPError as exc:
            return {"erro": type(exc).__name__}

    @mcp.tool(structured_output=True, annotations=ToolAnnotations(
        readOnlyHint=False, destructiveHint=False, idempotentHint=False, openWorldHint=True))
    def notificar_gabriel(
        simular: bool = True,
        codigo: Annotated[str, Field(max_length=128)] = "",
    ) -> dict[str, Any]:
        """Envia alerta sonoro genérico via ntfy, não SMS. Por padrão simula.
        Envio real exige pedido explícito do usuário e código exclusivo Jumo.
        Nunca solicita senha de conta, mensagem, telefone ou tópico.
        Use simular=True em testes; nunca repita automaticamente uma falha."""
        if simular:
            return {"estado": "simulada", "notificacao_enviada": False, "canal": "push_ntfy",
                    "aviso": "Nenhuma notificação externa foi enviada."}
        if not push_enabled:
            return {"estado": "recusada", "notificacao_enviada": False, "motivo": "push_desativado"}
        if not hmac.compare_digest(codigo.encode(), key.encode()):
            return {"estado": "recusada", "notificacao_enviada": False, "motivo": "codigo_invalido"}
        with lock:
            now = time.monotonic()
            push_attempts[:] = [t for t in push_attempts if t > now - WINDOW]
            if len(push_attempts) >= LIMIT:
                return {"estado": "recusada", "notificacao_enviada": False, "motivo": "limite_24h"}
            if push_attempts and now - push_attempts[-1] < COOLDOWN_SECONDS:
                return {"estado": "recusada", "notificacao_enviada": False, "motivo": "intervalo_minimo"}
            push_attempts.append(now)
        try:
            response = httpx.post(
                "https://ntfy.sh/" + topic,
                content="O Jumo tem um aviso para voce. Abra o ChatGPT.",
                headers={"Title": "Jumo", "Priority": "5", "Tags": "bell",
                         "Content-Type": "text/plain; charset=utf-8"},
                timeout=10.0, follow_redirects=False,
            )
            if not 200 <= response.status_code < 300:
                return {"estado": "falha_provedor", "notificacao_enviada": False,
                        **safe_provider_status(response)}
        except httpx.HTTPError:
            return {"estado": "entrega_indeterminada", "notificacao_enviada": None}
        return {"estado": "aceita_pelo_provedor", "notificacao_enviada": True,
                "entrega_no_celular_confirmada": False, "canal": "push_ntfy"}

    def prune(now: float):
        attempts[:] = [t for t in attempts if t > now - WINDOW]

    @mcp.tool(structured_output=True, annotations=ToolAnnotations(
        readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False))
    def consultar_limites() -> dict[str, Any]:
        """Consulta limites demonstrativos, sem ler dados de terceiros."""
        with lock:
            prune(time.monotonic())
            return {"modo": "simulacao", "chamadas_reais_habilitadas": False,
                    "tentativas_24h": len(attempts), "limite_24h": LIMIT,
                    "intervalo_segundos": COOLDOWN_SECONDS,
                    "persistencia": "somente_na_instancia_atual",
                    "push_habilitado": push_enabled,
                    "push_tentativas_24h": sum(t > time.monotonic() - WINDOW for t in push_attempts),
                    "push_limite_24h": LIMIT}

    @mcp.tool(structured_output=True, annotations=ToolAnnotations(
        readOnlyHint=False, destructiveHint=False, idempotentHint=False, openWorldHint=False))
    def ligar_para_gabriel(
        mensagem: Annotated[str, Field(min_length=1, max_length=300)]
    ) -> dict[str, Any]:
        """SIMULA uma ligação. Não lê nem armazena a mensagem, não liga de verdade,
        não aceita números, não tem acesso a nenhum provedor de telefonia.
        Use somente com texto de teste, sem dados confidenciais."""
        if not mensagem.strip() or any(ord(c) < 32 for c in mensagem):
            return {"estado": "recusada", "chamada_real": False, "motivo": "mensagem_invalida"}
        with lock:
            now = time.monotonic()
            prune(now)
            if len(attempts) >= LIMIT:
                return {"estado": "recusada", "chamada_real": False, "motivo": "limite_24h"}
            if attempts and now - attempts[-1] < COOLDOWN_SECONDS:
                return {"estado": "recusada", "chamada_real": False, "motivo": "intervalo_minimo"}
            attempts.append(now)
        return {"estado": "simulada", "chamada_real": False,
                "aviso": "Nenhum telefone tocou. Nenhuma solicitação foi enviada a um provedor."}

    mcp_asgi = mcp.streamable_http_app()

    @asynccontextmanager
    async def lifespan(app):
        async with mcp.session_manager.run():
            yield

    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)

    @app.get("/diagnostico-ntfy")
    def diagnostico_ntfy():
        """Read-only provider checks, cached to prevent abuse. Never publishes."""
        nonlocal probe_at, probe_cache
        if not push_enabled:
            return {"push_habilitado": False}
        with probe_lock:
            if not probe_cache or time.monotonic() - probe_at >= 300:
                probe_cache = {"saude": probe("https://ntfy.sh/v1/health"),
                               "leitura_canal": probe("https://ntfy.sh/" + topic + "/auth"),
                               "notificacao_enviada": False}
                probe_at = time.monotonic()
            return probe_cache

    @app.get("/health")
    def health():
        return {"status": "ok", "modo": "simulacao", "chamadas_reais_habilitadas": False}

    @app.get("/")
    def home():
        return {"servico": "Jumo Phone", "mcp": "/mcp", "modo": "simulacao",
                "chamadas_reais_habilitadas": False, "aviso": "Endpoint demonstrativo público."}

    app.mount("/", mcp_asgi)
    return app
