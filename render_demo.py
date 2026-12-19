"""Public, inert MCP integration demo. Never performs any telephone action.

The full authenticated implementation remains in jumo/. This demo deliberately
has no access to it, no secrets, no provider client, no personal records, and
no real-call configuration switch.
"""
import os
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
                    "persistencia": "somente_na_instancia_atual"}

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

    @app.get("/health")
    def health():
        return {"status": "ok", "modo": "simulacao", "chamadas_reais_habilitadas": False}

    @app.get("/")
    def home():
        return {"servico": "Jumo Phone", "mcp": "/mcp", "modo": "simulacao",
                "chamadas_reais_habilitadas": False, "aviso": "Endpoint demonstrativo público."}

    app.mount("/", mcp_asgi)
    return app
