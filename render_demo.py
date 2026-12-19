"""MCP integration: inert phone simulation and opt-in generic push alerts."""
import os
import asyncio
import math
import struct
import subprocess
import sys
from contextlib import suppress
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


SIP_DOMAIN = "sip.linphone.org"
SIP_USER = re.compile(r"[A-Za-z][A-Za-z0-9_.-]{2,63}")

def sip_settings():
    user = os.getenv("JUMO_SIP_USER", "")
    destination = os.getenv("JUMO_SIP_DESTINATION", "")
    password = os.getenv("JUMO_SIP_PASSWORD", "")
    key = os.getenv("JUMO_SIP_KEY", "")
    configured = bool(
        SIP_USER.fullmatch(user) and SIP_USER.fullmatch(destination)
        and user.casefold() != destination.casefold()
        and 8 <= len(password) <= 256
        and not any(ord(c) < 32 or c in '"\\' for c in password)
        and re.fullmatch(r"[A-Za-z0-9_-]{32,128}", key)
        and not hmac.compare_digest(password.encode(), key.encode())
    )
    return user, destination, password, key, configured

def sip_enabled():
    return os.getenv("JUMO_SIP_ENABLED", "").lower() == "true" and sip_settings()[-1]

def alert_pcm(rate, channels, seconds=2):
    samples = bytearray()
    for i in range(rate * seconds):
        t = i / rate
        active = t % 0.5 < 0.32
        v = int(4200 * math.sin(2 * math.pi * (660 if t < 1 else 880) * t)) if active else 0
        samples.extend(struct.pack("<h", v) * channels)
    return bytes(samples)

async def sip_worker():
    from baresip import Account, Config, Runtime, UserAgent
    user, dest, password, key, configured = sip_settings()
    if not sip_enabled() or not hmac.compare_digest(sys.stdin.read(256).encode(), key.encode()):
        return "recusada"
    runtime = Runtime(command_timeout=4)
    ua = call = None
    phase = "falha_registro"
    try:
        await runtime.start(Config(audio_driver="aumem", max_concurrent_calls=1,
                                   sip_trace=False, extra_config_text="sip_verify_server yes"))
        account = Account(user=user, domain=SIP_DOMAIN, password=password,
                          transport="tls", media_encryption="srtp",
                          audio_codecs=("pcmu", "pcma", "opus"),
                          extra_params=("medianat=ice", "stunserver=stun:stun.linphone.org:3478"))
        ua = await UserAgent.create(runtime, account)
        await ua.register(timeout=8)
        phase = "falha_chamada_ou_sem_resposta"
        call = await ua.dial("sip:" + dest + "@" + SIP_DOMAIN + ";transport=tls", video=False)
        await call.wait_established(timeout=20)
        phase = "atendida_sem_audio_confirmado"
        audio = call.audio
        for _ in range(10):
            with suppress(Exception):
                info = audio.info()
                if info.tx_ready:
                    break
            await asyncio.sleep(0.1)
        else:
            return phase
        rate, channels = info.tx_sample_rate, info.tx_channels
        if not (8000 <= rate <= 48000 and channels in (1, 2)):
            return phase
        pcm = alert_pcm(rate, channels)
        frame = max(1, rate * 20 // 1000) * channels * 2
        for offset in range(0, len(pcm), frame):
            chunk = pcm[offset:offset+frame]
            if audio.write(chunk) != len(chunk):
                return phase
            await asyncio.sleep(0.02)
        await asyncio.sleep(0.25)
        return "atendida_audio_enfileirado"
    except Exception:
        return phase
    finally:
        if call is not None:
            with suppress(Exception):
                await call.hangup()
        if ua is not None:
            with suppress(Exception):
                await ua.unregister(timeout=2)
        with suppress(Exception):
            await runtime.close()

def run_sip_worker(code):
    try:
        result = subprocess.run([sys.executable, __file__, "--sip-worker"],
                                input=code, text=True, capture_output=True,
                                timeout=50, check=False)
        permitted = {"recusada", "falha_registro", "falha_chamada_ou_sem_resposta",
                     "atendida_sem_audio_confirmado", "atendida_audio_enfileirado"}
        for line in reversed(result.stdout.splitlines()):
            if line.startswith("JUMO_RESULT:") and line[12:] in permitted:
                return line[12:]
    except (OSError, subprocess.TimeoutExpired):
        pass
    return "resultado_indeterminado"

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
    sip_attempts: list[float] = []
    sip_active = False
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

    @mcp.tool(structured_output=True, annotations=ToolAnnotations(
        readOnlyHint=False, destructiveHint=False, idempotentHint=False, openWorldHint=True))
    def ligar_linphone(simular: bool = True,
                       codigo: Annotated[str, Field(max_length=128)] = "") -> dict[str, Any]:
        """Alerta por chamada VoIP gratuita ao único usuário Linphone configurado.
        Padrão: simulação. Chamada real exige pedido explícito e código exclusivo.
        Não aceita destinatário, número telefônico ou mensagem. Não grava áudio.
        Não repita automaticamente uma falha."""
        nonlocal sip_active
        if simular:
            return {"estado": "simulada", "chamada_real": False, "canal": "linphone_sip"}
        if not sip_enabled():
            return {"estado": "recusada", "chamada_real": False, "motivo": "voip_desativado_ou_incompleto"}
        if not hmac.compare_digest(codigo.encode(), sip_settings()[3].encode()):
            return {"estado": "recusada", "chamada_real": False, "motivo": "codigo_invalido"}
        with lock:
            now = time.monotonic()
            sip_attempts[:] = [t for t in sip_attempts if t > now - WINDOW]
            if sip_active or (sip_attempts and now - sip_attempts[-1] < COOLDOWN_SECONDS):
                return {"estado": "recusada", "chamada_real": False, "motivo": "intervalo_minimo"}
            if len(sip_attempts) >= LIMIT:
                return {"estado": "recusada", "chamada_real": False, "motivo": "limite_24h"}
            sip_attempts.append(now)
            sip_active = True
        try:
            state = run_sip_worker(codigo)
            return {"estado": state, "canal": "linphone_sip",
                    "chamada_real": True if state.startswith("atendida") else None,
                    "entrega_audio_confirmada": False}
        finally:
            with lock:
                sip_active = False

    def prune(now: float):
        attempts[:] = [t for t in attempts if t > now - WINDOW]

    @mcp.tool(structured_output=True, annotations=ToolAnnotations(
        readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False))
    def consultar_limites() -> dict[str, Any]:
        """Consulta limites demonstrativos, sem ler dados de terceiros."""
        with lock:
            prune(time.monotonic())
            return {"modo": "voip" if sip_enabled() else "simulacao", "chamadas_reais_habilitadas": sip_enabled(),
                    "tentativas_24h": len(attempts), "limite_24h": LIMIT,
                    "intervalo_segundos": COOLDOWN_SECONDS,
                    "persistencia": "somente_na_instancia_atual",
                    "voip_habilitado": sip_enabled(),
                    "voip_configurado": sip_settings()[-1],
                    "voip_tentativas_24h": sum(t > time.monotonic() - WINDOW for t in sip_attempts),
                    "voip_limite_24h": LIMIT,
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
        return {"status": "ok", "modo": "voip" if sip_enabled() else "simulacao", "chamadas_reais_habilitadas": sip_enabled()}

    @app.get("/")
    def home():
        return {"servico": "Jumo Phone", "mcp": "/mcp", "modo": "voip" if sip_enabled() else "simulacao",
                "chamadas_reais_habilitadas": sip_enabled(), "aviso": "Endpoint demonstrativo público."}

    app.mount("/", mcp_asgi)
    return app


if __name__ == "__main__" and sys.argv[1:] == ["--sip-worker"]:
    print("JUMO_RESULT:" + asyncio.run(sip_worker()), flush=True)
