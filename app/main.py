"""Recibe PDF en memoria y coordina servicios aplicando patrones de resiliencia:
SAGA con Orquestador, Circuit Breaker, Retry, Rate Limit, Bulkhead, Cache y Correlation ID.
"""
import asyncio
import hashlib
from contextlib import asynccontextmanager
from uuid import uuid4
import httpx
from fastapi import FastAPI, Depends, HTTPException, Request, UploadFile
from starlette.responses import JSONResponse
from app.core.config import settings
from app.services.resilience import (
    CircuitBreaker,
    CircuitOpenError,
    LRUTTLCache,
    SagaOrchestrator,
    TokenBucketRateLimiter,
    retry_async,
)
from app.services.upload_service import receive_pdf, PDF_UPLOAD_BODY

SECURITY_HEADERS = {
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Referrer-Policy": "no-referrer",
}


def _init_state(target_app: FastAPI) -> None:
    if not hasattr(target_app.state, "slots"):
        target_app.state.slots = asyncio.Queue(maxsize=settings.MAX_INFLIGHT)
        for _ in range(settings.MAX_INFLIGHT):
            target_app.state.slots.put_nowait(True)
    if not hasattr(target_app.state, "extract_cb"):
        target_app.state.extract_cb = CircuitBreaker(
            "extract",
            failure_threshold=settings.CB_FAILURE_THRESHOLD,
            recovery_timeout=settings.CB_RECOVERY_TIMEOUT,
        )
    if not hasattr(target_app.state, "documents_cb"):
        target_app.state.documents_cb = CircuitBreaker(
            "documents",
            failure_threshold=settings.CB_FAILURE_THRESHOLD,
            recovery_timeout=settings.CB_RECOVERY_TIMEOUT,
        )
    if not hasattr(target_app.state, "rate_limiter"):
        target_app.state.rate_limiter = TokenBucketRateLimiter(
            rate_rps=settings.RATE_LIMIT_RPS,
            burst=settings.RATE_LIMIT_BURST,
        )
    if not hasattr(target_app.state, "extract_cache"):
        target_app.state.extract_cache = LRUTTLCache(
            maxsize=settings.CACHE_MAX_SIZE,
            ttl=settings.CACHE_TTL_SECONDS,
        )


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.client = httpx.AsyncClient(
        timeout=httpx.Timeout(settings.UPSTREAM_TIMEOUT, connect=3),
        trust_env=False,
    )
    _init_state(app)
    yield
    await app.state.client.aclose()


app = FastAPI(title="PDF Ingest", lifespan=lifespan)
_init_state(app)


@app.middleware("http")
async def add_security_and_correlation_headers(request: Request, call_next):
    corr_id = request.headers.get("X-Correlation-ID") or request.headers.get("X-Request-ID") or uuid4().hex
    request.state.correlation_id = corr_id
    response = await call_next(request)
    for k, v in SECURITY_HEADERS.items():
        response.headers.setdefault(k, v)
    response.headers.setdefault("X-Correlation-ID", corr_id)
    return response


async def admission():
    _init_state(app)
    if not app.state.rate_limiter.allow():
        raise HTTPException(
            429,
            "Límite de tasa excedido (Rate Limit)",
            headers={"Retry-After": "1"},
        )
    # Admisión Bulkhead antes de recibir el cuerpo: acota archivos simultáneos en RAM.
    try:
        app.state.slots.get_nowait()
    except asyncio.QueueEmpty:
        raise HTTPException(503, "Servicio ocupado", headers={"Retry-After": "1"})
    try:
        yield
    finally:
        app.state.slots.put_nowait(True)


@app.get("/health")
async def health():
    _init_state(app)
    return {
        "status": "ok",
        "service": "ingest",
        "circuits": {
            "extract": app.state.extract_cb.state,
            "documents": app.state.documents_cb.state,
        },
    }


async def _call_extract_with_resilience(content: bytes, checksum: str, corr_id: str) -> tuple[dict, str, int]:
    """Ejecuta o recupera de caché la extracción con Circuit Breaker y Retry."""
    cached = app.state.extract_cache.get(checksum)
    if cached is not None:
        return cached, "HIT", 0

    cb: CircuitBreaker = app.state.extract_cb
    if not cb.allow_request():
        raise CircuitOpenError("extract")

    async def _do_post():
        return await app.state.client.post(
            settings.EXTRACT_URL + "/extract",
            content=content,
            headers={"Content-Type": "application/pdf", "X-Correlation-ID": corr_id},
        )

    try:
        extracted, retries = await retry_async(
            _do_post,
            max_retries=settings.MAX_RETRIES,
            base_delay=settings.RETRY_BASE_DELAY,
            should_retry_result=lambda r: r.status_code in (502, 503, 504),
            should_retry_exc=lambda e: isinstance(e, (httpx.TimeoutException, httpx.RequestError)),
        )
    except (httpx.TimeoutException, httpx.RequestError):
        cb.record_failure()
        raise

    if extracted.status_code >= 500:
        cb.record_failure()
    else:
        cb.record_success()

    if extracted.status_code != 200:
        status = extracted.status_code if extracted.status_code in (400, 413, 429, 503) else 502
        raise HTTPException(
            status_code=status,
            detail="No se pudo extraer el PDF",
            headers={"Retry-After": "1"} if status in (429, 503) else None,
        )

    result = extracted.json()
    if not isinstance(result, dict) or not isinstance(result.get("text"), str):
        cb.record_failure()
        raise ValueError("Contrato de extract inválido")

    app.state.extract_cache.put(checksum, result)
    return result, "MISS", retries


async def orchestrate(
    file: UploadFile,
    doc_id: str | None = None,
    post_commit_hook=None,
    correlation_id: str | None = None,
):
    _init_state(app)
    corr_id = correlation_id or uuid4().hex
    if not (file.filename or "").lower().endswith(".pdf"):
        raise HTTPException(400, "Se requiere extensión PDF")
    content = await file.read()
    if not content.startswith(b"%PDF-"):
        raise HTTPException(400, "Firma PDF inválida")

    checksum = hashlib.sha256(content).hexdigest()
    saga = SagaOrchestrator()
    context: dict = {}

    async def step_extract():
        result, cache_status, retries = await _call_extract_with_resilience(content, checksum, corr_id)
        context["extract"] = result
        context["cache_status"] = cache_status
        context["retries"] = retries
        return result

    async def step_persist():
        doc_cb: CircuitBreaker = app.state.documents_cb
        if not doc_cb.allow_request():
            raise CircuitOpenError("documents")
        result = context["extract"]
        data = {
            "filename": file.filename,
            "text": result["text"],
            "checksum": checksum,
            "size": len(content),
        }
        url = settings.DOCUMENTS_URL + "/internal/documents"
        req_headers = {"X-Correlation-ID": corr_id}
        try:
            response = await (
                app.state.client.post(url, json=data, headers=req_headers)
                if doc_id is None
                else app.state.client.put(url + "/" + doc_id, json=data, headers=req_headers)
            )
        except (httpx.TimeoutException, httpx.RequestError):
            doc_cb.record_failure()
            raise

        if response.status_code >= 500:
            doc_cb.record_failure()
        else:
            doc_cb.record_success()

        if response.status_code not in (200, 201, 404, 409, 422, 503):
            raise HTTPException(502, "Respuesta inesperada de documents")

        payload = response.json()
        context["response_status"] = response.status_code
        context["response_payload"] = payload
        if response.status_code == 201 and isinstance(payload, dict) and "id" in payload:
            context["created_id"] = payload["id"]
        return response

    async def compensate_persist():
        created_id = context.get("created_id")
        if created_id:
            await app.state.client.delete(
                f"{settings.DOCUMENTS_URL}/documents/{created_id}",
                headers={"X-Correlation-ID": corr_id},
            )

    saga.add_step("extract_pdf", step_extract)
    saga.add_step("persist_document", step_persist, compensate=compensate_persist)
    if post_commit_hook is not None:
        saga.add_step("post_commit_verification", post_commit_hook)

    try:
        await saga.execute()
        status_code = context["response_status"]
        headers = {
            "X-Extract-Cache": context.get("cache_status", "MISS"),
            "X-Saga-Status": saga.status,
            "X-Retries": str(context.get("retries", 0)),
            "X-Correlation-ID": corr_id,
        }
        if status_code == 503:
            headers["Retry-After"] = "1"
        return JSONResponse(
            status_code=status_code,
            content=context["response_payload"],
            headers=headers,
        )
    except CircuitOpenError as exc:
        return JSONResponse(
            status_code=503,
            content={"detail": f"Circuito abierto temporalmente para {exc.service}"},
            headers={
                "Retry-After": "1",
                "X-Circuit-State": "OPEN",
                "X-Saga-Status": saga.status,
                "X-Correlation-ID": corr_id,
            },
        )
    except HTTPException as exc:
        return JSONResponse(
            status_code=exc.status_code,
            content={"detail": exc.detail},
            headers={**(exc.headers or {}), "X-Saga-Status": saga.status, "X-Correlation-ID": corr_id},
        )
    except httpx.TimeoutException:
        raise HTTPException(504, "Tiempo de espera del servicio agotado")
    except httpx.RequestError:
        raise HTTPException(502, "Servicio dependiente no disponible")
    except (ValueError, KeyError, TypeError):
        raise HTTPException(502, "Contrato de respuesta inválido")


@app.post("/documents/upload", dependencies=[Depends(admission)], openapi_extra=PDF_UPLOAD_BODY)
async def upload(request: Request, file: UploadFile = Depends(receive_pdf)):
    corr_id = getattr(request.state, "correlation_id", None)
    return await orchestrate(file, correlation_id=corr_id)


@app.put("/documents/{doc_id}", dependencies=[Depends(admission)], openapi_extra=PDF_UPLOAD_BODY)
async def replace(doc_id: str, request: Request, file: UploadFile = Depends(receive_pdf)):
    corr_id = getattr(request.state, "correlation_id", None)
    return await orchestrate(file, doc_id, correlation_id=corr_id)
