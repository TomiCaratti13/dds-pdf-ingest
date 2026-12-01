import httpx
from fastapi import UploadFile
from fastapi.testclient import TestClient
from io import BytesIO
from app.main import app, orchestrate
from app.services.resilience import TokenBucketRateLimiter


def _reset_app_resilience():
    app.state.extract_cb.reset()
    app.state.documents_cb.reset()
    app.state.extract_cache.clear()
    app.state.rate_limiter = TokenBucketRateLimiter(rate_rps=100.0, burst=100)


def test_orchestration_plain_text_checksum_and_correlation_id():
    _reset_app_resilience()
    calls = []

    def handler(request):
        calls.append(request)
        if request.url.path == "/extract":
            return httpx.Response(
                200,
                json={"content": "## Página 1", "text": "Texto", "page_count": 1, "has_images": False, "image_count": 0},
            )
        return httpx.Response(201, json={"id": "123", "text": "Texto"})

    with TestClient(app) as client:
        _reset_app_resilience()
        previous = app.state.client
        app.state.client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        res = client.post(
            "/documents/upload",
            files={"file": ("a.pdf", b"%PDF-example")},
            headers={"X-Correlation-ID": "corr-utn-2026"},
        )
        assert res.status_code == 201
        assert res.headers.get("X-Saga-Status") == "COMPLETED"
        assert res.headers.get("X-Correlation-ID") == "corr-utn-2026"
        assert calls[0].headers.get("X-Correlation-ID") == "corr-utn-2026"
        assert calls[1].headers.get("X-Correlation-ID") == "corr-utn-2026"
        assert b'"text":"Texto"' in calls[1].content
        app.state.client = previous


def test_invalid_and_busy_are_rejected_before_extraction():
    with TestClient(app) as client:
        _reset_app_resilience()
        assert client.post("/documents/upload", files={"file": ("a.pdf", b"bad")}).status_code == 400
        tokens = [app.state.slots.get_nowait() for _ in range(app.state.slots.qsize())]
        assert client.post("/documents/upload", files={"file": ("a.pdf", b"%PDF-test")}).status_code == 503
        for token in tokens:
            app.state.slots.put_nowait(token)


def test_timeout_504_dependency_down_502_and_invalid_contract_502():
    with TestClient(app) as client:
        previous = app.state.client

        # 1. Timeout 504
        def timeout_handler(request):
            raise httpx.ReadTimeout("Timeout simulado")

        _reset_app_resilience()
        app.state.client = httpx.AsyncClient(transport=httpx.MockTransport(timeout_handler))
        assert client.post("/documents/upload", files={"file": ("t.pdf", b"%PDF-timeout")}).status_code == 504

        # 2. Dependencia caída 502
        def down_handler(request):
            raise httpx.ConnectError("Conexión rechazada")

        _reset_app_resilience()
        app.state.client = httpx.AsyncClient(transport=httpx.MockTransport(down_handler))
        assert client.post("/documents/upload", files={"file": ("d.pdf", b"%PDF-down")}).status_code == 502

        # 3. Contrato inválido de extract 502
        def bad_contract_handler(request):
            return httpx.Response(200, json={"unexpected": "missing_text"})

        _reset_app_resilience()
        app.state.client = httpx.AsyncClient(transport=httpx.MockTransport(bad_contract_handler))
        assert client.post("/documents/upload", files={"file": ("c.pdf", b"%PDF-contract")}).status_code == 502

        app.state.client = previous


def test_duplicate_409_and_put_replacement():
    def handler(request):
        if request.url.path == "/extract":
            return httpx.Response(200, json={"content": "## Página 1", "text": "Nuevo", "page_count": 1})
        if request.method == "POST":
            return httpx.Response(409, json={"detail": "El archivo ya existe"})
        if request.method == "PUT":
            return httpx.Response(200, json={"id": "doc-1", "text": "Nuevo"})
        return httpx.Response(500)

    with TestClient(app) as client:
        _reset_app_resilience()
        previous = app.state.client
        app.state.client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        dup = client.post("/documents/upload", files={"file": ("dup.pdf", b"%PDF-dup1")})
        assert dup.status_code == 409
        upd = client.put("/documents/doc-1", files={"file": ("upd.pdf", b"%PDF-upd1")})
        assert upd.status_code == 200
        assert upd.json()["id"] == "doc-1"
        app.state.client = previous


def test_retry_recovers_from_transient_extract_failure():
    calls = []

    def handler(request):
        calls.append(request.url.path)
        if request.url.path == "/extract":
            if calls.count("/extract") == 1:
                return httpx.Response(503, json={"detail": "Ocupado temporalmente"})
            return httpx.Response(200, json={"content": "## Página 1", "text": "Recuperado", "page_count": 1})
        return httpx.Response(201, json={"id": "doc-retry", "text": "Recuperado"})

    with TestClient(app) as client:
        _reset_app_resilience()
        previous = app.state.client
        app.state.client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        res = client.post("/documents/upload", files={"file": ("retry.pdf", b"%PDF-retry-payload")})
        assert res.status_code == 201
        assert res.headers.get("X-Retries") == "1"
        assert calls.count("/extract") == 2
        app.state.client = previous


def test_cache_avoids_duplicate_extract_network_call():
    extract_calls = 0

    def handler(request):
        nonlocal extract_calls
        if request.url.path == "/extract":
            extract_calls += 1
            return httpx.Response(200, json={"content": "## Página 1", "text": "Cacheado", "page_count": 1})
        return httpx.Response(201, json={"id": "doc-cache", "text": "Cacheado"})

    with TestClient(app) as client:
        _reset_app_resilience()
        previous = app.state.client
        app.state.client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        payload = b"%PDF-cached-binary"
        r1 = client.post("/documents/upload", files={"file": ("c1.pdf", payload)})
        r2 = client.post("/documents/upload", files={"file": ("c2.pdf", payload)})
        assert r1.status_code == 201 and r1.headers.get("X-Extract-Cache") == "MISS"
        assert r2.status_code == 201 and r2.headers.get("X-Extract-Cache") == "HIT"
        assert extract_calls == 1
        app.state.client = previous


def test_circuit_breaker_opens_after_consecutive_failures():
    extract_hits = 0

    def handler(request):
        nonlocal extract_hits
        if request.url.path == "/extract":
            extract_hits += 1
            return httpx.Response(503, json={"detail": "Fallo persistente"})
        return httpx.Response(201, json={"id": "1"})

    with TestClient(app) as client:
        _reset_app_resilience()
        app.state.extract_cb.failure_threshold = 1
        previous = app.state.client
        app.state.client = httpx.AsyncClient(transport=httpx.MockTransport(handler))

        r1 = client.post("/documents/upload", files={"file": ("cb1.pdf", b"%PDF-cb1")})
        assert r1.status_code == 503
        assert app.state.extract_cb.state == "OPEN"
        hits_after_first = extract_hits

        r2 = client.post("/documents/upload", files={"file": ("cb2.pdf", b"%PDF-cb2")})
        assert r2.status_code == 503
        assert r2.headers.get("X-Circuit-State") == "OPEN"
        assert extract_hits == hits_after_first
        app.state.client = previous
        _reset_app_resilience()


def test_rate_limiter_rejects_excess_traffic_with_429():
    with TestClient(app) as client:
        _reset_app_resilience()
        app.state.rate_limiter = TokenBucketRateLimiter(rate_rps=0.01, burst=1)
        r1 = client.post("/documents/upload", files={"file": ("a.pdf", b"bad")})
        assert r1.status_code == 400
        r2 = client.post("/documents/upload", files={"file": ("a.pdf", b"bad")})
        assert r2.status_code == 429
        assert r2.headers.get("Retry-After") == "1"
        _reset_app_resilience()


async def test_saga_compensates_persisted_document_on_downstream_failure():
    _reset_app_resilience()
    deleted_ids = []

    def handler(request):
        if request.url.path == "/extract":
            return httpx.Response(200, json={"content": "## Página 1", "text": "Saga", "page_count": 1})
        if request.url.path == "/internal/documents" and request.method == "POST":
            return httpx.Response(201, json={"id": "saga-doc-99", "text": "Saga"})
        if request.url.path == "/documents/saga-doc-99" and request.method == "DELETE":
            deleted_ids.append("saga-doc-99")
            return httpx.Response(204)
        return httpx.Response(500)

    previous = app.state.client
    app.state.client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    try:
        upload = UploadFile(filename="saga.pdf", file=BytesIO(b"%PDF-saga-rollback"))

        async def failing_post_hook():
            raise ValueError("Error en paso posterior de la SAGA")

        try:
            await orchestrate(upload, post_commit_hook=failing_post_hook)
        except Exception:
            pass
        assert deleted_ids == ["saga-doc-99"]
    finally:
        app.state.client = previous
