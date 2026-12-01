"""Patrones fundamentales de resiliencia para microservicios:
- SAGA con Orquestador y transacciones compensatorias (LIFO)
- Retry con Exponential Backoff
- Circuit Breaker (CLOSED -> OPEN -> HALF_OPEN)
- Rate Limit (Token Bucket)
- Cache LRU + TTL indexado por SHA-256
"""
import asyncio
from collections import OrderedDict
from dataclasses import dataclass, field
from time import monotonic
from typing import Any, Awaitable, Callable


class CircuitOpenError(Exception):
    """Se lanza cuando el Circuit Breaker está en estado OPEN."""

    def __init__(self, service: str):
        super().__init__(f"Circuito abierto para {service}")
        self.service = service


class CircuitBreaker:
    """Circuit Breaker con estados CLOSED, OPEN y HALF_OPEN."""

    def __init__(self, name: str, failure_threshold: int = 3, recovery_timeout: float = 10.0):
        self.name = name
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.state = "CLOSED"
        self.failures = 0
        self.opened_at = 0.0

    def allow_request(self) -> bool:
        if self.state == "CLOSED":
            return True
        if self.state == "OPEN":
            if monotonic() - self.opened_at >= self.recovery_timeout:
                self.state = "HALF_OPEN"
                return True
            return False
        # En HALF_OPEN permite la petición de prueba
        return True

    def record_success(self) -> None:
        self.failures = 0
        self.state = "CLOSED"

    def record_failure(self) -> None:
        self.failures += 1
        if self.state == "HALF_OPEN" or self.failures >= self.failure_threshold:
            self.state = "OPEN"
            self.opened_at = monotonic()

    def reset(self) -> None:
        self.state = "CLOSED"
        self.failures = 0
        self.opened_at = 0.0


async def retry_async(
    operation: Callable[[], Awaitable[Any]],
    max_retries: int = 2,
    base_delay: float = 0.05,
    should_retry_result: Callable[[Any], bool] | None = None,
    should_retry_exc: Callable[[Exception], bool] | None = None,
) -> tuple[Any, int]:
    """Ejecuta una operación asíncrona idempotente con reintentos y backoff exponencial.
    Devuelve (resultado, cantidad_de_reintentos_realizados).
    """
    attempts = 0
    while True:
        try:
            result = await operation()
            if attempts < max_retries and should_retry_result and should_retry_result(result):
                attempts += 1
                if base_delay > 0:
                    await asyncio.sleep(base_delay * (2 ** (attempts - 1)))
                continue
            return result, attempts
        except Exception as exc:
            if attempts < max_retries and should_retry_exc and should_retry_exc(exc):
                attempts += 1
                if base_delay > 0:
                    await asyncio.sleep(base_delay * (2 ** (attempts - 1)))
                continue
            raise


class TokenBucketRateLimiter:
    """Rate Limiter en memoria basado en algoritmo Token Bucket."""

    def __init__(self, rate_rps: float = 100.0, burst: int = 100):
        self.rate = rate_rps
        self.burst = float(burst)
        self.tokens = float(burst)
        self.last_refill = monotonic()

    def allow(self) -> bool:
        now = monotonic()
        elapsed = now - self.last_refill
        self.tokens = min(self.burst, self.tokens + elapsed * self.rate)
        self.last_refill = now
        if self.tokens < 1.0:
            return False
        self.tokens -= 1.0
        return True

    def reset(self) -> None:
        self.tokens = self.burst
        self.last_refill = monotonic()


class LRUTTLCache:
    """Caché LRU en memoria con expiración TTL indexado por checksum SHA-256."""

    def __init__(self, maxsize: int = 128, ttl: float = 300.0):
        self.maxsize = maxsize
        self.ttl = ttl
        self._store: OrderedDict[str, tuple[Any, float]] = OrderedDict()

    def get(self, key: str) -> Any | None:
        if self.maxsize <= 0 or key not in self._store:
            return None
        value, expires_at = self._store[key]
        if monotonic() > expires_at:
            del self._store[key]
            return None
        self._store.move_to_end(key)
        return value

    def put(self, key: str, value: Any) -> None:
        if self.maxsize <= 0:
            return
        if key in self._store:
            self._store.move_to_end(key)
        elif len(self._store) >= self.maxsize:
            self._store.popitem(last=False)
        self._store[key] = (value, monotonic() + self.ttl)

    def clear(self) -> None:
        self._store.clear()


@dataclass
class SagaStep:
    name: str
    action: Callable[[], Awaitable[Any]]
    compensate: Callable[[], Awaitable[Any]] | None = None


@dataclass
class SagaOrchestrator:
    """Orquestador SAGA que ejecuta pasos secuenciales y aplica compensaciones en orden inverso (LIFO) ante fallos."""

    steps: list[SagaStep] = field(default_factory=list)
    completed_steps: list[str] = field(default_factory=list)
    compensated_steps: list[str] = field(default_factory=list)
    status: str = "PENDING"

    def add_step(
        self,
        name: str,
        action: Callable[[], Awaitable[Any]],
        compensate: Callable[[], Awaitable[Any]] | None = None,
    ) -> None:
        self.steps.append(SagaStep(name=name, action=action, compensate=compensate))

    async def execute(self) -> Any:
        self.status = "RUNNING"
        executed_compensations: list[tuple[str, Callable[[], Awaitable[Any]]]] = []
        last_result: Any = None
        try:
            for step in self.steps:
                last_result = await step.action()
                self.completed_steps.append(step.name)
                if step.compensate is not None:
                    executed_compensations.append((step.name, step.compensate))
            self.status = "COMPLETED"
            return last_result
        except Exception:
            self.status = "COMPENSATING"
            for step_name, comp_fn in reversed(executed_compensations):
                try:
                    await comp_fn()
                    self.compensated_steps.append(step_name)
                except Exception:
                    pass
            self.status = "COMPENSATED" if self.compensated_steps else "FAILED"
            raise
