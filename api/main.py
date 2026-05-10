"""
LedgerFlow FastAPI Application
"""
import logging
import os
import sys
from contextlib import asynccontextmanager

import structlog
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from prometheus_client import make_asgi_app
from starlette.middleware.cors import CORSMiddleware

from api.config import get_settings
from api.middleware.logging import StructuredLoggingMiddleware
from api.routes import payments, accounts, chargebacks, reconciliation, auth

settings = get_settings()

# Configure structured JSON logging
logging.basicConfig(
    level=getattr(logging, settings.log_level.upper(), logging.INFO),
    stream=sys.stdout,
    format='{"time":"%(asctime)s","level":"%(levelname)s","logger":"%(name)s","msg":%(message)s}',
)
logger = logging.getLogger("ledgerflow.main")


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info('{"event":"startup","service":"ledgerflow-api","version":"1.0.0"}')
    yield
    logger.info('{"event":"shutdown","service":"ledgerflow-api"}')


app = FastAPI(
    title="LedgerFlow API",
    description=(
        "Production-grade payment processing and reconciliation engine. "
        "Implements double-entry ledger, idempotent payments, chargeback state machine, "
        "and Kafka-driven reconciliation pipeline."
    ),
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc",
    openapi_url="/openapi.json",
    lifespan=lifespan,
)

# Middleware
app.add_middleware(StructuredLoggingMiddleware)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Prometheus metrics endpoint
metrics_app = make_asgi_app()
app.mount("/metrics", metrics_app)

# Routers
app.include_router(auth.router)
app.include_router(payments.router)
app.include_router(accounts.router)
app.include_router(chargebacks.router)
app.include_router(reconciliation.router)


@app.get("/health", tags=["Health"], summary="Health check")
async def health():
    from api.database import engine
    import redis.asyncio as aioredis

    checks = {}

    # DB health
    try:
        async with engine.connect() as conn:
            await conn.execute(__import__("sqlalchemy").text("SELECT 1"))
        checks["postgres"] = "ok"
    except Exception as exc:
        checks["postgres"] = f"error: {exc}"

    # Redis health
    try:
        r = aioredis.from_url(settings.redis_url)
        await r.ping()
        await r.aclose()
        checks["redis"] = "ok"
    except Exception as exc:
        checks["redis"] = f"error: {exc}"

    all_ok = all(v == "ok" for v in checks.values())
    return JSONResponse(
        status_code=200 if all_ok else 503,
        content={"status": "healthy" if all_ok else "degraded", "checks": checks, "version": "1.0.0"},
    )


@app.get("/", tags=["Root"])
async def root():
    return {
        "service": "LedgerFlow API",
        "version": "1.0.0",
        "docs": "/docs",
        "health": "/health",
        "metrics": "/metrics",
    }
