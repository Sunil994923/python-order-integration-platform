"""Shared pytest fixtures. Tests use in-memory SQLite and a fake Kafka producer."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.api.deps import get_order_service, get_producer
from app.config.settings import Settings
from app.database.session import Base, get_db
from app.kafka.producer import OrderEventProducer
from app.main import create_app
from app.services.order_service import OrderService


class FakeProducer(OrderEventProducer):
    def __init__(self, settings: Settings):
        super().__init__(settings, producer=None)
        self.published: list[tuple[str, dict, str | None]] = []

    def publish(self, topic: str, event: dict, key: str | None = None) -> None:
        self.published.append((topic, event, key))

    def close(self) -> None:
        return None


@pytest.fixture()
def settings() -> Settings:
    return Settings(
        app_env="test",
        database_url="sqlite:///:memory:",
        kafka_bootstrap_servers="localhost:9092",
        max_processing_attempts=3,
        retry_base_delay_seconds=0,
        warehouse_map={"BAROTA": "80679", "HYD01": "80680", "BLR01": "80681"},
    )


@pytest.fixture()
def db_engine():
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
        future=True,
    )

    @event.listens_for(engine, "connect")
    def _fk(dbapi_connection, connection_record):  # noqa: ARG001
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()

    Base.metadata.create_all(bind=engine)
    try:
        yield engine
    finally:
        Base.metadata.drop_all(bind=engine)
        engine.dispose()


@pytest.fixture()
def session_factory(db_engine):
    return sessionmaker(bind=db_engine, autoflush=False, autocommit=False, future=True)


@pytest.fixture()
def db_session(session_factory):
    session = session_factory()
    try:
        yield session
    finally:
        session.close()


@pytest.fixture()
def fake_producer(settings: Settings) -> FakeProducer:
    return FakeProducer(settings)


@pytest.fixture()
def client(settings: Settings, db_session, fake_producer: FakeProducer):
    app = create_app()

    def _override_db():
        try:
            yield db_session
        finally:
            pass

    def _override_producer():
        return fake_producer

    def _override_service():
        yield OrderService(db=db_session, settings=settings, producer=fake_producer)

    app.dependency_overrides[get_db] = _override_db
    app.dependency_overrides[get_producer] = _override_producer
    app.dependency_overrides[get_order_service] = _override_service

    with TestClient(app) as test_client:
        yield test_client

    app.dependency_overrides.clear()
