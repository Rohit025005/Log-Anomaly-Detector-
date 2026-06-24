"""SQLite persistence layer for analysis runs and anomaly records."""
import os
from datetime import datetime
from contextlib import contextmanager
from sqlalchemy import create_engine, Column, Integer, String, Float, DateTime, ForeignKey
from sqlalchemy.orm import declarative_base, sessionmaker

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./anomaly_detector.db")

engine = create_engine(DATABASE_URL, connect_args={"check_same_thread": False})
SessionLocal = sessionmaker(bind=engine)
Base = declarative_base()


class AnalysisRun(Base):
    __tablename__ = "analysis_runs"

    id            = Column(Integer, primary_key=True, autoincrement=True)
    created_at    = Column(DateTime, default=datetime.utcnow)
    log_file      = Column(String, nullable=False)
    total_ips     = Column(Integer)
    anomalies_found = Column(Integer)


class AnomalyRecord(Base):
    __tablename__ = "anomaly_records"

    id             = Column(Integer, primary_key=True, autoincrement=True)
    run_id         = Column(Integer, ForeignKey("analysis_runs.id"), nullable=False)
    ip             = Column(String)
    anomaly_score  = Column(Float)
    error_rate     = Column(Float)
    req_per_minute = Column(Float)
    avg_bytes      = Column(Float)
    reasons        = Column(String)  # comma-separated


@contextmanager
def get_session():
    session = SessionLocal()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


def init_db():
    Base.metadata.create_all(bind=engine)


def save_run(log_file: str, total_ips: int, anomalies_found: int) -> int:
    with get_session() as s:
        run = AnalysisRun(log_file=log_file, total_ips=total_ips, anomalies_found=anomalies_found)
        s.add(run)
        s.flush()
        run_id = run.id
    return run_id


def save_anomalies(run_id: int, report: list[dict]):
    with get_session() as s:
        s.bulk_save_objects([
            AnomalyRecord(
                run_id=run_id,
                ip=r["ip"],
                anomaly_score=r["anomaly_score"],
                error_rate=r["error_rate"],
                req_per_minute=r["req_per_minute"],
                avg_bytes=r["avg_bytes"],
                reasons=", ".join(r["reasons"]),
            )
            for r in report
        ])


def get_all_runs() -> list[dict]:
    with get_session() as s:
        runs = s.query(AnalysisRun).order_by(AnalysisRun.created_at.desc()).all()
        return [
            {
                "id": r.id,
                "created_at": str(r.created_at),
                "log_file": r.log_file,
                "total_ips": r.total_ips,
                "anomalies_found": r.anomalies_found,
            }
            for r in runs
        ]


def get_run_anomalies(run_id: int) -> list[dict]:
    with get_session() as s:
        records = s.query(AnomalyRecord).filter(AnomalyRecord.run_id == run_id).all()
        return [
            {
                "ip": r.ip,
                "anomaly_score": r.anomaly_score,
                "error_rate": r.error_rate,
                "req_per_minute": r.req_per_minute,
                "avg_bytes": r.avg_bytes,
                "reasons": r.reasons,
            }
            for r in records
        ]


def run_exists(run_id: int) -> bool:
    with get_session() as s:
        return s.query(AnalysisRun).filter(AnalysisRun.id == run_id).first() is not None
