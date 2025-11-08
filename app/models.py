from sqlalchemy import Column, Integer, String, DateTime, JSON
from sqlalchemy.sql import func
from .database import Base

class ProcessedEvent(Base):
    __tablename__ = "processed_events"

    id = Column(Integer, primary_key=True, index=True)
    event_hash = Column(String, unique=True, index=True, nullable=False)
    payload = Column(JSON, nullable=False)
    processed_at = Column(DateTime(timezone=True), server_default=func.now())
    worker_id = Column(String, nullable=False)

    def __repr__(self):
        return f"<ProcessedEvent(id={self.id}, hash='{self.event_hash[:10]}...')>"