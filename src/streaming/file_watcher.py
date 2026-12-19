"""
Watchdog File Watcher (Phase 5)

Monitors data/documents/ for added, modified, and deleted PDF/TXT files.
Debounces rapid filesystem events, waits until file writes finish, and
publishes events to Kafka (never calling the RAG ingestion pipeline directly).
"""

import argparse
import logging
import threading
import time
from pathlib import Path

from watchdog.events import FileSystemEvent, FileSystemEventHandler
from watchdog.observers import Observer

from src.ingestion.pipeline import ALL_SUPPORTED_EXTENSIONS
from src.streaming.config import KafkaConfig
from src.streaming.producer import DocumentEventProducer

logger = logging.getLogger(__name__)

SUPPORTED_EXTENSIONS = ALL_SUPPORTED_EXTENSIONS
IGNORED_SUFFIXES = {".tmp", ".part", ".crdownload", ".swp", ".swx"}


def is_supported_document(file_path: str | Path) -> bool:
    """Return True only for real .pdf and .txt files (ignoring hidden/temp files)."""
    path = Path(file_path)
    name = path.name
    if name.startswith(".") or name.startswith("~$"):
        return False
    if path.suffix.lower() in IGNORED_SUFFIXES:
        return False
    return path.suffix.lower() in SUPPORTED_EXTENSIONS


def _wait_until_file_stable(path: Path, check_interval: float = 0.2, retries: int = 5) -> bool:
    """
    Ensure a file is completely written/copied before reading it.
    Returns True if the file exists and its size stabilizes.
    """
    last_size = -1
    for _ in range(retries):
        if not path.is_file():
            return False
        try:
            current_size = path.stat().st_size
            if current_size == last_size and current_size > 0:
                return True
            last_size = current_size
        except OSError:
            return False
        time.sleep(check_interval)
    return path.is_file() and last_size >= 0


class DocumentWatchHandler(FileSystemEventHandler):
    """Handles watchdog events with per-file debouncing and forwards to Kafka."""

    def __init__(
        self,
        producer: DocumentEventProducer,
        docs_dir: Path,
        debounce_seconds: float = 1.5,
    ) -> None:
        super().__init__()
        self.producer = producer
        self.docs_dir = docs_dir
        self.debounce_seconds = debounce_seconds
        self._lock = threading.Lock()
        self._timers: dict[str, threading.Timer] = {}
        self._known_files: set[str] = {
            str(p.resolve())
            for p in docs_dir.iterdir()
            if p.is_file() and is_supported_document(p)
        } if docs_dir.exists() else set()

    def _schedule(self, file_path: str, action: str) -> None:
        resolved = str(Path(file_path).resolve())
        with self._lock:
            existing = self._timers.pop(resolved, None)
            if existing is not None:
                existing.cancel()

            timer = threading.Timer(
                self.debounce_seconds,
                self._dispatch,
                args=(file_path, resolved, action),
            )
            timer.daemon = True
            self._timers[resolved] = timer
            timer.start()

    def _dispatch(self, file_path: str, resolved: str, action: str) -> None:
        with self._lock:
            self._timers.pop(resolved, None)

        path = Path(file_path)

        if action == "deleted":
            if resolved in self._known_files or not path.exists():
                self._known_files.discard(resolved)
                self.producer.publish_file_deleted(path)
                logger.info("Dispatched DOCUMENT_DELETED for %s", path.name)
            return

        if not _wait_until_file_stable(path):
            logger.warning("File not ready or disappeared before publish: %s", path.name)
            return

        if resolved not in self._known_files:
            event = self.producer.publish_file_added(path)
            self._known_files.add(resolved)
            if event is not None:
                logger.info("Dispatched DOCUMENT_ADDED for %s", path.name)
        else:
            event = self.producer.publish_file_modified(path)
            if event is not None:
                logger.info("Dispatched DOCUMENT_MODIFIED for %s", path.name)

    def on_created(self, event: FileSystemEvent) -> None:
        if not event.is_directory and is_supported_document(event.src_path):
            self._schedule(event.src_path, "upsert")

    def on_modified(self, event: FileSystemEvent) -> None:
        if not event.is_directory and is_supported_document(event.src_path):
            self._schedule(event.src_path, "upsert")

    def on_deleted(self, event: FileSystemEvent) -> None:
        if not event.is_directory and is_supported_document(event.src_path):
            self._schedule(event.src_path, "deleted")

    def on_moved(self, event: FileSystemEvent) -> None:
        if event.is_directory:
            return
        if is_supported_document(event.src_path):
            self._schedule(event.src_path, "deleted")
        dest_path = getattr(event, "dest_path", "")
        if dest_path and is_supported_document(dest_path):
            self._schedule(dest_path, "upsert")

    def cancel_all(self) -> None:
        with self._lock:
            for timer in self._timers.values():
                timer.cancel()
            self._timers.clear()


def run_file_watcher(config: KafkaConfig | None = None) -> None:
    """Start monitoring docs_dir and publishing events to Kafka until Ctrl+C."""
    cfg = config or KafkaConfig()
    cfg.docs_dir.mkdir(parents=True, exist_ok=True)

    producer = DocumentEventProducer(config=cfg, ensure_topics=True)
    handler = DocumentWatchHandler(
        producer=producer,
        docs_dir=cfg.docs_dir,
        debounce_seconds=cfg.debounce_seconds,
    )

    observer = Observer()
    observer.schedule(handler, str(cfg.docs_dir), recursive=False)
    observer.start()

    print(
        f"File watcher started -> monitoring '{cfg.docs_dir}' "
        f"(publishing to Kafka topic '{cfg.events_topic}' at {cfg.bootstrap_servers})"
    )
    print("Press Ctrl+C to stop.\n")

    try:
        while True:
            time.sleep(1.0)
    except KeyboardInterrupt:
        print("\nStopping file watcher...")
    finally:
        handler.cancel_all()
        observer.stop()
        observer.join()
        producer.close()
        print("File watcher stopped.")


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    parser = argparse.ArgumentParser(description="Watch data/documents and publish Kafka events.")
    parser.add_argument(
        "--docs-dir",
        type=Path,
        default=KafkaConfig.docs_dir,
        help="Directory to watch for PDF/TXT files (default: data/documents)",
    )
    args = parser.parse_args()
    run_file_watcher(KafkaConfig(docs_dir=args.docs_dir))

