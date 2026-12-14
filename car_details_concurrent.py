from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from queue import Empty, Queue
from threading import Event, Lock
import json
import random
import time
from uuid import uuid4

from playwright.sync_api import Error as PlaywrightError
from playwright.sync_api import TimeoutError as PlaywrightTimeoutError
from playwright.sync_api import sync_playwright

import car_details_from_link as car


ROOT = Path(__file__).resolve().parent
LINKS_FILE = ROOT / "links2.json"
CARS_FILE = ROOT / "cars.json"
FAILED_FILE = ROOT / "failed_links.json"
STATE_FILE = ROOT / "state.json"
MAX_WORKERS = 3
MAX_RETRIES = 3
CHECKPOINT_EVERY = 10
RATE_LIMIT_BACKOFF_SECONDS = 60


class RateLimitCooldown:
    def __init__(self):
        self._lock = Lock()
        self._blocked_until = 0.0

    def wait(self):
        while True:
            with self._lock:
                wait_seconds = self._blocked_until - time.monotonic()
            if wait_seconds <= 0:
                return
            time.sleep(wait_seconds)

    def defer(self, seconds):
        with self._lock:
            self._blocked_until = max(
                self._blocked_until,
                time.monotonic() + seconds,
            )


def parse_retry_after(value):
    if not value:
        return None

    try:
        return max(0.0, float(value))
    except ValueError:
        try:
            retry_at = parsedate_to_datetime(value)
        except (TypeError, ValueError, OverflowError):
            return None

        if retry_at.tzinfo is None:
            retry_at = retry_at.replace(tzinfo=timezone.utc)
        return max(
            0.0,
            (retry_at - datetime.now(timezone.utc)).total_seconds(),
        )


def save_json(path, value):
    temporary_path = path.with_name(
        f"{path.name}.{uuid4().hex}.tmp"
    )
    temporary_path.write_text(
        json.dumps(value, indent=4, ensure_ascii=False),
        encoding="utf-8",
    )
    for attempt in range(5):
        try:
            temporary_path.replace(path)
            return
        except PermissionError:
            if attempt == 4:
                raise
            time.sleep(0.25 * (2**attempt))


def extract_with_retries(page, link, request_limiter):
    for attempt in range(1, MAX_RETRIES + 1):
        time.sleep(random.uniform(0.5, 1))
        request_limiter.wait()
        try:
            listing = car.extract_car_details(
                page,
                link,
                raise_on_rate_limit=True,
            )
            if not listing.get("make") or not listing.get("model"):
                raise ValueError("pagina nu contine marca si modelul")
            return listing, None
        except car.ListingUnavailableError as error:
            return None, str(error)
        except car.RateLimitedError as error:
            delay = parse_retry_after(error.retry_after)
            if delay is None:
                delay = RATE_LIMIT_BACKOFF_SECONDS * (2 ** (attempt - 1))
            request_limiter.defer(delay)
            if attempt == MAX_RETRIES:
                return None, f"HTTP 429; oprire dupa {MAX_RETRIES} incercari"
        except (PlaywrightError, PlaywrightTimeoutError, ValueError) as error:
            if attempt == MAX_RETRIES:
                return None, str(error)

    return None, "extragerea a eșuat fără un mesaj de eroare"


def scrape_worker(links_queue, results_queue, stop_event, request_limiter):
    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(headless=False)
            try:
                context = browser.new_context(storage_state=str(STATE_FILE))
                page = context.new_page()

                while not stop_event.is_set():
                    try:
                        link = links_queue.get_nowait()
                    except Empty:
                        return

                    if link is None or stop_event.is_set():
                        return

                    listing, error = extract_with_retries(
                        page,
                        link,
                        request_limiter,
                    )
                    results_queue.put(("result", link, listing, error))
            finally:
                browser.close()
    finally:
        results_queue.put(("worker_done", None, None, None))


def main():
    with LINKS_FILE.open(encoding="utf-8") as file:
        links = json.load(file)
    if not isinstance(links, list) or not all(
        isinstance(link, str) and link for link in links
    ):
        raise ValueError("links.json trebuie să conțină o listă de linkuri.")

    try:
        with CARS_FILE.open(encoding="utf-8") as file:
            cars = json.load(file)
    except FileNotFoundError:
        cars = []
    if not isinstance(cars, list):
        raise ValueError("cars.json trebuie să conțină o listă de anunțuri.")

    try:
        with FAILED_FILE.open(encoding="utf-8") as file:
            previous_failures = json.load(file)
    except FileNotFoundError:
        previous_failures = []
    if not isinstance(previous_failures, list) or not all(
        isinstance(failure, dict)
        and isinstance(failure.get("url"), str)
        and failure["url"]
        for failure in previous_failures
    ):
        raise ValueError("failed_links.json trebuie să conțină linkuri eșuate.")

    failed_by_url = {
        failure["url"]: failure
        for failure in previous_failures
    }

    existing_ids = {
        listing.get("listing_id")
        for listing in cars
        if isinstance(listing, dict) and listing.get("listing_id")
    }

    links_to_scrape = []
    queued_ids = set(existing_ids)
    all_links = dict.fromkeys([*links, *failed_by_url])
    for link in all_links:
        listing_id = car.extract_listing_id(link)
        if listing_id and listing_id in queued_ids:
            print(f"Anuntul {listing_id} exista deja; se omite.")
            failed_by_url.pop(link, None)
        else:
            links_to_scrape.append(link)
            if listing_id:
                queued_ids.add(listing_id)

    if not links_to_scrape:
        save_json(CARS_FILE, cars)
        save_json(FAILED_FILE, list(failed_by_url.values()))
        print("Nu exista linkuri noi de procesat.")
        return

    links_queue = Queue()
    results_queue = Queue()
    stop_event = Event()
    for link in links_to_scrape:
        links_queue.put(link)

    worker_count = min(MAX_WORKERS, len(links_to_scrape))
    request_limiter = RateLimitCooldown()
    for _ in range(worker_count):
        links_queue.put(None)

    executor = ThreadPoolExecutor(max_workers=worker_count)
    workers = [
        executor.submit(
            scrape_worker,
            links_queue,
            results_queue,
            stop_event,
            request_limiter,
        )
        for _ in range(worker_count)
    ]

    completed = 0
    finished_workers = 0
    new_since_checkpoint = 0

    try:
        while finished_workers < worker_count:
            result_type, link, listing, error = results_queue.get()
            if result_type == "worker_done":
                finished_workers += 1
                continue

            completed += 1
            if listing is None:
                failed_by_url[link] = {"url": link, "error": error}
                save_json(FAILED_FILE, list(failed_by_url.values()))
                print(f"Esec pentru {link}: {error}")
                continue

            listing_id = listing.get("listing_id")
            if listing_id and listing_id in existing_ids:
                print(f"Anuntul {listing_id} exista deja; se omite.")
                if failed_by_url.pop(link, None) is not None:
                    save_json(FAILED_FILE, list(failed_by_url.values()))
                continue

            cars.append(listing)
            if listing_id:
                existing_ids.add(listing_id)
            if failed_by_url.pop(link, None) is not None:
                save_json(CARS_FILE, cars)
                save_json(FAILED_FILE, list(failed_by_url.values()))
            new_since_checkpoint += 1
            print(f"[{completed}/{len(links_to_scrape)}] Salvat: {link}")

            if new_since_checkpoint >= CHECKPOINT_EVERY:
                save_json(CARS_FILE, cars)
                save_json(FAILED_FILE, list(failed_by_url.values()))
                new_since_checkpoint = 0

        for worker in workers:
            worker.result()

        if completed != len(links_to_scrape):
            raise RuntimeError(
                f"Au fost procesate {completed} din "
                f"{len(links_to_scrape)} linkuri."
            )
    except BaseException:
        stop_event.set()
        executor.shutdown(wait=True, cancel_futures=True)
        save_json(CARS_FILE, cars)
        save_json(FAILED_FILE, list(failed_by_url.values()))
        raise
    else:
        executor.shutdown(wait=True)
        save_json(CARS_FILE, cars)
        save_json(FAILED_FILE, list(failed_by_url.values()))

    print(f"Au fost salvate {len(cars)} anunturi in {CARS_FILE.name}.")
    print(f"Linkuri esuate: {len(failed_by_url)} (vezi {FAILED_FILE.name}).")


if __name__ == "__main__":
    main()
