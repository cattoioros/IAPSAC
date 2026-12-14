from playwright.sync_api import sync_playwright
from playwright.sync_api import Error as PlaywrightError
from playwright.sync_api import TimeoutError as PlaywrightTimeoutError
import car_details_from_link as car
import json
import time
import random
from pathlib import Path


ROOT = Path(__file__).resolve().parent
LINKS_FILE = ROOT / "links.json"
CARS_FILE = ROOT / "cars.json"
FAILED_FILE = ROOT / "failed_links.json"
MAX_RETRIES = 3
CHECKPOINT_EVERY = 5


def save_json(path, value):
    """Write a JSON checkpoint without leaving a partially written dataset."""
    temporary_path = path.with_suffix(path.suffix + ".tmp")
    temporary_path.write_text(
        json.dumps(value, indent=4, ensure_ascii=False),
        encoding="utf-8",
    )
    temporary_path.replace(path)

with sync_playwright() as p:
    browser = p.chromium.launch(headless=False)

    context = browser.new_context(storage_state="state.json")
    page = context.new_page()


    with LINKS_FILE.open(encoding="utf-8") as f:
        links = json.load(f)

    try:
        with CARS_FILE.open(encoding="utf-8") as f:
            cars = json.load(f)
    except FileNotFoundError:
        cars = []

    if not isinstance(cars, list):
        raise ValueError("cars.json trebuie să conțină o listă de anunțuri.")

    existing_ids = {
        listing.get("listing_id")
        for listing in cars
        if isinstance(listing, dict) and listing.get("listing_id")
    }

    unique_links = list(dict.fromkeys(links))
    candidate_ids = set()
    for link in unique_links:
        listing_id = car.extract_listing_id(link)
        if not listing_id or listing_id not in existing_ids:
            candidate_ids.add(listing_id or link)

    total_to_process = len(candidate_ids)
    saved_count = 0
    failed_links = []
    processed_since_checkpoint = 0

    for link in unique_links:
        listing_id = car.extract_listing_id(link)

        if listing_id is not None and listing_id in existing_ids:
            print(f"Anunțul {listing_id} există deja; se omite.")
            continue

        listing = None
        for attempt in range(1, MAX_RETRIES + 1):
            time.sleep(random.uniform(0.5, 1))
            try:
                listing = car.extract_car_details(page, link)
                if not listing.get("make") or not listing.get("model"):
                    raise ValueError("pagina nu conține marca și modelul")
                break
            except car.ListingUnavailableError as error:
                print(f"Anunț indisponibil pentru {link}: {error}")
                failed_links.append({"url": link, "error": str(error)})
                break
            except (PlaywrightError, PlaywrightTimeoutError, ValueError) as error:
                if attempt == MAX_RETRIES:
                    print(
                        f"Eșec după {MAX_RETRIES} încercări pentru {link}: "
                        f"{error}"
                    )
                    failed_links.append({"url": link, "error": str(error)})

        if listing is None:
            continue

        cars.append(listing)
        if listing.get("listing_id"):
            existing_ids.add(listing["listing_id"])
        saved_count += 1
        print(
            f"saved [{saved_count}/{total_to_process}] {link}",
            flush=True,
        )
        processed_since_checkpoint += 1

        if processed_since_checkpoint >= CHECKPOINT_EVERY:
            save_json(CARS_FILE, cars)
            save_json(FAILED_FILE, failed_links)
            processed_since_checkpoint = 0

    save_json(CARS_FILE, cars)
    save_json(FAILED_FILE, failed_links)

    print(f"Au fost salvate {len(cars)} anunțuri în {CARS_FILE.name}.")
    print(f"Linkuri eșuate: {len(failed_links)} (vezi {FAILED_FILE.name}).")

    browser.close()