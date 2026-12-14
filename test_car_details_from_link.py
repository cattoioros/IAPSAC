import car_details_from_link as car
from playwright.sync_api import sync_playwright
from playwright.sync_api import Error as PlaywrightError
from playwright.sync_api import TimeoutError as PlaywrightTimeoutError
import json
import time

with sync_playwright() as p:
    browser = p.chromium.launch(headless=False)

    context = browser.new_context(storage_state="state.json")
    page = context.new_page()

    details = car.extract_car_details(page, "https://www.autovit.ro/autoturisme/anunt/peugeot-2008-ver-1-6-bluehdi-fap-s-s-active-ID7HQysG.html")
    print(json.dumps(details, indent=4))