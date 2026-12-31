"""Smoke test the standalone dashboard or the Compose server."""

import os
from pathlib import Path

from playwright.sync_api import expect, sync_playwright

with sync_playwright() as pw:
    browser = pw.chromium.launch()
    page = browser.new_page(viewport={"width": 1344, "height": 950})
    errors = []
    page.on("pageerror", lambda e: errors.append(str(e)))
    page.goto(
        os.getenv("REPORT_URL", Path("work/public/index.html").resolve().as_uri())
    )
    expect(page.locator(".bar")).to_have_count(30)
    if os.getenv("CAPTURE"):
        page.screenshot(path="docs/dashboard.png", full_page=True)
    page.locator(".bar").first.click()
    expect(page.locator(".bar")).to_have_count(1)
    with page.expect_download() as got:
        page.locator("#csv").click()
    csv = got.value.path().read_text().splitlines()
    assert 1 < len(csv) <= 5 and all(row.startswith("2026-11-01,") for row in csv[1:])
    page.locator("#from").fill("2026-11-10")
    page.locator("#to").fill("2026-11-01")
    page.locator("#to").blur()
    expect(page.locator("#empty")).to_contain_text("Sin datos")
    expect(page.locator("#csv")).to_be_disabled()
    page.locator("#reset").click()
    expect(page.locator(".bar")).to_have_count(30)
    page.set_viewport_size({"width": 390, "height": 844})
    for label in ["Resumen", "Calidad de datos", "Casos de muestra"]:
        page.get_by_role("button", name=label, exact=True).click()
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    expect(page.locator("#examples tbody tr")).to_have_count(50)
    assert not errors, errors
    browser.close()
    print("OK desktop, mobile, filters, empty state, quality, sample and CSV")
