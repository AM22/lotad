"""Offline browser coverage; skipped when a Chromium installation isn't available."""

import os
from pathlib import Path

import pytest
from playwright.sync_api import Error, sync_playwright

from lotad.benchmark.demo import make_demo
from lotad.benchmark.models import read_dataset
from lotad.benchmark.report import document, review


@pytest.fixture
def page():
    with sync_playwright() as playwright:
        try:
            browser = playwright.chromium.launch(
                executable_path=os.environ.get("LOTAD_TEST_CHROMIUM")
            )
        except Error as exc:
            if "Executable doesn't exist" in str(exc):
                pytest.skip("Chromium is not installed")
            raise
        page = browser.new_page(viewport={"width": 1440, "height": 1100})
        errors, network = [], []
        page.on("pageerror", lambda error: errors.append(str(error)))

        def block(route):
            network.append(route.request.url)
            route.abort()

        page.route("http**/*", block)
        yield page
        browser.close()
        assert not errors
        assert not network


def test_sorting_numbers_precision_missing_values_and_stable_ties(page):
    page.set_content(
        document(
            "Sorting fixture",
            """<table><thead><tr><th>Case</th><th>Cost</th><th>Count</th></tr></thead><tbody>
            <tr><td>task-2</td><td data-sort-value="0.000049">0.0000</td><td>2</td></tr>
            <tr><td>task-10</td><td data-sort-value="0.000041">0.0000</td><td>10</td></tr>
            <tr><td>task-3</td><td data-sort-value="null">—</td><td>2</td></tr>
            <tr><td>task-4</td><td data-sort-value="0.000049">0.0000</td><td>1</td></tr>
            </tbody></table>""",
        )
    )

    def order():
        return page.locator("tbody td:first-child").all_text_contents()

    cost = page.get_by_role("button", name="Cost: sort descending", exact=True)
    cost.click()
    assert order() == ["task-2", "task-4", "task-10", "task-3"]
    assert page.locator("th").nth(1).get_attribute("aria-sort") == "descending"
    page.get_by_role("button", name="Cost: sort ascending", exact=True).press("Enter")
    assert order() == ["task-10", "task-2", "task-4", "task-3"]
    page.get_by_role("button", name="Count: sort descending", exact=True).click()
    assert order() == ["task-10", "task-2", "task-3", "task-4"]
    assert page.locator("th").nth(1).get_attribute("aria-sort") == "none"
    page.get_by_role("button", name="Case: sort descending", exact=True).click()
    assert order() == ["task-10", "task-4", "task-3", "task-2"]
    page.get_by_role("button", name="Cost: sort descending", exact=True).click()
    assert order() == ["task-2", "task-4", "task-10", "task-3"]


def test_generated_reports_sort_all_tables_and_preserve_interactions(page, tmp_path, monkeypatch):
    monkeypatch.setattr("lotad.benchmark.report.figures", lambda *args: [])
    dataset = read_dataset(Path("benchmarks/ingestion/cases.json"))
    make_demo(dataset, tmp_path / "demo")
    root = tmp_path / "demo" / "report"
    review(dataset, root / "review.html")
    page.goto((root / "explorer.html").as_uri())
    assert page.locator("table").count() == 6
    assert (
        page.locator("#ranking").evaluate(
            "body => body.closest('table').tHead.rows[0].cells[2].getAttribute('aria-sort')"
        )
        == "ascending"
    )

    # Every header sorts both ways without losing cells, rows, or the Inspect controls.
    page.evaluate("document.querySelectorAll('details').forEach(d => d.open = true)")
    for table in page.locator("table").all():
        before = sorted(table.locator("tbody tr").all_text_contents())
        for header in table.locator("thead th").all():
            button = header.locator(".table-sort")
            button.evaluate("button => button.click()")
            assert header.get_attribute("aria-sort") == "descending"
            button.evaluate("button => button.click()")
            assert header.get_attribute("aria-sort") == "ascending"
            assert sorted(table.locator("tbody tr").all_text_contents()) == before

    case_table = page.locator("#case-browser table")
    case_table.get_by_role("button", name="Case / recording: sort descending").click()
    initial_order = page.locator("#case-list button").all_text_contents()
    page.locator("#search").fill("task-70")
    page.locator("#case-list button").click()
    assert page.locator("#case-id").inner_text() == "task-70"
    assert page.locator("#pool-warning").is_visible()
    assert page.locator("#matrix-head th").last.get_attribute("aria-sort") == "ascending"
    page.locator("#clear-filters").click()
    assert page.locator("#case-list button").all_text_contents() == initial_order

    # Ratios sort by fraction, not their displayed numerator or string form.
    case_table.get_by_role("button", name="Correct outcomes: sort descending").click()
    fractions = page.locator("#case-list tr td:nth-child(3)").evaluate_all(
        "cells => cells.map(c => JSON.parse(c.dataset.sortValue)).filter(v => v !== null)"
    )
    assert fractions == sorted(fractions, reverse=True)
    assert len(set(fractions)) > 1

    pair_table = page.locator("#pair-list").locator("..")
    pair_table.get_by_role("button", name="Case: sort descending", exact=True).click()
    paired_order = page.locator("#pair-list button").all_text_contents()
    page.locator("#left").select_option("DEMO B / legacy")
    assert page.locator("#pair-list button").all_text_contents() == paired_order
    assert (
        case_table.locator("th[aria-sort=descending]").text_content().startswith("Correct outcomes")
    )

    page.locator("#matrix-head .config-head").first.get_by_role(
        "button", name="Inspect output / requests", exact=True
    ).click()
    assert page.locator("#inspection").get_attribute("open") is not None
    assert "request" in page.locator("#requests").inner_text()
    with page.expect_download() as download:
        page.locator("#export-case").click()
    assert download.value.suggested_filename == "task-70-all-configurations.json"
    page.set_viewport_size({"width": 500, "height": 1000})
    assert page.evaluate("document.documentElement.scrollWidth <= window.innerWidth")

    # The static metrics and corpus-review pages use the same offline controls.
    for filename in ["index.html", "review.html"]:
        page.goto((root / filename).as_uri())
        page.evaluate("document.querySelectorAll('details').forEach(d => d.open = true)")
        rows = sorted(page.locator("tbody tr").all_text_contents())
        for header in page.locator("thead th").all():
            header.locator("button").click()
            assert header.get_attribute("aria-sort") == "descending"
            header.locator("button").click()
            assert header.get_attribute("aria-sort") == "ascending"
            assert sorted(page.locator("tbody tr").all_text_contents()) == rows
