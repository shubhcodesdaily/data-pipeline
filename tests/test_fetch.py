from datetime import date

from sources.nhs_fetch import (fy_slug, looks_like_csv, newer_months,
                               next_month, parse_csv_links)

BASE = ("https://www.england.nhs.uk/statistics/statistical-work-areas/"
        "ae-waiting-times-and-activity/ae-attendances-and-emergency-admissions-2026-27/")
U = "https://www.england.nhs.uk/statistics/wp-content/uploads/sites/2/"

# Real link names copied from NHS England's 2026-27 page (plus noise the parser must ignore).
HTML = "".join(f'<a href="{u}">x</a>' for u in [
    U + "2026/12/November-2026-CSV-Y76asW.csv",
    U + "2026/12/November-26-AE-by-provider-Lx3n7.xls",
    U + "2026/12/ECDS_Activity_Provisional_Nov_2026_133329_BOTJJI.xlsx",
    U + "2026/11/October-2026-CSV-WD35qg.csv",
    U + "2026/11/August-2026-Revised-12.11.26-CSV-28KB-Pq49Sq.csv",
    U + "2026/11/Quarter-2-2026-27-Revised-12.11.26-XLS-421KB-AE-by-provider-1zCMg.xls",
    U + "2026/08/June-2026-NEL-YTD-Growth-rates.xls",
    U + "2026/12/Statistical-commentary-November-2026-SQ21fr.pdf",
])


def test_parse_finds_only_monthly_csvs():
    links = parse_csv_links(HTML, BASE)
    assert sorted(links) == [date(2026, 8, 1), date(2026, 10, 1), date(2026, 11, 1)]
    assert links[date(2026, 11, 1)].endswith("November-2026-CSV-Y76asW.csv")
    assert "Revised" in links[date(2026, 8, 1)]


def test_relative_links_and_entities():
    html = '<a href="/x/May-2026-CSV-abc.csv">a</a><a href="/x/June-2026-CSV-a&amp;b.csv">b</a>'
    links = parse_csv_links(html, BASE)
    assert links[date(2026, 5, 1)] == "https://www.england.nhs.uk/x/May-2026-CSV-abc.csv"
    assert date(2026, 6, 1) in links


def test_newer_months():
    links = parse_csv_links(HTML, BASE)
    assert newer_months(links, date(2026, 10, 1)) == [date(2026, 11, 1)]
    assert newer_months(links, date(2026, 11, 1)) == []
    assert newer_months(links, None) == sorted(links)


def test_fy_slug_and_next_month():
    assert fy_slug(date(2026, 11, 1)) == "2026-27"
    assert fy_slug(date(2027, 3, 1)) == "2026-27"
    assert fy_slug(date(2027, 4, 1)) == "2027-28"
    assert next_month(date(2026, 12, 1)) == date(2027, 1, 1)


def test_looks_like_csv():
    good = b"Period,Org Code,Org name\n" + b"MSitAE-NOVEMBER-2026,R1,Trust\n" * 60
    assert looks_like_csv(good)
    assert not looks_like_csv(b"<html><body>Access denied</body></html>" * 50)
    assert not looks_like_csv(b"Period,x")