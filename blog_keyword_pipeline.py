"""
Blog traffic arbitrage automation pipeline - stage 1.

Purpose:
    1. Create and maintain Google Sheets tabs used as the keyword database.
    2. Collect daily keywords from trend/news sources.
    3. Collect answered Naver Knowledge iN dream-interpretation questions.
    4. Batch-push prepared CSV/Excel keyword files for health and loan topics.

Google service-account setup:
    1. Open Google Cloud Console and create/select a project.
    2. Enable "Google Sheets API" and "Google Drive API".
    3. Go to IAM & Admin > Service Accounts > Create service account.
    4. Open the created service account > Keys > Add key > Create new key > JSON.
    5. Save the downloaded JSON file locally, for example:
       C:/Users/you/secrets/google-service-account.json
    6. Open your Google Sheet and share it with the service account email
       shown inside the JSON file, usually "...@...iam.gserviceaccount.com".
    7. Set GOOGLE_SERVICE_ACCOUNT_FILE to the JSON path, or pass
       --credentials when running this script.

Example:
    python blog_keyword_pipeline.py ^
        --spreadsheet-id 15bzAktttxB3aQNwzWnAvWhtIDiyL1NhIKlZpASUrnT8 ^
        --credentials C:/Users/you/secrets/google-service-account.json ^
        --import-dir ./imports
"""

from __future__ import annotations

import argparse
import csv
import logging
import os
import re
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Iterable
from urllib.parse import quote_plus

import feedparser
import gspread
import requests
from bs4 import BeautifulSoup
from gspread.exceptions import APIError, WorksheetNotFound

try:
    import pandas as pd
except ImportError:  # Excel support is optional; CSV still works.
    pd = None


SPREADSHEET_ID = "15bzAktttxB3aQNwzWnAvWhtIDiyL1NhIKlZpASUrnT8"
DEFAULT_CREDENTIALS = os.getenv("GOOGLE_SERVICE_ACCOUNT_FILE", "service_account.json")

HEADERS = ["메인 키워드", "카테고리", "데이터 출처", "수집 일시", "작업 상태"]
LEGACY_HEADERS = ["챗선택", "기본키워드", "롱테일키워드", "추출일자", "상태"]
STATUS_WAITING = "대기"

SHEETS = [
    "최신이슈",
    "정책지원",
    "대출관련",
    "신장정신",
    "웰빙",
    "꿈해몽",
    "오늘작성",
    "완료시트",
]

COLLECTOR_SHEETS = ["최신이슈", "정책지원", "대출관련", "신장정신", "웰빙", "꿈해몽"]

SHEET_ALIASES = {
    "최신이슈": ["1.최신이슈", "최신이슈"],
    "정책지원": ["2.정책지원", "정책지원"],
    "대출관련": ["3.대출", "대출관련"],
    "신장정신": ["4. 신장정신", "4.신장정신", "신장정신"],
    "웰빙": ["5.웰빙", "웰빙"],
    "꿈해몽": ["6.꿈해몽", "꿈해몽"],
    "오늘작성": ["오늘작성"],
    "완료시트": ["완료시트"],
}

LOCAL_IMPORT_SHEET_ALIASES = {
    "대출관련": ["대출관련", "대출", "loan", "loans"],
    "신장정신": ["신장정신", "신장", "정신", "kidney", "mental"],
    "웰빙": ["웰빙", "건강", "wellbeing", "wellness", "health"],
}

POLICY_HINTS = [
    "정책",
    "지원",
    "보조금",
    "신청",
    "복지",
    "정부",
    "청년",
    "소상공인",
    "대출",
    "금융",
    "지원금",
    "혜택",
]

POLICY_SEED_KEYWORDS = [
    "근로장려금",
    "자녀장려금",
    "육아휴직급여",
    "육아기 근로시간 단축",
    "부모급여",
    "아동수당",
    "기초연금",
    "청년도약계좌",
    "국민내일배움카드",
    "소상공인 정책자금",
    "긴급복지 생계지원",
    "에너지바우처",
    "농식품바우처",
    "청년월세 특별지원",
    "국가장학금",
    "실업급여",
    "고용유지지원금",
    "두루누리 사회보험료 지원",
    "임신 출산 진료비 지원",
    "첫만남이용권",
    "고효율가전 환급",
    "유가보조금",
    "고유가 피해 지원",
]

POLICY_EXCLUDE_HINTS = [
    "사기",
    "주의",
    "경보",
    "미끼",
    "빚",
    "피싱",
    "불법",
    "수사",
    "검거",
]

POLICY_PATTERNS = [
    r"[가-힣A-Za-z0-9·\-\s]{1,20}장려금",
    r"[가-힣A-Za-z0-9·\-\s]{1,20}지원금",
    r"[가-힣A-Za-z0-9·\-\s]{1,20}보조금",
    r"[가-힣A-Za-z0-9·\-\s]{1,20}급여",
    r"[가-힣A-Za-z0-9·\-\s]{1,20}수당",
    r"[가-힣A-Za-z0-9·\-\s]{1,20}바우처",
    r"[가-힣A-Za-z0-9·\-\s]{1,20}정책자금",
    r"[가-힣A-Za-z0-9·\-\s]{1,20}특별지원",
    r"[가-힣A-Za-z0-9·\-\s]{1,20}휴직급여",
    r"[가-힣A-Za-z0-9·\-\s]{1,20}근로시간 단축",
]

NEUROPSYCHIATRY_NEWS_QUERIES = [
    "신경정신 건강",
    "정신건강 우울증 불안",
    "ADHD 치료",
    "수면장애 정신건강",
    "치매 정신건강",
    "공황장애 치료",
]

NEUROPSYCHIATRY_HINTS = [
    "신경",
    "정신",
    "정신건강",
    "우울",
    "불안",
    "ADHD",
    "수면",
    "공황",
    "치매",
    "스트레스",
    "상담",
    "치료",
]


@dataclass(frozen=True)
class KeywordRow:
    title: str
    category: str
    source_url: str
    collected_at: str
    status: str = STATUS_WAITING

    def as_list(self) -> list[str]:
        return [self.title, self.category, self.source_url, self.collected_at, self.status]


def now_text() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M")


def normalize_keyword(value: str) -> str:
    cleaned = re.sub(r"\s+", " ", value or "").strip()
    cleaned = re.sub(r"^[\[\(<{【].*?[\]\)>}】]\s*", "", cleaned)
    return cleaned[:120]


def keyword_key(value: str) -> str:
    return re.sub(r"\s+", "", normalize_keyword(value)).casefold()


def request_html(url: str, timeout: int = 12) -> str:
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/125.0 Safari/537.36"
        ),
        "Accept-Language": "ko-KR,ko;q=0.9,en-US;q=0.6,en;q=0.5",
    }
    response = requests.get(url, headers=headers, timeout=timeout)
    response.raise_for_status()
    return response.text


def authorize_sheet(credentials_path: str, spreadsheet_id: str):
    client = gspread.service_account(filename=credentials_path)
    return client.open_by_key(spreadsheet_id)


def ensure_database(spreadsheet) -> dict[str, object]:
    worksheets = {}
    existing_by_title = {ws.title: ws for ws in spreadsheet.worksheets()}

    for title in SHEETS:
        worksheet = None
        for alias in SHEET_ALIASES.get(title, [title]):
            if alias in existing_by_title:
                worksheet = existing_by_title[alias]
                break

        if worksheet is None:
            worksheet = spreadsheet.add_worksheet(title=title, rows=1000, cols=len(HEADERS))
            existing_by_title[title] = worksheet

        worksheets[title] = worksheet
        first_row = worksheet.row_values(1)
        if not first_row:
            worksheet.update("A1:E1", [HEADERS])
            try:
                worksheet.freeze(rows=1)
            except APIError:
                logging.debug("Could not freeze header row for sheet: %s", title)

    logging.info(
        "Sheet database ready: %s",
        ", ".join(f"{key}->{worksheet.title}" for key, worksheet in worksheets.items()),
    )
    return worksheets


def worksheet_layout(worksheet) -> str:
    headers = worksheet.row_values(1)
    if "기본키워드" in headers and "추출일자" in headers:
        return "legacy"
    return "standard"


def keyword_column_index(worksheet) -> int:
    headers = worksheet.row_values(1)
    for header in ("메인 키워드", "기본키워드"):
        if header in headers:
            return headers.index(header) + 1
    return 1


def existing_keywords(worksheet) -> set[str]:
    values = worksheet.col_values(keyword_column_index(worksheet))
    return {keyword_key(value) for value in values[1:] if normalize_keyword(value)}


def row_for_worksheet(worksheet, row: KeywordRow) -> list[str]:
    if worksheet_layout(worksheet) == "legacy":
        return ["", row.title, row.source_url, row.collected_at, row.status]
    return row.as_list()


def append_unique_rows(worksheet, rows: Iterable[KeywordRow]) -> int:
    seen = existing_keywords(worksheet)
    payload = []

    for row in rows:
        key = keyword_key(row.title)
        if not key or key in seen:
            continue
        seen.add(key)
        payload.append(row_for_worksheet(worksheet, row))

    if not payload:
        return 0

    worksheet.append_rows(payload, value_input_option="USER_ENTERED")
    return len(payload)


def parse_feed_titles(feed_urls: list[str], category: str, limit: int) -> list[KeywordRow]:
    rows: list[KeywordRow] = []
    collected_at = now_text()

    for url in feed_urls:
        feed = feedparser.parse(url)
        for entry in feed.entries:
            title = normalize_keyword(getattr(entry, "title", ""))
            if not title:
                continue
            source = getattr(entry, "link", url)
            rows.append(KeywordRow(title, category, source, collected_at))
            if len(rows) >= limit:
                return rows

    return rows


def collect_latest_issues(limit: int = 10) -> list[KeywordRow]:
    """Collect broad hot keywords.

    Google has changed Trends endpoints over time, so this module tries the
    current Trending RSS endpoint first and keeps the older daily RSS endpoint
    as a fallback.
    """
    feeds = [
        "https://trends.google.com/trending/rss?geo=KR",
        "https://trends.google.com/trends/trendingsearches/daily/rss?geo=KR",
    ]
    return parse_feed_titles(feeds, "최신이슈", limit)


def collect_policy_support(limit: int = 5) -> list[KeywordRow]:
    """Collect government policy/support program names, not raw news titles."""
    seeds = [
        KeywordRow(
            title=keyword,
            category="정책지원",
            source_url=(
                "https://www.gov.kr/portal/service/search"
                f"?srhQuery={quote_plus(keyword)}"
            ),
            collected_at=now_text(),
        )
        for keyword in POLICY_SEED_KEYWORDS
    ]

    queries = [
        "site:gov.kr 지원금 신청",
        "site:gov.kr 장려금 신청",
        "site:korea.kr 정부 지원금",
        "site:moel.go.kr 육아휴직급여 지원",
        "site:mohw.go.kr 복지 지원금",
    ]
    discovered: list[KeywordRow] = []
    collected_at = now_text()

    for query in queries:
        url = (
            "https://news.google.com/rss/search?"
            f"q={quote_plus(query + ' when:1d')}&hl=ko&gl=KR&ceid=KR:ko"
        )
        for row in parse_feed_titles([url], "정책지원", 20):
            for keyword in extract_policy_keywords(row.title):
                discovered.append(KeywordRow(keyword, "정책지원", row.source_url, collected_at))

    return dedupe_keyword_rows(seeds + discovered)[:limit]


def extract_policy_keywords(text: str) -> list[str]:
    if any(hint in text for hint in POLICY_EXCLUDE_HINTS):
        return []

    found: list[str] = []
    for seed in POLICY_SEED_KEYWORDS:
        if seed in text:
            found.append(seed)

    cleaned_text = re.sub(r"[-|–].*$", "", text)
    cleaned_text = re.sub(r"[\"'“”‘’…]", " ", cleaned_text)
    for pattern in POLICY_PATTERNS:
        for match in re.findall(pattern, cleaned_text):
            keyword = normalize_policy_keyword(match)
            if keyword:
                found.append(keyword)

    return found


def normalize_policy_keyword(value: str) -> str:
    value = normalize_keyword(value)
    value = re.sub(r"^(정부|올해|내년|오늘|이번|새로운|확대된|최대|월 최대)\s+", "", value)
    value = re.sub(r"\s+(신청|대상|확대|지급|시행|안내|모집|접수|가능)$", "", value)
    value = value.strip(" ,./")
    if len(value) < 3:
        return ""
    if any(hint in value for hint in POLICY_EXCLUDE_HINTS):
        return ""
    return value[:40]


def dedupe_keyword_rows(rows: Iterable[KeywordRow]) -> list[KeywordRow]:
    seen = set()
    unique = []
    for row in rows:
        key = keyword_key(row.title)
        if not key or key in seen:
            continue
        seen.add(key)
        unique.append(row)
    return unique


def collect_neuropsychiatry_news(limit: int = 5) -> list[KeywordRow]:
    """Collect recent neuropsychiatry and mental-health news keywords."""
    rows: list[KeywordRow] = []
    collected_at = now_text()

    for query in NEUROPSYCHIATRY_NEWS_QUERIES:
        url = (
            "https://news.google.com/rss/search?"
            f"q={quote_plus(query + ' when:1d')}&hl=ko&gl=KR&ceid=KR:ko"
        )
        for row in parse_feed_titles([url], "신장정신", 10):
            title = normalize_news_keyword(row.title)
            if not title:
                continue
            if not any(hint.casefold() in title.casefold() for hint in NEUROPSYCHIATRY_HINTS):
                continue
            rows.append(KeywordRow(title, "신장정신", row.source_url, collected_at))

    return dedupe_keyword_rows(rows)[:limit]


def normalize_news_keyword(value: str) -> str:
    value = normalize_keyword(value)
    value = re.sub(r"\s+-\s+[^-]+$", "", value)
    value = re.sub(r"^[\"'“”‘’]+|[\"'“”‘’]+$", "", value)
    value = value.strip()
    return value[:80]


def parse_naver_kin_date(text: str) -> datetime | None:
    text = (text or "").strip()
    now = datetime.now()

    if "분 전" in text:
        minutes = int(re.search(r"(\d+)", text).group(1))
        return now - timedelta(minutes=minutes)
    if "시간 전" in text:
        hours = int(re.search(r"(\d+)", text).group(1))
        return now - timedelta(hours=hours)
    if "어제" in text:
        return now - timedelta(days=1)

    match = re.search(r"(\d{4})\.(\d{1,2})\.(\d{1,2})\.?", text)
    if match:
        year, month, day = map(int, match.groups())
        return datetime(year, month, day)

    return None


def collect_dream_keywords(limit: int = 20, within_hours: int = 12) -> list[KeywordRow]:
    """Collect answered Naver Knowledge iN dream questions.

    Important: mode=1 is intentionally included in every URL. On Naver
    Knowledge iN search pages this narrows results to answered/completed posts,
    preventing unanswered questions from entering the keyword DB.
    """
    rows: list[KeywordRow] = []
    collected_at = now_text()
    cutoff = datetime.now() - timedelta(hours=within_hours)
    query = quote_plus("꿈해몽")

    for page in range(1, 4):
        url = (
            "https://kin.naver.com/search/list.naver"
            f"?query={query}&section=kin&sort=date&mode=1&page={page}"
        )
        html = request_html(url)
        soup = BeautifulSoup(html, "html.parser")

        for item in soup.select("ul.basic1 > li, li._searchListItem"):
            anchor = item.select_one("dt a, a._nclicks\\:kin\\.txt, a")
            if not anchor:
                continue

            title = normalize_keyword(anchor.get_text(" ", strip=True))
            link = anchor.get("href") or url
            date_text = item.get_text(" ", strip=True)
            posted_at = parse_naver_kin_date(date_text)

            if posted_at and posted_at < cutoff:
                continue

            if title:
                rows.append(KeywordRow(title, "꿈해몽", link, collected_at))
            if len(rows) >= limit:
                return rows

    return rows


def detect_target_sheet(path: Path) -> str | None:
    lower_name = path.stem.casefold()
    for sheet_name, aliases in LOCAL_IMPORT_SHEET_ALIASES.items():
        if any(alias.casefold() in lower_name for alias in aliases):
            return sheet_name
    return None


def iter_csv_rows(path: Path) -> Iterable[dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)
        for row in reader:
            yield {str(k).strip(): str(v).strip() for k, v in row.items() if k}


def iter_excel_rows(path: Path) -> Iterable[dict[str, str]]:
    if pd is None:
        raise RuntimeError("Excel import requires pandas and openpyxl. Install requirements.txt.")

    frame = pd.read_excel(path)
    frame = frame.fillna("")
    for row in frame.to_dict(orient="records"):
        yield {str(k).strip(): str(v).strip() for k, v in row.items()}


def row_to_keyword(row: dict[str, str], category: str, source: str) -> KeywordRow | None:
    title = (
        row.get("메인 키워드")
        or row.get("Title")
        or row.get("title")
        or row.get("keyword")
        or row.get("키워드")
        or row.get("질문")
        or ""
    )
    title = normalize_keyword(title)
    if not title:
        return None

    row_category = row.get("카테고리") or row.get("category") or category
    source_url = row.get("데이터 출처") or row.get("Source URL") or row.get("url") or source
    collected_at = row.get("수집 일시") or now_text()
    status = row.get("작업 상태") or STATUS_WAITING
    return KeywordRow(title, row_category, source_url, collected_at, status)


def read_local_keyword_file(path: Path, category: str) -> list[KeywordRow]:
    if path.suffix.lower() == ".csv":
        raw_rows = iter_csv_rows(path)
    elif path.suffix.lower() in {".xlsx", ".xls"}:
        raw_rows = iter_excel_rows(path)
    else:
        return []

    rows = []
    for row in raw_rows:
        keyword_row = row_to_keyword(row, category, str(path))
        if keyword_row:
            rows.append(keyword_row)
    return rows


def collect_local_imports(import_dir: Path) -> dict[str, list[KeywordRow]]:
    result = {sheet: [] for sheet in LOCAL_IMPORT_SHEET_ALIASES}
    if not import_dir.exists():
        logging.warning("Import directory does not exist: %s", import_dir)
        return result

    for path in import_dir.iterdir():
        if not path.is_file() or path.suffix.lower() not in {".csv", ".xlsx", ".xls"}:
            continue

        target_sheet = detect_target_sheet(path)
        if not target_sheet:
            logging.info("Skipping local file with unknown target sheet: %s", path.name)
            continue

        result[target_sheet].extend(read_local_keyword_file(path, target_sheet))

    return result


def run_module(name: str, callback, *args, **kwargs):
    try:
        return callback(*args, **kwargs)
    except Exception as exc:
        logging.exception("[%s] failed, continuing with next module: %s", name, exc)
        return [] if name != "로컬파일" else {}


def run_pipeline(spreadsheet_id: str, credentials_path: str, import_dir: Path | None) -> None:
    spreadsheet = authorize_sheet(credentials_path, spreadsheet_id)
    worksheets = ensure_database(spreadsheet)

    jobs = [
        ("최신이슈", worksheets["최신이슈"], lambda: collect_latest_issues(limit=10)),
        ("정책지원", worksheets["정책지원"], lambda: collect_policy_support(limit=5)),
        ("신장정신", worksheets["신장정신"], lambda: collect_neuropsychiatry_news(limit=5)),
        ("꿈해몽", worksheets["꿈해몽"], lambda: collect_dream_keywords(limit=20, within_hours=12)),
    ]

    for name, worksheet, collector in jobs:
        rows = run_module(name, collector)
        inserted = append_unique_rows(worksheet, rows)
        logging.info("[%s] collected=%s inserted=%s", name, len(rows), inserted)

    if import_dir:
        local_rows = run_module("로컬파일", collect_local_imports, import_dir)
        for sheet_name, rows in local_rows.items():
            inserted = append_unique_rows(worksheets[sheet_name], rows)
            logging.info("[%s] local_rows=%s inserted=%s", sheet_name, len(rows), inserted)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Google Sheets keyword DB builder and collector")
    parser.add_argument("--spreadsheet-id", default=SPREADSHEET_ID, help="Google Sheet ID")
    parser.add_argument("--credentials", default=DEFAULT_CREDENTIALS, help="Service-account JSON path")
    parser.add_argument(
        "--import-dir",
        default="imports",
        help="Directory containing loan/health CSV or Excel files. Use empty string to skip.",
    )
    parser.add_argument("--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"])
    return parser


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()

    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s %(levelname)s %(message)s",
    )

    import_dir = Path(args.import_dir) if args.import_dir else None
    run_pipeline(args.spreadsheet_id, args.credentials, import_dir)


if __name__ == "__main__":
    main()
