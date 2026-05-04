import argparse
import asyncio
import csv
import random
import re
import sqlite3
import importlib
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Optional
from urllib.parse import urljoin

import httpx


def _get_beautifulsoup():
	try:
		return importlib.import_module("bs4").BeautifulSoup
	except ModuleNotFoundError as exc:
		raise RuntimeError("BeautifulSoup is required. Install with: pip install beautifulsoup4 lxml") from exc


USER_AGENTS = [
	"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
	"Mozilla/5.0 (Macintosh; Intel Mac OS X 14_4) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
	"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0.0.0 Safari/537.36",
	"Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:125.0) Gecko/20100101 Firefox/125.0",
	"Mozilla/5.0 (Macintosh; Intel Mac OS X 14.4; rv:125.0) Gecko/20100101 Firefox/125.0",
]


@dataclass
class ScraperConfig:
	target_name: str
	base_url_template: str
	start_page: int = 1
	max_pages: int = 200
	concurrency: int = 4
	timeout_seconds: float = 25.0
	min_delay_seconds: float = 0.35
	max_delay_seconds: float = 1.2
	max_retries: int = 4
	use_playwright_fallback: bool = False
	db_path: str = "data/products.db"
	reports_dir: str = "reports"
	products_container_selector: str = ".product-card"
	name_selector: str = ".product-name"
	price_selector: str = ".price"
	sku_selector: str = "[data-sku]"
	link_selector: str = "a[href]"
	next_page_selector: str = ".pagination .next:not(.disabled)"


@dataclass
class Product:
	sku: str
	name: str
	price: float
	url: str
	page: int


@dataclass
class PriceChange:
	sku: str
	name: str
	old_price: float
	new_price: float
	pct_change: float


class RateLimiter:
	def __init__(self, min_delay: float, max_delay: float) -> None:
		self.min_delay = min_delay
		self.max_delay = max_delay
		self._lock = asyncio.Lock()

	async def wait(self) -> None:
		async with self._lock:
			delay = random.uniform(self.min_delay, self.max_delay)
			await asyncio.sleep(delay)


def log(message: str) -> None:
	ts = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S")
	print(f"[{ts}] {message}")


def normalize_price(price_text: str) -> Optional[float]:
	if not price_text:
		return None
	# Extract the first decimal-like number to handle currency symbols and encoding noise.
	match = re.search(r"(\d{1,3}(?:,\d{3})*(?:\.\d{1,2})?|\d+(?:\.\d{1,2})?)", price_text)
	if not match:
		return None
	return float(match.group(1).replace(",", ""))


def safe_text(node) -> str:
	if not node:
		return ""
	return " ".join(node.get_text(" ", strip=True).split())


def build_sku(sku_text: str, href: str, name: str) -> str:
	if sku_text:
		return sku_text

	if href:
		segments = [segment for segment in href.rstrip("/").split("/") if segment]
		candidate = segments[-1] if segments else ""
		if candidate.lower() in {"index", "index.html", "index.htm"} and len(segments) >= 2:
			candidate = segments[-2]
		candidate = re.sub(r"\.html?$", "", candidate, flags=re.IGNORECASE)
		candidate = re.sub(r"[^a-zA-Z0-9_-]", "-", candidate).strip("-")
		if candidate:
			return candidate

	fallback = re.sub(r"\W+", "-", name.strip().lower()).strip("-")
	return fallback[:80]


def extract_products(html: str, config: ScraperConfig, page_num: int, source_url: str) -> list[Product]:
	BeautifulSoup = _get_beautifulsoup()
	soup = BeautifulSoup(html, "lxml")
	items = soup.select(config.products_container_selector)
	products: list[Product] = []

	for item in items:
		name_node = item.select_one(config.name_selector)
		price_node = item.select_one(config.price_selector)
		sku_node = item.select_one(config.sku_selector) if config.sku_selector else None
		link_node = item.select_one(config.link_selector)

		name = safe_text(name_node)
		price = normalize_price(safe_text(price_node))
		href = link_node.get("href", "").strip() if link_node else ""
		sku_raw = sku_node.get("data-sku", "").strip() if sku_node else ""
		sku = build_sku(sku_raw, href, name)

		if not sku or not name or price is None:
			continue

		url = href if href.startswith("http") else urljoin(source_url, href)
		products.append(Product(sku=sku, name=name, price=price, url=url, page=page_num))

	return products


def has_next_page(html: str, config: ScraperConfig) -> bool:
	BeautifulSoup = _get_beautifulsoup()
	soup = BeautifulSoup(html, "lxml")
	return soup.select_one(config.next_page_selector) is not None


async def fetch_with_httpx(
	client: httpx.AsyncClient,
	url: str,
	config: ScraperConfig,
	rate_limiter: RateLimiter,
) -> str:
	last_error: Optional[Exception] = None

	for attempt in range(1, config.max_retries + 1):
		await rate_limiter.wait()
		headers = {
			"User-Agent": random.choice(USER_AGENTS),
			"Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
			"Accept-Language": "en-US,en;q=0.9",
			"Cache-Control": "no-cache",
			"Pragma": "no-cache",
			"Referer": url,
			"DNT": "1",
			"Connection": "keep-alive",
		}

		try:
			response = await client.get(url, headers=headers)
			status = response.status_code

			if status == 404:
				return ""

			if status in (403, 429, 503):
				wait_time = min(10.0, 0.8 * (2 ** attempt) + random.random())
				log(f"Retry {attempt}/{config.max_retries} after status {status} for {url}")
				await asyncio.sleep(wait_time)
				continue

			response.raise_for_status()
			return response.text

		except (httpx.HTTPError, httpx.TimeoutException) as exc:
			last_error = exc
			wait_time = min(10.0, 0.8 * (2 ** attempt) + random.random())
			log(f"Retry {attempt}/{config.max_retries} after error for {url}: {exc}")
			await asyncio.sleep(wait_time)

	raise RuntimeError(f"Failed to fetch {url} after retries: {last_error}")


async def fetch_with_playwright(url: str, config: ScraperConfig) -> str:
	try:
		async_playwright = importlib.import_module("playwright.async_api").async_playwright
	except ImportError as exc:
		raise RuntimeError(
			"Playwright fallback requested but not installed. Install with: pip install playwright"
		) from exc

	async with async_playwright() as p:
		browser = await p.chromium.launch(headless=True)
		context = await browser.new_context(user_agent=random.choice(USER_AGENTS))
		page = await context.new_page()
		await page.goto(url, wait_until="networkidle", timeout=int(config.timeout_seconds * 1000))
		html = await page.content()
		await context.close()
		await browser.close()
		return html


class ProductRepository:
	def __init__(self, db_path: str) -> None:
		self.db_path = Path(db_path)
		self.db_path.parent.mkdir(parents=True, exist_ok=True)
		self._init_schema()

	def _connect(self) -> sqlite3.Connection:
		return sqlite3.connect(self.db_path)

	def _init_schema(self) -> None:
		with self._connect() as conn:
			conn.execute(
				"""
				CREATE TABLE IF NOT EXISTS product_snapshots (
					id INTEGER PRIMARY KEY AUTOINCREMENT,
					run_date TEXT NOT NULL,
					scraped_at TEXT NOT NULL,
					sku TEXT NOT NULL,
					name TEXT NOT NULL,
					price REAL NOT NULL,
					url TEXT NOT NULL,
					UNIQUE(run_date, sku)
				)
				"""
			)
			conn.execute(
				"CREATE INDEX IF NOT EXISTS idx_snapshots_run_date ON product_snapshots(run_date)"
			)
			conn.execute("CREATE INDEX IF NOT EXISTS idx_snapshots_sku ON product_snapshots(sku)")
			conn.commit()

	def upsert_products(self, run_date: str, products: list[Product]) -> int:
		if not products:
			return 0

		scraped_at = datetime.now(UTC).isoformat()
		rows = [(run_date, scraped_at, p.sku, p.name, p.price, p.url) for p in products]

		with self._connect() as conn:
			conn.executemany(
				"""
				INSERT INTO product_snapshots(run_date, scraped_at, sku, name, price, url)
				VALUES (?, ?, ?, ?, ?, ?)
				ON CONFLICT(run_date, sku)
				DO UPDATE SET
					scraped_at = excluded.scraped_at,
					name = excluded.name,
					price = excluded.price,
					url = excluded.url
				""",
				rows,
			)
			conn.commit()
		return len(rows)

	def get_previous_run_date(self, run_date: str) -> Optional[str]:
		with self._connect() as conn:
			cursor = conn.execute(
				"""
				SELECT MAX(run_date)
				FROM product_snapshots
				WHERE run_date < ?
				""",
				(run_date,),
			)
			row = cursor.fetchone()
			return row[0] if row and row[0] else None

	def detect_price_changes(self, run_date: str, previous_date: str) -> list[PriceChange]:
		with self._connect() as conn:
			cursor = conn.execute(
				"""
				SELECT c.sku, c.name, p.price AS old_price, c.price AS new_price
				FROM product_snapshots c
				JOIN product_snapshots p ON p.sku = c.sku
				WHERE c.run_date = ?
				  AND p.run_date = ?
				  AND c.price != p.price
				ORDER BY ABS((c.price - p.price) / p.price) DESC
				""",
				(run_date, previous_date),
			)
			changes: list[PriceChange] = []
			for sku, name, old_price, new_price in cursor.fetchall():
				if old_price == 0:
					continue
				pct = ((new_price - old_price) / old_price) * 100.0
				changes.append(
					PriceChange(
						sku=sku,
						name=name,
						old_price=float(old_price),
						new_price=float(new_price),
						pct_change=pct,
					)
				)
			return changes


class EcommerceScraper:
	def __init__(self, config: ScraperConfig) -> None:
		self.config = config
		self.rate_limiter = RateLimiter(config.min_delay_seconds, config.max_delay_seconds)

	async def scrape(self) -> list[Product]:
		timeout = httpx.Timeout(self.config.timeout_seconds)
		limits = httpx.Limits(max_connections=self.config.concurrency * 2)
		products_by_sku: dict[str, Product] = {}

		async with httpx.AsyncClient(timeout=timeout, follow_redirects=True, limits=limits) as client:
			total_pages = await self._discover_total_pages(client)

			page = self.config.start_page
			while page <= total_pages:
				batch = list(range(page, min(page + self.config.concurrency, total_pages + 1)))
				tasks = [self._fetch_and_extract_page(client, page_num) for page_num in batch]
				results = await asyncio.gather(*tasks)

				for page_num, page_products in sorted(results, key=lambda item: item[0]):
					for item in page_products:
						products_by_sku[item.sku] = item
					log(
						f"Page {page_num}/{total_pages} - "
						f"{len(page_products)} products extracted"
					)

				page += self.config.concurrency

		return list(products_by_sku.values())

	async def _fetch_and_extract_page(
		self, client: httpx.AsyncClient, page_num: int
	) -> tuple[int, list[Product]]:
		url = self.config.base_url_template.format(page=page_num)
		html = await self._fetch_page(client, url)
		return page_num, extract_products(html, self.config, page_num, url)

	async def _discover_total_pages(self, client: httpx.AsyncClient) -> int:
		max_pages = self.config.max_pages
		low = self.config.start_page
		high = max_pages

		while low < high:
			mid = (low + high + 1) // 2
			page_url = self.config.base_url_template.format(page=mid)
			html = await self._fetch_page(client, page_url, silent=True)
			if extract_products(html, self.config, mid, page_url):
				low = mid
			else:
				high = mid - 1

		return max(low, self.config.start_page)

	async def _fetch_page(self, client: httpx.AsyncClient, url: str, silent: bool = False) -> str:
		try:
			return await fetch_with_httpx(client, url, self.config, self.rate_limiter)
		except RuntimeError:
			if self.config.use_playwright_fallback:
				if not silent:
					log(f"Using Playwright fallback for {url}")
				return await fetch_with_playwright(url, self.config)
			raise


def write_csv_report(
	changes: list[PriceChange],
	run_date: str,
	reports_dir: str,
	products: Optional[list[Product]] = None,
) -> Path:
	reports_path = Path(reports_dir)
	reports_path.mkdir(parents=True, exist_ok=True)
	csv_path = reports_path / f"{run_date}.csv"

	with csv_path.open("w", newline="", encoding="utf-8") as f:
		writer = csv.writer(f)
		writer.writerow(["sku", "product", "old_price", "new_price", "change_percent"])
		if changes:
			for row in changes:
				writer.writerow(
					[
						row.sku,
						row.name,
						f"{row.old_price:.2f}",
						f"{row.new_price:.2f}",
						f"{row.pct_change:+.1f}%",
					]
				)
		elif products:
			for product in sorted(products, key=lambda p: p.sku):
				writer.writerow(
					[
						product.sku,
						product.name,
						f"{product.price:.2f}",
						f"{product.price:.2f}",
						"+0.0%",
					]
				)

	return csv_path


def print_price_change_report(changes: list[PriceChange]) -> None:
	print("\n=== Price Change Report ===")
	if not changes:
		print("No price changes detected.")
		return

	headers = ["Product", "Old Price", "New Price", "Change"]
	rows = [
		[
			c.name[:31] + ("..." if len(c.name) > 31 else ""),
			f"${c.old_price:,.2f}",
			f"${c.new_price:,.2f}",
			f"{c.pct_change:+.1f}%",
		]
		for c in changes
	]

	widths = [len(h) for h in headers]
	for row in rows:
		for i, value in enumerate(row):
			widths[i] = max(widths[i], len(value))

	def border() -> str:
		return "+" + "+".join("-" * (w + 2) for w in widths) + "+"

	def render_row(values: list[str]) -> str:
		cells = [f" {v:<{widths[i]}} " for i, v in enumerate(values)]
		return "|" + "|".join(cells) + "|"

	print(border())
	print(render_row(headers))
	print(border())
	for row in rows:
		print(render_row(row))
	print(border())


def build_config(args: argparse.Namespace) -> ScraperConfig:
	return ScraperConfig(
		target_name=args.target,
		base_url_template=args.url_template,
		start_page=args.start_page,
		max_pages=args.max_pages,
		concurrency=args.concurrency,
		timeout_seconds=args.timeout,
		min_delay_seconds=args.min_delay,
		max_delay_seconds=args.max_delay,
		max_retries=args.max_retries,
		use_playwright_fallback=args.playwright_fallback,
		db_path=args.db,
		reports_dir=args.reports,
		products_container_selector=args.products_selector,
		name_selector=args.name_selector,
		price_selector=args.price_selector,
		sku_selector=args.sku_selector,
		link_selector=args.link_selector,
		next_page_selector=args.next_selector,
	)


def build_parser() -> argparse.ArgumentParser:
	parser = argparse.ArgumentParser(description="E-commerce scraper with anti-bot resilience")
	parser.add_argument("--target", default="books.toscrape.com")
	parser.add_argument(
		"--url-template",
		default="https://books.toscrape.com/catalogue/page-{page}.html",
		help="Pagination URL template using {page}, e.g. https://site.com/electronics?page={page}",
	)
	parser.add_argument("--start-page", type=int, default=1)
	parser.add_argument("--max-pages", type=int, default=100)
	parser.add_argument("--concurrency", type=int, default=4)
	parser.add_argument("--timeout", type=float, default=25.0)
	parser.add_argument("--min-delay", type=float, default=0.35)
	parser.add_argument("--max-delay", type=float, default=1.2)
	parser.add_argument("--max-retries", type=int, default=4)
	parser.add_argument("--playwright-fallback", action="store_true")
	parser.add_argument("--db", default="data/products.db")
	parser.add_argument("--reports", default="reports")
	parser.add_argument("--products-selector", default="article.product_pod")
	parser.add_argument("--name-selector", default="h3 a")
	parser.add_argument("--price-selector", default=".price_color")
	parser.add_argument("--sku-selector", default="")
	parser.add_argument("--link-selector", default="h3 a")
	parser.add_argument("--next-selector", default=".pagination .next:not(.disabled)")
	return parser


async def run(config: ScraperConfig) -> None:
	run_date = datetime.now(UTC).date().isoformat()
	repo = ProductRepository(config.db_path)

	log(f"Scraper started - target: {config.target_name}")
	scraper = EcommerceScraper(config)
	products = await scraper.scrape()

	inserted = repo.upsert_products(run_date, products)
	log(f"Total: {inserted:,} products saved to DB")

	previous_date = repo.get_previous_run_date(run_date)
	changes: list[PriceChange] = []

	if previous_date:
		changes = repo.detect_price_changes(run_date, previous_date)
	else:
		log("No previous snapshot found. Writing baseline CSV with current prices.")

	print_price_change_report(changes)
	csv_path = write_csv_report(changes, run_date, config.reports_dir, products)
	print(f"{len(changes)} price changes detected. Report saved to {csv_path.as_posix()}")


def main() -> None:
	parser = build_parser()
	args = parser.parse_args()

	if "{page}" not in args.url_template:
		parser.error("--url-template must include '{page}' placeholder")

	config = build_config(args)
	asyncio.run(run(config))


if __name__ == "__main__":
	main()
