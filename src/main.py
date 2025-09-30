# file: async_bfs_crawler.py
import asyncio
import aiohttp
from bs4 import BeautifulSoup
from urllib.parse import urljoin, urldefrag, urlparse, unquote
import urllib.robotparser

START_URL = "https://fr.wikipedia.org/wiki/Paris"
MAX_CONCURRENCY = 10
MAX_PAGES = 100  # stop after N pages to avoid going infinite

visited = set()

async def can_fetch(session, url):
    parsed_url = urlparse(url)
    robots_url = f"{parsed_url.scheme}://{parsed_url.netloc}/robots.txt"
    rp = urllib.robotparser.RobotFileParser()
    try:
        async with session.get(robots_url) as resp:
            if resp.status == 200:
                content = await resp.text()
                rp.parse(content.splitlines())
            else:
                return True  # No robots.txt, assume allowed
    except Exception as e:
        print(f"[!] Error fetching robots.txt: {e}")
        return True  # On error, assume allowed
    return rp.can_fetch("*", url)

async def fetch(session, url):
    if not await can_fetch(session, url):
        return None # disallowed by robots.txt

    try:
        HEADERS = {
            "User-Agent": "BrebWeb/0.1"
        }
        async with session.get(url, headers=HEADERS, timeout=10) as resp:
            if resp.status == 200:
                if resp.content_type.startswith("text/html"):
                    return await resp.text()
            else:
                print(f"[!] Failed to fetch {url}: Status {resp.status}, Content-Type {resp.content_type}")
    except asyncio.TimeoutError:
        return None # page took too long to respond
    except Exception as e:
        print(f"[!] Error fetching {url}: {e}")
    return None

def extract_links(base_url, soup):
    links = set()
    for a in soup.find_all("a", href=True):
        href = urljoin(base_url, a["href"])
        href, _ = urldefrag(href)
        links.add(href)
    return links

word_occurrences_per_page = dict()
page_word_counts = dict()
page_links = dict()

import re

def index_page_words(base_url, soup):
    text = soup.get_text()
    words = text.split()
    page_word_counts[base_url] = len(words)
    for word in words:
        if not re.sub('[^a-zA-Z]', '', word):
            continue
        word = word.lower()
        if not word in word_occurrences_per_page:
            word_occurrences_per_page[word] = dict()
        if not base_url in word_occurrences_per_page[word]:
            word_occurrences_per_page[word][base_url] = 1
        else:
            word_occurrences_per_page[word][base_url] += 1


async def worker(name, session, queue):
    while True:
        url = await queue.get()
        if url in visited:
            queue.task_done()
            continue

        print(f"[{name}] Crawling: {unquote(url)}")
        visited.add(url)

        html = await fetch(session, url)
        if html:
            soup = BeautifulSoup(html, "html.parser")
            index_page_words(url, soup)
            page_links[url] = extract_links(url, soup)
            for link in page_links[url]:
                if link not in visited:
                    await queue.put(link)

        queue.task_done()

        if len(visited) >= MAX_PAGES:
            # Stop the crawl by emptying the queue
            while not queue.empty():
                queue.get_nowait()
                queue.task_done()
            break

async def crawl(start_url):
    queue = asyncio.Queue()
    await queue.put(start_url)

    async with aiohttp.ClientSession() as session:
        tasks = [asyncio.create_task(worker(f"W{i}", session, queue))
                 for i in range(MAX_CONCURRENCY)]

        await asyncio.gather(*tasks) # Wait for all URLs to be processed

        for t in tasks:
            t.cancel()

def compute_page_ranks(d=0.85, iterations=10):
    N = len(page_links)
    ranks = {url: 1 / N for url in page_links}

    incoming_links = {url: [] for url in page_links}
    for src, links in page_links.items():
        for dst in links:
            if dst in page_links:
                incoming_links[dst].append(src)
    for _ in range(iterations):
        new_ranks = {}
        for url in page_links:
            new_rank = (1 - d) / N
            contrib = 0
            for src in incoming_links[url]:
                num_links = len(page_links[src])
                contrib_divisor = num_links if num_links > 0 else N
                contrib += ranks[src] / contrib_divisor
            new_ranks[url] = new_rank + d * contrib
        ranks = new_ranks
    return ranks


if __name__ == "__main__":
    asyncio.run(crawl(START_URL))
    print(sorted(compute_page_ranks().items(), key=lambda x: x[1], reverse=True)[:10])
