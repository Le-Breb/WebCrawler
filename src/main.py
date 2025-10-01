# file: async_bfs_crawler.py
import asyncio
import pickle
import re
import urllib.robotparser
from urllib.parse import urljoin, urldefrag, urlparse, unquote

import aiohttp
from bs4 import BeautifulSoup

MAX_CONCURRENCY = 20
MAX_PAGES = 200  # stop after N pages to avoid going infinite

visit_count = 0  # number of visited pages during current run
visited = set()
pages_per_word = dict()
page_word_counts = dict()
page_links = dict()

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
        return None  # disallowed by robots.txt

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
        return None  # page took too long to respond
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

def register_page_words(base_url, text, multiplier):
    words = text.split()
    for word in words:
        if not re.sub('[^a-zA-Z]', '', word):
            continue
        word = word.lower()
        if not word in pages_per_word:
            pages_per_word[word] = dict()

        pages_per_word[word][base_url] = pages_per_word[word].setdefault(base_url, 0) + multiplier
        page_word_counts[base_url] = page_word_counts.setdefault(base_url, 0) + multiplier



def index_page_words(base_url, soup):
    register_page_words(base_url, soup.getText(), 1)
    for title in soup.find_all("title"):
        register_page_words(base_url, title.getText(), 5)
    for strength, tag_id in enumerate(range(6, 0, -1)):
        for header in soup.find_all(f"h{tag_id}"):
            register_page_words(base_url, header.getText(), strength + 1)

async def worker(name, session, queue):
    global visit_count
    while True:
        url = await queue.get()
        if url in visited:
            queue.task_done()
            continue

        print(f"[{name}] Crawling: {unquote(url)}")
        visited.add(url)
        visit_count += 1

        html = await fetch(session, url)
        if html:
            soup = BeautifulSoup(html, "html.parser")
            index_page_words(url, soup)
            page_links[url] = extract_links(url, soup)
            for link in page_links[url]:
                if link not in visited:
                    await queue.put(link)

        queue.task_done()

        if visit_count >= MAX_PAGES:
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

        await asyncio.gather(*tasks)  # Wait for all URLs to be processed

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

def normalize_page_ranks(ranks):
    total = sum(ranks.values())
    return {url: rank / total for url, rank in ranks.items()}

def get_word_frequencies(word):
    if word in pages_per_word:
        occurrences = pages_per_word[word]
        frequencies = {url: count / page_word_counts[url] for url, count in occurrences.items()}
        return frequencies
    return {}

def save_data():
    with open("visited_pages.pkl", "wb") as f:
        pickle.dump(visited, f)
    with open("word_occurrences.pkl", "wb") as f:
        pickle.dump(pages_per_word, f)
    with open("page_word_counts.pkl", "wb") as f:
        pickle.dump(page_word_counts, f)
    with open("page_links.pkl", "wb") as f:
        pickle.dump(page_links, f)

def load_data():
    global visited, pages_per_word, page_word_counts, page_links
    try:
        with open("visited_pages.pkl", "rb") as f:
            visited = pickle.load(f)
        with open("word_occurrences.pkl", "rb") as f:
            pages_per_word = pickle.load(f)
        with open("page_word_counts.pkl", "rb") as f:
            page_word_counts = pickle.load(f)
        with open("page_links.pkl", "rb") as f:
            page_links = pickle.load(f)
    except FileNotFoundError:
        pass

def get_start_url():
    # get sorted list of visited urls according to number of links pointing to them
    incoming_links_for_unvisited_urls = {}
    for src, links in page_links.items():
        for dst in links:
            if dst not in page_links:
                if dst not in incoming_links_for_unvisited_urls:
                    incoming_links_for_unvisited_urls[dst] = 1
                else:
                    incoming_links_for_unvisited_urls[dst] += 1
    sorted_urls = sorted(incoming_links_for_unvisited_urls.items(), key=lambda x: x[1], reverse=True)

    # return the first url that has not been visited yet
    for url, links in sorted_urls:
        if url not in visited:
            return url

    default_start_url = "https://fr.wikipedia.org/wiki/Paris"

    if default_start_url in visited:
        print("[!] All known URLs have been visited. Please provide a new seed URL.")
        exit(1)
    return default_start_url

def get_idf(word):
    num_pages_with_word = len(pages_per_word[word]) if word in pages_per_word else 0
    num_pages = len(page_word_counts)

    return num_pages / num_pages_with_word

def get_relevant_pages(word, top_n=10):
    tf = get_word_frequencies(word)
    ranks = compute_page_ranks()
    combined_scores = {url: (tf.get(url, 0) * ranks.get(url, 0)) for url in set(tf) | set(ranks)}
    sorted_pages = sorted(combined_scores.items(), key=lambda x: x[1], reverse=True)
    return sorted_pages[:top_n]

# Todo: give more importance to headers and titles

if __name__ == "__main__":
    load_data()
    asyncio.run(crawl(get_start_url()))
    save_data()

    while True:
        query = input("Enter a word to search (or 'exit' to quit): ").strip().lower()
        if query == "exit":
            break
        if not re.sub('[^a-zA-Z]', '', query):
            print("Please enter a valid word.")
            continue

        print(get_relevant_pages(query, 10))
