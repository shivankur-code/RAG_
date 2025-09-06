import os
import requests
from bs4 import BeautifulSoup
from urllib.parse import urljoin

BASE_URL = "https://www.gutenberg.org"
TOP_100_URL = "https://www.gutenberg.org/browse/scores/top#books-last30"
DOWNLOAD_DIR = "gutenberg_top100"

def get_top_books():
    """Scrape top 100 books (last 30 days) from Gutenberg."""
    response = requests.get(TOP_100_URL)
    response.raise_for_status()
    soup = BeautifulSoup(response.text, "html.parser")

    # Find the <h2> with id="books-last30"
    header = soup.find("h2", {"id": "books-last30"})
    ol = header.find_next("ol")   # the <ol> list right after
    links = ol.find_all("a")

    books = []
    for link in links:
        book_url = urljoin(BASE_URL, link["href"])
        title = link.get_text(strip=True)
        books.append((title, book_url))

    return books


def get_download_link(book_page_url):
    """Find a plain text UTF-8 download link for a given book page."""
    resp = requests.get(book_page_url)
    resp.raise_for_status()
    soup = BeautifulSoup(resp.text, "html.parser")

    # Try to find plaintext UTF-8 first
    link = soup.find("a", string=lambda x: x and "Plain Text UTF-8" in x)
    if link:
        return urljoin(BASE_URL, link["href"])

    # Fallback: any plain text file
    link = soup.find("a", string=lambda x: x and "Plain Text" in x)
    if link:
        return urljoin(BASE_URL, link["href"])

    # Otherwise epub
    link = soup.find("a", string=lambda x: x and "EPUB" in x)
    if link:
        return urljoin(BASE_URL, link["href"])

    return None


def download_book(title, url, index):
    """Download book content to local directory."""
    try:
        resp = requests.get(url, stream=True)
        resp.raise_for_status()

        # sanitize filename
        safe_title = "".join(c if c.isalnum() or c in " _-" else "_" for c in title)
        filename = f"{index:02d}_{safe_title}.txt"

        path = os.path.join(DOWNLOAD_DIR, filename)
        with open(path, "wb") as f:
            for chunk in resp.iter_content(chunk_size=8192):
                f.write(chunk)

        print(f"✅ Downloaded: {title}")
    except Exception as e:
        print(f"❌ Failed to download {title}: {e}")


def main():
    os.makedirs(DOWNLOAD_DIR, exist_ok=True)

    books = get_top_books()
    print(f"Found {len(books)} books.")

    for i, (title, page_url) in enumerate(books, start=1):
        dl_url = get_download_link(page_url)
        if dl_url:
            download_book(title, dl_url, i)
        else:
            print(f"⚠️ No downloadable link found for {title}")


if __name__ == "__main__":
    main()
