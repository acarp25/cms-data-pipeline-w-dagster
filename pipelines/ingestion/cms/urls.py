import requests

BASE = "https://www.cms.gov/files/zip/ma-enrollment-state"
SUFFIX = "-abridged-version-exclude-rows-10-or-less"


def candidate_urls(month_year: str) -> list[str]:
    # CMS has not named these files consistently across months
    return [
        f"{BASE}-county-contract-{month_year}{SUFFIX}-enrollees.zip",
        f"{BASE}-county-contract-{month_year}{SUFFIX}.zip",
        f"{BASE}/county/contract-{month_year}{SUFFIX}-enrollees.zip",
        f"{BASE}/county/contract-{month_year}{SUFFIX}.zip",
    ]


def find_url(month_year: str, log) -> str | None:
    """
    Return the first URL that exists for a month such as 'November-2025', or None.
    Raises if a failed request means we can't tell whether the month is published.
    """
    error = None
    for url in candidate_urls(month_year):
        try:
            response = requests.head(url, allow_redirects=True, timeout=10)
        except requests.RequestException as e:
            log.warning(f"Error checking URL {url}: {e}")
            error = e
            continue

        if response.status_code == 200:
            log.info(f"Data source is available at {url}.")
            return url
        log.info(f"URL {url} returned status code {response.status_code}")
    if error:
        raise requests.RequestException(f"Could not check CMS for {month_year}: {error}") from error
    return None
