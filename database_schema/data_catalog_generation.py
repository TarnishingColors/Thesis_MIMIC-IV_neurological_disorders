
"""Generate Confluence documentation pages from the YAML data catalog."""

import configparser
import html
import os
import sys
from pathlib import Path

import requests
import yaml
from requests.auth import HTTPBasicAuth


# ---------------------------------------------------------
# Configuration
# ---------------------------------------------------------

PROJECT_DIR = Path(__file__).resolve().parent.parent
CONFIG_PATH = PROJECT_DIR / "config.ini"
CATALOG_PATH = Path(__file__).resolve().parent / "data_catalog.yml"


def load_config():
    """Load Confluence settings from environment variables or config.ini."""

    required = [
        "CONFLUENCE_WORKSPACE_ADDRESS",
        "CONFLUENCE_USERNAME",
        "CONFLUENCE_API_TOKEN",
        "CONFLUENCE_SPACE_KEY",
        "CONFLUENCE_PARENT_PAGE_ID",
    ]

    # First priority: environment variables (GitHub Actions).
    settings = {
        key: os.environ[key].strip()
        for key in required
        if os.environ.get(key)
    }

    # Second priority: local config.ini.
    if len(settings) < len(required):
        config_path = PROJECT_DIR / "config.ini"

        if config_path.exists():
            config = configparser.ConfigParser()
            config.read(config_path)

            if "confluence" in config:
                local_settings = config["confluence"]

                for key in required:
                    if key not in settings and local_settings.get(key):
                        settings[key] = local_settings[key].strip()

    missing = [key for key in required if not settings.get(key)]

    if missing:
        raise ValueError(
            "Missing Confluence configuration: " + ", ".join(missing)
        )

    return settings


# ---------------------------------------------------------
# Confluence API
# ---------------------------------------------------------

def create_session(settings):
    """Create an authenticated Confluence REST API session."""

    base_url = (
        f"https://{settings['CONFLUENCE_WORKSPACE_ADDRESS']}"
        ".atlassian.net/wiki"
    )

    session = requests.Session()
    session.auth = HTTPBasicAuth(
        settings["CONFLUENCE_USERNAME"],
        settings["CONFLUENCE_API_TOKEN"],
    )
    session.headers.update({
        "Accept": "application/json",
        "Content-Type": "application/json",
    })

    return base_url, session


def find_page(session, base_url, space_id, title):
    """Find an existing page by its exact title."""

    response = session.get(
        f"{base_url}/api/v2/pages",
        params={
            "space-id": space_id,
            "title": title,
            "status": "current",
            "limit": 100,
        },
        timeout=30,
    )
    response.raise_for_status()

    pages = response.json().get("results", [])

    for page in pages:
        if page.get("title") == title:
            return page

    return None


def create_page(
    session,
    base_url,
    space_id,
    parent_page_id,
    title,
    content,
):
    """Create a new Confluence page."""

    payload = {
        "spaceId": str(space_id),
        "status": "current",
        "title": title,
        "parentId": str(parent_page_id),
        "body": {
            "representation": "storage",
            "value": content,
        },
    }

    response = session.post(
        f"{base_url}/api/v2/pages",
        json=payload,
        timeout=30,
    )
    response.raise_for_status()

    return response.json()


def update_page(session, base_url, page_id, content):
    """Update an existing Confluence page."""

    # Retrieve the current version before updating.
    response = session.get(
        f"{base_url}/api/v2/pages/{page_id}",
        timeout=30,
    )
    response.raise_for_status()

    page = response.json()

    current_version = page["version"]["number"]

    payload = {
        "id": str(page_id),
        "status": page["status"],
        "title": page["title"],
        "spaceId": str(page["spaceId"]),
        "parentId": str(page["parentId"]),
        "body": {
            "representation": "storage",
            "value": content,
        },
        "version": {
            "number": current_version + 1,
            "message": "Updated from the YAML data catalog",
        },
    }

    response = session.put(
        f"{base_url}/api/v2/pages/{page_id}",
        json=payload,
        timeout=30,
    )
    response.raise_for_status()

    return response.json()


# ---------------------------------------------------------
# Catalog processing
# ---------------------------------------------------------

def generate_page_content(table):
    """Generate Confluence storage-format HTML for a table."""

    description = html.escape(str(table["description"]))

    content = (
        f"<h2>{description}</h2>"
        "<table>"
        "<tbody>"
        "<tr>"
        "<th>Column</th>"
        "<th>Type</th>"
        "<th>Description</th>"
        "</tr>"
    )

    for column in table["columns"]:
        name = html.escape(str(column["name"]))
        data_type = html.escape(str(column["type"]))
        column_description = html.escape(
            str(column["description"])
        )

        content += (
            "<tr>"
            f"<td>{name}</td>"
            f"<td>{data_type}</td>"
            f"<td>{column_description}</td>"
            "</tr>"
        )

    content += "</tbody></table>"

    return content


def main():
    """Publish all catalog tables to Confluence."""

    settings = load_config()

    if not CATALOG_PATH.exists():
        raise FileNotFoundError(
            f"Data catalog not found: {CATALOG_PATH}"
        )

    with CATALOG_PATH.open(encoding="utf-8") as file:
        catalog = yaml.safe_load(file)

    if not isinstance(catalog, dict) or "tables" not in catalog:
        raise ValueError("Invalid YAML catalog: missing 'tables'.")

    base_url, session = create_session(settings)

    # Verify authentication.
    response = session.get(
        f"{base_url}/api/v2/spaces",
        params={"keys": settings["CONFLUENCE_SPACE_KEY"]},
        timeout=30,
    )
    response.raise_for_status()

    spaces = response.json().get("results", [])

    if not spaces:
        raise RuntimeError(
            "The configured Confluence space was not found."
        )

    space = next(
        (
            item for item in spaces
            if item.get("key") == settings["CONFLUENCE_SPACE_KEY"]
        ),
        None,
    )

    if space is None:
        raise RuntimeError("The configured space key does not match.")

    space_id = str(space["id"])
    parent_page_id = settings["CONFLUENCE_PARENT_PAGE_ID"]

    # Verify parent page and its space.
    response = session.get(
        f"{base_url}/api/v2/pages/{parent_page_id}",
        timeout=30,
    )
    response.raise_for_status()

    parent_page = response.json()

    if str(parent_page["spaceId"]) != space_id:
        raise RuntimeError(
            "The parent page does not belong to the configured space."
        )

    print(f"Connected to Confluence: {space['name']}")
    print(f"Parent page: {parent_page['title']}")
    print(f"Tables in catalog: {len(catalog['tables'])}")
    print("-" * 50)

    created = 0
    updated = 0

    for table in catalog["tables"]:
        title = f"Table: {table['name']}"
        content = generate_page_content(table)

        existing = find_page(
            session,
            base_url,
            space_id,
            title,
        )

        if existing:
            update_page(
                session,
                base_url,
                existing["id"],
                content,
            )
            updated += 1
            print(f"Updated: {title}")

        else:
            create_page(
                session,
                base_url,
                space_id,
                parent_page_id,
                title,
                content,
            )
            created += 1
            print(f"Created: {title}")

    print("-" * 50)
    print("Publishing completed successfully.")
    print(f"Created pages: {created}")
    print(f"Updated pages: {updated}")


if __name__ == "__main__":
    try:
        main()
    except requests.exceptions.HTTPError as error:
        print("\nConfluence API request failed.")

        if error.response is not None:
            print(f"HTTP status: {error.response.status_code}")
            print(f"Response: {error.response.text[:2000]}")
        else:
            print(str(error))

        sys.exit(1)

    except Exception as error:
        print(f"\nError: {type(error).__name__}: {error}")
        sys.exit(1)
