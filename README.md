# monday-to-azure

Use Monday.com boards to manage Azure AD users &amp; groups

Needs permissions:

- Group.Read.All
- GroupMember.ReadWrite.All
- User.ReadWrite.All

Set up for the managed identity via: https://powers-hell.com/2022/09/12/authenticate-to-graph-in-azure-functions-with-managed-identites/

## Monday.com webhooks

The app syncs every 6 hours, and also whenever Monday.com tells it that the roster was
edited. Each season's board needs its own webhooks. After updating `DEFAULT_BOARD_ID`:

    .venv/Scripts/python.exe setup_webhooks.py list
    .venv/Scripts/python.exe setup_webhooks.py create

Then remove any that `list` showed, since they were copied from last season's board, and last
season's own webhooks too. If `setup_webhooks.py delete` can't remove them, use the board's
integrations page on Monday.com.

## Testing & upgrades

Pull requests to `main` and pushes to `main` run [Python CI](.github/workflows/ci.yml)
on Linux with Python 3.13. The required checks are Ruff correctness and security
rules (`lint`), mypy over all top-level modules (`typecheck`), and dependency
consistency plus the complete unittest suite (`test`). Tests run offline with
the Azure Functions loader installed. A skipped test fails CI.

After installing `requirements-dev.txt`, run the checks from the repository root.

    python -m pip check
    python -m mypy --follow-imports=skip *.py
    python -m pip install ruff==0.17.8
    python -m ruff check --select E9,F63,F7,F82,B023,S102,S307,S506 .

    .venv/Scripts/python.exe -m unittest

Dependencies are deliberately unpinned, so run the tests against the latest versions
before deploying: `pip install --upgrade --upgrade-strategy eager -r requirements-dev.txt`.

`test_end_to_end.py` runs every deployed function using the real libraries, redirecting
their network traffic to a local fake of Monday.com, Gaggle, Key Vault, managed identity,
Microsoft Graph, and the Durable Functions host (`fake_cloud.py`). It never touches live
services.
