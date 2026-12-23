# monday-to-azure

Use Monday.com boards to manage Azure AD users &amp; groups

Needs permissions:

- Group.Read.All
- GroupMember.ReadWrite.All
- User.ReadWrite.All

Set up for the managed identity via: https://powers-hell.com/2022/09/12/authenticate-to-graph-in-azure-functions-with-managed-identites/

## Testing & upgrades

    .venv/Scripts/python.exe -m unittest

Dependencies are deliberately unpinned, so run the tests against the latest versions
before deploying: `pip install --upgrade --upgrade-strategy eager -r requirements-dev.txt`.

`test_end_to_end.py` runs every deployed function using the real libraries, redirecting
their network traffic to a local fake of Monday.com, Gaggle, Key Vault, managed identity,
Microsoft Graph, and the Durable Functions host (`fake_cloud.py`). It never touches live
services.
