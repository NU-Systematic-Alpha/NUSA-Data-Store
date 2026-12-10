"""Check outbound Vultr Object Storage transfer against usage reported by the Vultr API."""

import json
import ssl
from datetime import datetime, timezone
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from botocore.httpsession import get_cert_path

INCLUDED_BYTES = 1_000_000_000_000
API_URL = "https://api.vultr.com/v2"


class VultrBandwidthError(RuntimeError):
    """A Vultr download could not be made within the monthly byte budget."""


class VultrReadBudget:
    def __init__(self, api_key, access_key, limit):
        try:
            self.limit = INCLUDED_BYTES if not limit else int(limit)
            if not 0 <= self.limit <= INCLUDED_BYTES:
                raise ValueError
        except ValueError as exc:
            raise ValueError(f"Set VULTR_BANDWIDTH_LIMIT_BYTES to an integer from 0 to {INCLUDED_BYTES}.") from exc
        if not api_key:
            raise ValueError("Set VULTR_API_KEY so Vultr reads can check Object Storage bandwidth.")
        self.api_key = api_key
        self.access_key = access_key

    def _get(self, path, body=None):
        # The detailed Object Storage view, including bandwidth, is returned only for a JSON request body.
        request = Request(
            f"{API_URL}/{path}", method="GET",
            data=json.dumps(body).encode() if body else None,
            headers={"Authorization": f"Bearer {self.api_key}", "Content-Type": "application/json"},
        )
        try:
            # Trust the same CA bundle as the S3 client; some Python installs have no system bundle.
            context = ssl.create_default_context(cafile=get_cert_path(True))
            with urlopen(request, timeout=30, context=context) as response:
                return json.load(response)
        except HTTPError as exc:
            try:
                detail = json.load(exc).get("error") or exc.reason
            except (ValueError, AttributeError):
                detail = exc.reason
            raise VultrBandwidthError(f"The Vultr API returned {exc.code}: {detail}") from exc
        except (URLError, OSError) as exc:
            raise VultrBandwidthError("The Vultr API could not be reached.") from exc
        except ValueError as exc:
            raise VultrBandwidthError("The Vultr API returned an unexpected response.") from exc

    def _subscription_id(self):
        try:
            for item in self._get("object-storage?per_page=500")["object_storages"]:
                if item.get("s3_access_key") == self.access_key:
                    return item["id"]
        except (KeyError, TypeError) as exc:
            raise VultrBandwidthError("The Vultr API returned an unexpected Object Storage list.") from exc
        raise VultrBandwidthError("No Vultr Object Storage subscription matches VULTR_ACCESS_KEY_ID.")

    def used_bytes(self):
        """Return outbound bytes Vultr reports for this subscription in the current UTC month."""
        detail = self._get(f"object-storage/{self._subscription_id()}", {"schema": "members_detail"})
        month = datetime.now(timezone.utc).strftime("%Y-%m")
        try:
            days = detail["object_storage"]["bw_array"]
            return sum(int(day["tx_bytes"]) for day in days if day["bw_date"].startswith(month))
        except (KeyError, TypeError, ValueError, AttributeError) as exc:
            raise VultrBandwidthError("The Vultr API did not return Object Storage bandwidth usage.") from exc

    def remaining_bytes(self):
        """Return bytes left in this month's budget, never below zero."""
        return max(0, self.limit - self.used_bytes())

    def check(self, size):
        """Reject a download whose size exceeds what remains of this month's budget."""
        remaining = self.remaining_bytes()
        if size > remaining:
            raise VultrBandwidthError(
                f"Vultr downloads require {size:,} bytes but only {remaining:,} bytes "
                f"remain in this month's {self.limit:,}-byte budget."
            )
