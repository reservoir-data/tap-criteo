"""Criteo Authentication."""

from __future__ import annotations

from typing import Any

from singer_sdk.authenticators import OAuthAuthenticator


class CriteoAuthenticator(OAuthAuthenticator):
    """Authenticator class for Criteo."""

    @property
    def oauth_request_body(self) -> dict[str, Any]:
        """Define the OAuth request body for the Criteo API.

        Returns:
            A dictionary with the request body for authentication.
        """
        return {
            "client_id": self.client_id,
            "client_secret": self.client_secret,
            "grant_type": "client_credentials",
        }
