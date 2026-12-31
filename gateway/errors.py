from __future__ import annotations

from typing import Any

from fastapi.responses import JSONResponse


class GatewayError(Exception):
    def __init__(
        self,
        message: str,
        status_code: int,
        error_type: str,
        code: str | None = None,
        param: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.error_type = error_type
        self.code = code
        self.param = param
        self.headers = headers or {}

    def to_response(self) -> JSONResponse:
        return JSONResponse(
            status_code=self.status_code,
            headers=self.headers,
            content={
                "error": {
                    "message": self.message,
                    "type": self.error_type,
                    "param": self.param,
                    "code": self.code,
                }
            },
        )


class AuthenticationError(GatewayError):
    def __init__(self, message: str = "Invalid API key provided.") -> None:
        super().__init__(
            message=message,
            status_code=401,
            error_type="invalid_request_error",
            code="invalid_api_key",
        )


class RateLimitError(GatewayError):
    def __init__(self, message: str, retry_after: int = 1) -> None:
        super().__init__(
            message=message,
            status_code=429,
            error_type="rate_limit_error",
            code="rate_limit_exceeded",
            headers={"Retry-After": str(max(1, retry_after))},
        )


class BudgetExhaustedError(GatewayError):
    def __init__(self, message: str = "Tenant budget exhausted.") -> None:
        super().__init__(
            message=message,
            status_code=402,
            error_type="insufficient_quota",
            code="budget_exhausted",
        )


class ServiceUnavailableError(GatewayError):
    def __init__(
        self,
        message: str = "Gateway temporarily unavailable.",
        retry_after: int = 2,
    ) -> None:
        super().__init__(
            message=message,
            status_code=503,
            error_type="server_error",
            code="service_unavailable",
            headers={"Retry-After": str(max(1, retry_after))},
        )


class BadRequestError(GatewayError):
    def __init__(self, message: str, param: str | None = None) -> None:
        super().__init__(
            message=message,
            status_code=400,
            error_type="invalid_request_error",
            code="invalid_request",
            param=param,
        )


class UpstreamError(GatewayError):
    def __init__(
        self,
        message: str = "Upstream provider error.",
        status_code: int = 502,
        code: str = "upstream_error",
    ) -> None:
        super().__init__(
            message=message,
            status_code=status_code,
            error_type="server_error",
            code=code,
        )


def openai_error_payload(
    message: str, error_type: str = "server_error", code: str | None = None
) -> dict[str, Any]:
    return {
        "error": {
            "message": message,
            "type": error_type,
            "param": None,
            "code": code,
        }
    }
